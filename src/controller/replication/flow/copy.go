// Copyright Project Harbor Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package flow

import (
	"context"
	"encoding/json"
	"time"

	repctlmodel "github.com/goharbor/harbor/src/controller/replication/model"
	"github.com/goharbor/harbor/src/jobservice/job"
	"github.com/goharbor/harbor/src/jobservice/logger"
	"github.com/goharbor/harbor/src/lib/log"
	"github.com/goharbor/harbor/src/pkg/reg/model"
	"github.com/goharbor/harbor/src/pkg/task"
)

type copyFlow struct {
	executionID  int64
	resources    []*model.Resource
	policy       *repctlmodel.Policy
	executionMgr task.ExecutionManager
	taskMgr      task.Manager
}

// NewCopyFlow returns an instance of the copy flow which replicates the resources from
// the source registry to the destination registry. If the parameter "resources" isn't provided,
// will fetch the resources first
func NewCopyFlow(executionID int64, policy *repctlmodel.Policy, resources ...*model.Resource) Flow {
	return &copyFlow{
		executionMgr: task.ExecMgr,
		taskMgr:      task.Mgr,
		executionID:  executionID,
		policy:       policy,
		resources:    resources,
	}
}

func (c *copyFlow) Run(ctx context.Context) error {
	logger := log.GetLogger(ctx)
	startAll := time.Now()
	logger.Debugf("execution %d: starting replication copy flow (speed=%d, copy_by_chunk=%t)", c.executionID, c.policy.Speed, c.policy.CopyByChunk)

	step := time.Now()
	logger.Debugf("execution %d: initializing adapters (src=%s %s insecure=%v, dst=%s %s insecure=%v)",
		c.executionID,
		c.policy.SrcRegistry.Type, c.policy.SrcRegistry.URL, c.policy.SrcRegistry.Insecure,
		c.policy.DestRegistry.Type, c.policy.DestRegistry.URL, c.policy.DestRegistry.Insecure)
	srcAdapter, dstAdapter, err := initialize(c.policy)
	if err != nil {
		return err
	}
	logger.Debugf("execution %d: adapters initialized in %s", c.executionID, time.Since(step))
	srcResources := c.resources
	if len(srcResources) == 0 {
		step = time.Now()
		logger.Debugf("execution %d: fetching source resources with filters (%v)", c.executionID, c.policy.Filters)
		srcResources, err = fetchResources(srcAdapter, c.policy)
		if err != nil {
			return err
		}
		logger.Debugf("execution %d: fetched %d source resource(s) in %s", c.executionID, len(srcResources), time.Since(step))
	}

	isStopped, err := c.isExecutionStopped(ctx)
	if err != nil {
		return err
	}
	if isStopped {
		logger.Debugf("the execution %d is stopped, stop the flow", c.executionID)
		return nil
	}

	if len(srcResources) == 0 {
		// no candidates, mark the execution as done directly
		logger.Debugf("execution %d: no source resources matched; marking execution done", c.executionID)
		if err := c.executionMgr.MarkDone(ctx, c.executionID, "no resources need to be replicated"); err != nil {
			logger.Errorf("failed to mark done for the execution %d: %v", c.executionID, err)
		}
		return nil
	}

	step = time.Now()
	srcResources = assembleSourceResources(srcResources, c.policy)
	logger.Debugf("execution %d: assembled %d source resource(s) in %s", c.executionID, len(srcResources), time.Since(step))
	info, err := dstAdapter.Info()
	if err != nil {
		return err
	}
	step = time.Now()
	dstResources, err := assembleDestinationResources(srcResources, c.policy, info.SupportedRepositoryPathComponentType)
	if err != nil {
		return err
	}
	logger.Debugf("execution %d: assembled %d destination resource(s) in %s", c.executionID, len(dstResources), time.Since(step))

	step = time.Now()
	logger.Debugf("execution %d: preparing destination projects/repositories", c.executionID)
	if err = prepareForPush(dstAdapter, dstResources); err != nil {
		return err
	}
	var skipped int
	for _, r := range dstResources {
		if r != nil && r.Skip {
			skipped++
		}
	}
	logger.Debugf("execution %d: prepareForPush completed in %s (skipped=%d of %d)", c.executionID, time.Since(step), skipped, len(dstResources))

	err = c.createTasks(ctx, srcResources, dstResources, c.policy.Speed, c.policy.CopyByChunk)
	logger.Debugf("execution %d: copy flow finished in %s", c.executionID, time.Since(startAll))
	return err
}

func (c *copyFlow) isExecutionStopped(ctx context.Context) (bool, error) {
	execution, err := c.executionMgr.Get(ctx, c.executionID)
	if err != nil {
		return false, err
	}
	return execution.Status == job.StoppedStatus.String(), nil
}

func (c *copyFlow) createTasks(ctx context.Context, srcResources, dstResources []*model.Resource, speed int32, copyByChunk bool) error {
	var taskCnt int
	var skipCnt int
	defer func() {
		// if no task be created, mark execution done.
		if taskCnt == 0 {
			if err := c.executionMgr.MarkDone(ctx, c.executionID, "no resources need to be replicated"); err != nil {
				logger.Errorf("failed to mark done for the execution %d: %v", c.executionID, err)
			}
		}
		log.Debugf("execution %d: createTasks summary: created=%d skipped=%d total=%d", c.executionID, taskCnt, skipCnt, len(srcResources))
	}()

	for i, srcResource := range srcResources {
		dstResource := dstResources[i]
		// if dest resource should be skipped, ignore replicate.
		if dstResource.Skip {
			skipCnt++
			log.Warningf("execution %d: skip create replication task because of dest limitation, src: %s, dst: %s", c.executionID, srcResource.Metadata, dstResource.Metadata)
			continue
		}

		src, err := json.Marshal(srcResource)
		if err != nil {
			return err
		}
		dest, err := json.Marshal(dstResource)
		if err != nil {
			return err
		}

		job := &task.Job{
			Name: job.ReplicationVendorType,
			Metadata: &job.Metadata{
				JobKind: job.KindGeneric,
			},
			Parameters: map[string]interface{}{
				"src_resource":  string(src),
				"dst_resource":  string(dest),
				"speed":         speed,
				"copy_by_chunk": copyByChunk,
			},
		}

		if _, err = c.taskMgr.Create(ctx, c.executionID, job, map[string]interface{}{
			"operation":            "copy",
			"resource_type":        string(srcResource.Type),
			"source_resource":      getResourceName(srcResource),
			"destination_resource": getResourceName(dstResource),
			"references":           getResourceReferences(dstResource)}); err != nil {
			return err
		}

		taskCnt++
	}
	return nil
}
