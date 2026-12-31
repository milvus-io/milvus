// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package observers

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ResourceObserver is used to observe resource group status.
// Recover resource group into expected configuration.
type ResourceObserver struct {
	ctx      context.Context
	requests chan membershipRequest
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	manager  *meta.ResourceManager

	startOnce sync.Once
	stopOnce  sync.Once
}

type membershipRequest struct {
	node    int64
	suspend bool
	done    chan error
}

// SetNodeSuspended waits for the observer to persist this operator's request.
// Once accepted, the observer finishes the write even if the client disconnects.
func (ob *ResourceObserver) SetNodeSuspended(ctx context.Context, node int64, suspend bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	request := membershipRequest{node: node, suspend: suspend, done: make(chan error, 1)}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ob.ctx.Done():
		return merr.WrapErrServiceUnavailableMsg("resource observer stopped")
	case ob.requests <- request:
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-request.done:
		return err
	}
}

func NewResourceObserver(manager *meta.ResourceManager) *ResourceObserver {
	ctx, cancel := context.WithCancel(context.Background()) //nolint:gosec // Stop owns cancellation.
	return &ResourceObserver{
		ctx:      ctx,
		cancel:   cancel,
		requests: make(chan membershipRequest),
		manager:  manager,
	}
}

func (ob *ResourceObserver) Start() {
	ob.startOnce.Do(func() {
		ob.wg.Add(1)
		go ob.schedule(ob.ctx)
	})
}

func (ob *ResourceObserver) Stop() {
	ob.stopOnce.Do(func() {
		ob.cancel()
		ob.wg.Wait()
	})
}

func (ob *ResourceObserver) schedule(ctx context.Context) {
	defer ob.wg.Done()
	mlog.Info(ctx, "Start check resource group loop")

	listener := ob.manager.ListenResourceGroupChanged(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case req := <-ob.requests:
			req.done <- ob.manager.SetNodeSuspended(ctx, req.node, req.suspend)
		case <-listener.WaitChan():
			listener.Sync()
		case <-time.After(params.Params.QueryCoordCfg.CheckResourceGroupInterval.GetAsDuration(time.Second)):
		}
		if ctx.Err() == nil {
			ob.checkAndRecoverResourceGroup(ctx)
		}
	}
}

func (ob *ResourceObserver) checkAndRecoverResourceGroup(ctx context.Context) {
	manager := ob.manager
	if err := manager.ReconcileNodes(ctx); err != nil {
		mlog.Warn(ctx, "failed to reconcile resource group membership", mlog.Err(err))
		return
	}
	rgNames := manager.ListResourceGroups(ctx)
	enableRGAutoRecover := params.Params.QueryCoordCfg.EnableRGAutoRecover.GetAsBool()

	mlog.Debug(ctx, "start to check resource group", mlog.Bool("enableRGAutoRecover", enableRGAutoRecover), mlog.Int("resourceGroupNum", len(rgNames)))

	mlog.Debug(ctx, "recover resource groups...")
	// Recover all resource group into expected configuration.
	// Sort RG names lexicographically so that nodes from __default_resource_group are
	// preferentially allocated to the lexicographically smallest RG first, maintaining
	// QN assignment stability during scale-up.
	sort.Strings(rgNames)
	for _, rgName := range rgNames {
		if err := manager.MeetRequirement(ctx, rgName); err != nil {
			mlog.Info(ctx, "found resource group need to be recovered",
				mlog.String("rgName", rgName),
				mlog.String("reason", err.Error()),
			)

			if enableRGAutoRecover {
				err := manager.AutoRecoverResourceGroup(ctx, rgName)
				if err != nil {
					mlog.Warn(ctx, "failed to recover resource group",
						mlog.String("rgName", rgName),
						mlog.Err(err),
					)
				}
			}
		}
	}
	mlog.Debug(ctx, "check resource group done", mlog.Bool("enableRGAutoRecover", enableRGAutoRecover), mlog.Int("resourceGroupNum", len(rgNames)))
}
