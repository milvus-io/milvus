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

package milvusclient

import (
	"context"

	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

// CreateSnapshot creates a snapshot for the specified collection
func (c *Client) CreateSnapshot(ctx context.Context, opt CreateSnapshotOption, callOptions ...grpc.CallOption) error {
	if opt == nil {
		return merr.WrapErrParameterInvalid("CreateSnapshotOption", "nil", "option cannot be nil")
	}
	req := opt.Request()

	return c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.CreateSnapshot(ctx, req, callOptions...)
		return merr.CheckRPCCall(resp, err)
	})
}

// CreateAllSnapshots submits an asynchronous snapshot job across all databases.
// A duplicate name or an uncertain submission can return a positive job ID
// alongside an error. Query that job before submitting another request.
func (c *Client) CreateAllSnapshots(ctx context.Context, opt CreateAllSnapshotsOption, callOptions ...grpc.CallOption) (int64, error) {
	if opt == nil {
		return 0, merr.WrapErrParameterInvalid("CreateAllSnapshotsOption", "nil", "option cannot be nil")
	}
	req := opt.Request()
	var jobID int64
	err := c.callService(func(service milvuspb.MilvusServiceClient) error {
		resp, err := service.CreateAllSnapshots(ctx, req, callOptions...)
		jobID = max(resp.GetJobId(), 0)
		if err := merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		if resp.GetStatus() == nil || jobID == 0 {
			return merr.WrapErrServiceInternal("incomplete CreateAllSnapshots response")
		}
		return nil
	})
	return jobID, err
}

// GetCreateAllSnapshotsState returns this cluster's progress. A failed job
// is reported in the job state and can still have successful snapshots.
func (c *Client) GetCreateAllSnapshotsState(ctx context.Context, opt GetCreateAllSnapshotsStateOption, callOptions ...grpc.CallOption) (*milvuspb.BatchSnapshotJobInfo, error) {
	if opt == nil {
		return nil, merr.WrapErrParameterInvalid("GetCreateAllSnapshotsStateOption", "nil", "option cannot be nil")
	}
	req := opt.Request()
	if req.GetJobId() <= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("positive batch snapshot job ID required")
	}
	var info *milvuspb.BatchSnapshotJobInfo
	err := c.callService(func(service milvuspb.MilvusServiceClient) error {
		resp, err := service.GetCreateAllSnapshotsState(ctx, req, callOptions...)
		if err := merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		if resp.GetStatus() == nil || resp.GetInfo().GetJobId() != req.GetJobId() ||
			resp.GetInfo().GetState() == milvuspb.BatchSnapshotJobState_BatchSnapshotJobNone {
			return merr.WrapErrServiceInternal("invalid GetCreateAllSnapshotsState response")
		}
		info = resp.GetInfo()
		return nil
	})
	return info, err
}

// DropSnapshot drops a snapshot by name
func (c *Client) DropSnapshot(ctx context.Context, opt DropSnapshotOption, callOptions ...grpc.CallOption) error {
	if opt == nil {
		return merr.WrapErrParameterInvalid("DropSnapshotOption", "nil", "option cannot be nil")
	}
	req := opt.Request()

	return c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.DropSnapshot(ctx, req, callOptions...)
		return merr.CheckRPCCall(resp, err)
	})
}

// ListSnapshots lists all snapshots for the specified collection or all snapshots if no collection is specified
func (c *Client) ListSnapshots(ctx context.Context, opt ListSnapshotsOption, callOptions ...grpc.CallOption) ([]string, error) {
	if opt == nil {
		return nil, merr.WrapErrParameterInvalid("ListSnapshotsOption", "nil", "option cannot be nil")
	}
	req := opt.Request()

	var snapshots []string

	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.ListSnapshots(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		snapshots = resp.GetSnapshots()
		return nil
	})

	return snapshots, err
}

// ListSnapshotSummaries returns lightweight metadata in the server-provided order.
// Servers returning only names are rejected as unsupported.
// CreateTs is the original Milvus hybrid timestamp; CreateUtcTs is its physical
// Unix time in milliseconds, not snapshot completion time. Zero means unknown
// or that the server does not provide the UTC field.
func (c *Client) ListSnapshotSummaries(ctx context.Context, opt ListSnapshotsOption, callOptions ...grpc.CallOption) ([]*milvuspb.SnapshotSummary, error) {
	if opt == nil {
		return nil, merr.WrapErrParameterInvalid("ListSnapshotsOption", "nil", "option cannot be nil")
	}
	req := opt.Request()
	var summaries []*milvuspb.SnapshotSummary
	err := c.callService(func(service milvuspb.MilvusServiceClient) error {
		resp, err := service.ListSnapshots(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		summaries = resp.GetSnapshotSummaries()
		if len(summaries) == 0 && len(resp.GetSnapshots()) > 0 {
			return merr.WrapErrServiceUnimplemented("server does not support snapshot summaries; upgrade the server or use ListSnapshots")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return summaries, nil
}

// DescribeSnapshot describes a snapshot by name
func (c *Client) DescribeSnapshot(ctx context.Context, opt DescribeSnapshotOption, callOptions ...grpc.CallOption) (*milvuspb.DescribeSnapshotResponse, error) {
	if opt == nil {
		return nil, merr.WrapErrParameterInvalid("DescribeSnapshotOption", "nil", "option cannot be nil")
	}
	req := opt.Request()

	var resp *milvuspb.DescribeSnapshotResponse

	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		var err error
		resp, err = milvusService.DescribeSnapshot(ctx, req, callOptions...)
		return merr.CheckRPCCall(resp, err)
	})

	return resp, err
}

// RestoreSnapshot restores a snapshot to a target collection and returns the job ID for tracking
func (c *Client) RestoreSnapshot(ctx context.Context, opt RestoreSnapshotOption, callOptions ...grpc.CallOption) (int64, error) {
	if opt == nil {
		return 0, merr.WrapErrParameterInvalid("RestoreSnapshotOption", "nil", "option cannot be nil")
	}
	req := opt.Request()

	var jobID int64

	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.RestoreSnapshot(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		jobID = resp.GetJobId()
		return nil
	})

	return jobID, err
}

func (c *Client) RestoreExternalSnapshot(ctx context.Context, opt RestoreExternalSnapshotOption, callOptions ...grpc.CallOption) (int64, error) {
	if opt == nil {
		return 0, merr.WrapErrParameterInvalid("RestoreExternalSnapshotOption", "nil", "option cannot be nil")
	}
	req := opt.Request()
	if req.DbName == "" {
		req.DbName = c.getCurrentDB()
	}
	if timeout := opt.RequestTimeout(); timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	var jobID int64
	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.RestoreExternalSnapshot(ctx, req, callOptions...)
		if err := merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		jobID = resp.GetJobId()
		return nil
	})
	return jobID, err
}

func (c *Client) ExportSnapshot(ctx context.Context, opt ExportSnapshotOption, callOptions ...grpc.CallOption) (int64, error) {
	if opt == nil {
		return 0, merr.WrapErrParameterInvalid("ExportSnapshotOption", "nil", "option cannot be nil")
	}
	req := opt.Request()
	if req.DbName == "" {
		req.DbName = c.getCurrentDB()
	}
	if timeout := opt.RequestTimeout(); timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	var jobID int64
	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.ExportSnapshot(ctx, req, callOptions...)
		if err := merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		jobID = resp.GetJobId()
		return nil
	})
	return jobID, err
}

// GetExportSnapshotState gets the durable state of a snapshot export job.
func (c *Client) GetExportSnapshotState(ctx context.Context, opt GetExportSnapshotStateOption, callOptions ...grpc.CallOption) (*milvuspb.ExportSnapshotInfo, error) {
	if opt == nil {
		return nil, merr.WrapErrParameterInvalid("GetExportSnapshotStateOption", "nil", "option cannot be nil")
	}
	req := opt.Request()

	var info *milvuspb.ExportSnapshotInfo
	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.GetExportSnapshotState(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		info = resp.GetInfo()
		return nil
	})
	return info, err
}

// GetRestoreSnapshotState gets the state of a restore snapshot job
func (c *Client) GetRestoreSnapshotState(ctx context.Context, opt GetRestoreSnapshotStateOption, callOptions ...grpc.CallOption) (*milvuspb.RestoreSnapshotInfo, error) {
	if opt == nil {
		return nil, merr.WrapErrParameterInvalid("GetRestoreSnapshotStateOption", "nil", "option cannot be nil")
	}
	req := opt.Request()

	var info *milvuspb.RestoreSnapshotInfo

	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.GetRestoreSnapshotState(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		info = resp.GetInfo()
		return nil
	})

	return info, err
}

// ListRestoreSnapshotJobs lists all restore snapshot jobs, optionally filtered by collection name
func (c *Client) ListRestoreSnapshotJobs(ctx context.Context, opt ListRestoreSnapshotJobsOption, callOptions ...grpc.CallOption) ([]*milvuspb.RestoreSnapshotInfo, error) {
	if opt == nil {
		return nil, merr.WrapErrParameterInvalid("ListRestoreSnapshotJobsOption", "nil", "option cannot be nil")
	}
	req := opt.Request()

	var jobs []*milvuspb.RestoreSnapshotInfo

	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.ListRestoreSnapshotJobs(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		jobs = resp.GetJobs()
		return nil
	})

	return jobs, err
}

// PinSnapshotData pins snapshot-referenced data files to prevent GC from deleting them.
// Returns the pin ID for later Unpin.
func (c *Client) PinSnapshotData(ctx context.Context, opt PinSnapshotDataOption, callOptions ...grpc.CallOption) (int64, error) {
	if opt == nil {
		return 0, merr.WrapErrParameterInvalid("PinSnapshotDataOption", "nil", "option cannot be nil")
	}
	req := opt.Request()

	var pinID int64
	err := c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.PinSnapshotData(ctx, req, callOptions...)
		if err = merr.CheckRPCCall(resp, err); err != nil {
			return err
		}
		pinID = resp.GetPinId()
		return nil
	})
	return pinID, err
}

// UnpinSnapshotData unpins previously pinned snapshot data, allowing GC to reclaim the files
func (c *Client) UnpinSnapshotData(ctx context.Context, opt UnpinSnapshotDataOption, callOptions ...grpc.CallOption) error {
	if opt == nil {
		return merr.WrapErrParameterInvalid("UnpinSnapshotDataOption", "nil", "option cannot be nil")
	}
	req := opt.Request()

	return c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.UnpinSnapshotData(ctx, req, callOptions...)
		return merr.CheckRPCCall(resp, err)
	})
}
