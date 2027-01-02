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

package proxy

import (
	"context"
	"strconv"

	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (node *Proxy) CreateSnapshot(ctx context.Context, req *milvuspb.CreateSnapshotRequest) (*commonpb.Status, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-CreateSnapshot")
	defer sp.End()

	log := mlog.With(
		mlog.String("snapshotName", req.GetName()),
		mlog.String("collectionName", req.GetCollectionName()),
	)

	method := "CreateSnapshot"
	tr := timerecord.NewTimeRecorder(method)
	log.Info(ctx, rpcReceived(method))
	featureusage.Hit(featureusage.FeatureSnapshotCreate)

	t := NewCreateSnapshotTask(ctx, node, req)

	err := node.sched.DdQueue.Enqueue(t)
	if err != nil {
		log.Warn(ctx, "CreateSnapshot failed to Enqueue",
			mlog.Err(err))
		return merr.Status(err), nil
	}

	if err := t.WaitToFinish(); err != nil {
		log.Warn(ctx, "CreateSnapshot failed to WaitToFinish",
			mlog.Err(err))
		return merr.Status(err), nil
	}

	metrics.ProxyReqLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
	return t.Result(), nil
}

func (node *Proxy) CreateAllSnapshots(ctx context.Context, req *milvuspb.CreateAllSnapshotsRequest) (*milvuspb.CreateAllSnapshotsResponse, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-CreateAllSnapshots")
	defer sp.End()

	log := mlog.With(
		mlog.String("snapshotName", req.GetName()),
	)

	method := "CreateAllSnapshots"
	tr := timerecord.NewTimeRecorder(method)
	log.Info(ctx, rpcReceived(method))

	t := NewCreateAllSnapshotsTask(ctx, node, req)

	err := node.sched.DdQueue.Enqueue(t)
	if err != nil {
		log.Warn(ctx, "CreateAllSnapshots failed to Enqueue",
			mlog.Err(err))
		return &milvuspb.CreateAllSnapshotsResponse{Status: merr.Status(err)}, nil
	}

	if err := t.WaitToFinish(); err != nil {
		log.Warn(ctx, "CreateAllSnapshots failed to WaitToFinish",
			mlog.Err(err))
		resp := &milvuspb.CreateAllSnapshotsResponse{Status: merr.Status(err)}
		if res := t.Result(); res != nil && res.GetJobId() > 0 {
			resp.JobId = res.GetJobId()
		}
		return resp, nil
	}

	metrics.ProxyReqLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
	return t.Result(), nil
}

func (node *Proxy) GetCreateAllSnapshotsState(ctx context.Context, req *milvuspb.GetCreateAllSnapshotsStateRequest) (*milvuspb.GetCreateAllSnapshotsStateResponse, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-GetCreateAllSnapshotsState")
	defer sp.End()

	log := mlog.With(
		mlog.Int64("jobID", req.GetJobId()),
	)

	method := "GetCreateAllSnapshotsState"
	tr := timerecord.NewTimeRecorder(method)
	log.Info(ctx, rpcReceived(method))

	t := NewGetCreateAllSnapshotsStateTask(ctx, node, req)

	err := node.sched.DdQueue.Enqueue(t)
	if err != nil {
		log.Warn(ctx, "GetCreateAllSnapshotsState failed to Enqueue",
			mlog.Err(err))
		return &milvuspb.GetCreateAllSnapshotsStateResponse{
			Status: merr.Status(err),
		}, nil
	}

	if err := t.WaitToFinish(); err != nil {
		log.Warn(ctx, "GetCreateAllSnapshotsState failed to WaitToFinish",
			mlog.Err(err))
		return &milvuspb.GetCreateAllSnapshotsStateResponse{
			Status: merr.Status(err),
		}, nil
	}

	metrics.ProxyReqLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
	return t.Result(), nil
}

func (node *Proxy) DropSnapshot(ctx context.Context, req *milvuspb.DropSnapshotRequest) (*commonpb.Status, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-DropSnapshot")
	defer sp.End()

	log := mlog.With(
		mlog.String("snapshotName", req.GetName()),
	)

	method := "DropSnapshot"
	tr := timerecord.NewTimeRecorder(method)
	log.Info(ctx, rpcReceived(method))

	t := NewDropSnapshotTask(ctx, node, req)

	err := node.sched.DdQueue.Enqueue(t)
	if err != nil {
		log.Warn(ctx, "DropSnapshot failed to Enqueue",
			mlog.Err(err))
		return merr.Status(err), nil
	}

	if err := t.WaitToFinish(); err != nil {
		log.Warn(ctx, "DropSnapshot failed to WaitToFinish",
			mlog.Err(err))
		return merr.Status(err), nil
	}

	metrics.ProxyReqLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
	return t.Result(), nil
}

func (node *Proxy) DescribeSnapshot(ctx context.Context, req *milvuspb.DescribeSnapshotRequest) (*milvuspb.DescribeSnapshotResponse, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-DescribeSnapshot")
	defer sp.End()

	log := mlog.With(
		mlog.String("snapshotName", req.GetName()),
	)

	method := "DescribeSnapshot"
	tr := timerecord.NewTimeRecorder(method)
	log.Info(ctx, rpcReceived(method))

	t := NewDescribeSnapshotTask(ctx, node, req)

	err := node.sched.DdQueue.Enqueue(t)
	if err != nil {
		log.Warn(ctx, "DescribeSnapshot failed to Enqueue",
			mlog.Err(err))
		return &milvuspb.DescribeSnapshotResponse{
			Status: merr.Status(err),
		}, nil
	}

	if err := t.WaitToFinish(); err != nil {
		log.Warn(ctx, "DescribeSnapshot failed to WaitToFinish",
			mlog.Err(err))
		return &milvuspb.DescribeSnapshotResponse{
			Status: merr.Status(err),
		}, nil
	}

	metrics.ProxyReqLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
	return t.Result(), nil
}

func (node *Proxy) ListSnapshots(ctx context.Context, req *milvuspb.ListSnapshotsRequest) (*milvuspb.ListSnapshotsResponse, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-ListSnapshots")
	defer sp.End()

	log := mlog.With(
		mlog.String("collectionName", req.GetCollectionName()))

	method := "ListSnapshots"
	tr := timerecord.NewTimeRecorder(method)
	log.Info(ctx, rpcReceived(method))

	t := NewListSnapshotsTask(ctx, node, req)

	err := node.sched.DdQueue.Enqueue(t)
	if err != nil {
		log.Warn(ctx, "ListSnapshots failed to Enqueue",
			mlog.Err(err))
		return &milvuspb.ListSnapshotsResponse{
			Status: merr.Status(err),
		}, nil
	}

	if err := t.WaitToFinish(); err != nil {
		log.Warn(ctx, "ListSnapshots failed to WaitToFinish",
			mlog.Err(err))
		return &milvuspb.ListSnapshotsResponse{
			Status: merr.Status(err),
		}, nil
	}

	metrics.ProxyReqLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
	return t.Result(), nil
}

func (node *Proxy) RestoreExternalSnapshot(ctx context.Context, req *milvuspb.RestoreExternalSnapshotRequest) (*milvuspb.RestoreExternalSnapshotResponse, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-RestoreExternalSnapshot")
	defer sp.End()

	if req == nil {
		err := merr.WrapErrParameterInvalidMsg("restore external snapshot request is nil")
		return &milvuspb.RestoreExternalSnapshotResponse{Status: merr.Status(err)}, nil
	}

	method := "RestoreExternalSnapshot"
	tr := timerecord.NewTimeRecorder(method)
	log := mlog.With(
		mlog.String("targetDb", req.GetDbName()),
		mlog.String("targetCollection", req.GetTargetCollectionName()),
		mlog.Bool("snapshotMetadataURISet", req.GetSnapshotMetadataUri() != ""),
		mlog.Bool("externalSpecSet", req.GetExternalSpec() != ""),
	)
	log.Info(ctx, rpcReceived(method))
	featureusage.Hit(featureusage.FeatureSnapshotRestore)

	if req.GetSnapshotMetadataUri() == "" {
		err := merr.WrapErrParameterInvalidMsg("snapshot_metadata_uri is required for restore external snapshot")
		return &milvuspb.RestoreExternalSnapshotResponse{Status: merr.Status(err)}, nil
	}
	resp, err := node.mixCoord.RestoreSnapshot(ctx, &datapb.RestoreSnapshotRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_RestoreExternalSnapshot),
		),
		TargetDbName:         req.GetDbName(),
		TargetCollectionName: req.GetTargetCollectionName(),
		External:             true,
		SnapshotS3Location:   req.GetSnapshotMetadataUri(),
		ExternalSpec:         req.GetExternalSpec(),
	})
	if err = merr.CheckRPCCall(resp, err); err != nil {
		log.Warn(ctx, "RestoreExternalSnapshot failed", mlog.Err(err))
		return &milvuspb.RestoreExternalSnapshotResponse{Status: merr.Status(err)}, nil
	}

	metrics.ProxyReqLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
	return &milvuspb.RestoreExternalSnapshotResponse{
		Status: resp.GetStatus(),
		JobId:  resp.GetJobId(),
	}, nil
}

func (node *Proxy) ExportSnapshot(ctx context.Context, req *milvuspb.ExportSnapshotRequest) (*milvuspb.ExportSnapshotResponse, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-ExportSnapshot")
	defer sp.End()

	if req == nil {
		err := merr.WrapErrParameterInvalidMsg("export snapshot request is nil")
		return &milvuspb.ExportSnapshotResponse{Status: merr.Status(err)}, nil
	}

	method := "ExportSnapshot"
	tr := timerecord.NewTimeRecorder(method)
	log := mlog.With(
		mlog.String("snapshotName", req.GetName()),
		mlog.String("dbName", req.GetDbName()),
		mlog.String("collectionName", req.GetCollectionName()),
		mlog.Bool("targetS3PathSet", req.GetTargetS3Path() != ""),
		mlog.Bool("externalSpecSet", req.GetExternalSpec() != ""),
	)
	log.Info(ctx, rpcReceived(method))
	featureusage.Hit(featureusage.FeatureSnapshotExport)

	if err := ValidateSnapshotName(req.GetName()); err != nil {
		return &milvuspb.ExportSnapshotResponse{Status: merr.Status(err)}, nil
	}
	if req.GetCollectionName() == "" {
		err := merr.WrapErrParameterInvalidMsg("collection_name is required for export snapshot")
		return &milvuspb.ExportSnapshotResponse{Status: merr.Status(err)}, nil
	}
	if req.GetTargetS3Path() == "" {
		err := merr.WrapErrParameterInvalidMsg("target_s3_path is required for export snapshot")
		return &milvuspb.ExportSnapshotResponse{Status: merr.Status(err)}, nil
	}

	collectionID, err := node.GetMetaCache().GetCollectionID(ctx, req.GetDbName(), req.GetCollectionName())
	if err != nil {
		log.Warn(ctx, "ExportSnapshot failed to resolve collection", mlog.Err(err))
		return &milvuspb.ExportSnapshotResponse{Status: merr.Status(err)}, nil
	}
	resp, err := node.mixCoord.ExportSnapshot(ctx, &datapb.ExportSnapshotRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_ExportSnapshot),
		),
		Name:         req.GetName(),
		CollectionId: collectionID,
		TargetS3Path: req.GetTargetS3Path(),
		ExternalSpec: req.GetExternalSpec(),
	})
	if err = merr.CheckRPCCall(resp, err); err != nil {
		log.Warn(ctx, "ExportSnapshot failed", mlog.Err(err))
		return &milvuspb.ExportSnapshotResponse{Status: merr.Status(err)}, nil
	}

	metrics.ProxyReqLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
	return &milvuspb.ExportSnapshotResponse{
		Status: resp.GetStatus(),
		JobId:  resp.GetJobId(),
	}, nil
}

func (node *Proxy) GetExportSnapshotState(
	ctx context.Context,
	req *milvuspb.GetExportSnapshotStateRequest,
) (*milvuspb.GetExportSnapshotStateResponse, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-GetExportSnapshotState")
	defer sp.End()

	method := "GetExportSnapshotState"
	tr := timerecord.NewTimeRecorder(method)
	if req == nil || req.GetJobId() <= 0 {
		err := merr.WrapErrParameterInvalidMsg("valid snapshot export job_id is required")
		return &milvuspb.GetExportSnapshotStateResponse{Status: merr.Status(err)}, nil
	}

	resp, err := node.mixCoord.GetExportSnapshotState(ctx, &datapb.GetExportSnapshotStateRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_GetExportSnapshotState),
		),
		JobId: req.GetJobId(),
	})
	if err = merr.CheckRPCCall(resp, err); err != nil {
		return &milvuspb.GetExportSnapshotStateResponse{Status: merr.Status(err)}, nil
	}

	metrics.ProxyReqLatency.WithLabelValues(
		strconv.FormatInt(paramtable.GetNodeID(), 10),
		method,
	).Observe(float64(tr.ElapseSpan().Milliseconds()))
	return &milvuspb.GetExportSnapshotStateResponse{
		Status: resp.GetStatus(),
		Info:   exportSnapshotJobInfoToPublic(resp.GetInfo()),
	}, nil
}

func exportSnapshotJobInfoToPublic(info *datapb.ExportSnapshotJobInfo) *milvuspb.ExportSnapshotInfo {
	if info == nil {
		return nil
	}
	metadataURI := ""
	if info.GetState() == datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted {
		metadataURI = info.GetSnapshotMetadataUri()
	}
	return &milvuspb.ExportSnapshotInfo{
		JobId:               info.GetJobId(),
		SnapshotName:        info.GetSnapshotName(),
		DbName:              info.GetDbName(),
		CollectionName:      info.GetCollectionName(),
		State:               exportSnapshotJobStateToPublic(info.GetState()),
		Progress:            info.GetProgress(),
		Reason:              info.GetReason(),
		StartTime:           info.GetStartTime(),
		TimeCost:            info.GetTimeCost(),
		TotalFiles:          info.GetTotalFiles(),
		CopiedFiles:         info.GetCopiedFiles(),
		SnapshotMetadataUri: metadataURI,
		TotalBytes:          info.GetTotalBytes(),
	}
}

func exportSnapshotJobStateToPublic(state datapb.ExportSnapshotJobState) milvuspb.ExportSnapshotState {
	switch state {
	case datapb.ExportSnapshotJobState_ExportSnapshotJobPending:
		return milvuspb.ExportSnapshotState_ExportSnapshotPending
	case datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting,
		datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing:
		return milvuspb.ExportSnapshotState_ExportSnapshotExecuting
	case datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted:
		return milvuspb.ExportSnapshotState_ExportSnapshotCompleted
	case datapb.ExportSnapshotJobState_ExportSnapshotJobFailed:
		return milvuspb.ExportSnapshotState_ExportSnapshotFailed
	default:
		return milvuspb.ExportSnapshotState_ExportSnapshotNone
	}
}

func (node *Proxy) RestoreSnapshot(ctx context.Context, req *milvuspb.RestoreSnapshotRequest) (*milvuspb.RestoreSnapshotResponse, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-RestoreSnapshot")
	defer sp.End()

	log := mlog.With(
		mlog.String("snapshotName", req.GetName()),
	)

	method := "RestoreSnapshot"
	tr := timerecord.NewTimeRecorder(method)
	log.Info(ctx, rpcReceived(method))
	featureusage.Hit(featureusage.FeatureSnapshotRestore)

	t := NewRestoreSnapshotTask(ctx, node, req)

	err := node.sched.DdQueue.Enqueue(t)
	if err != nil {
		log.Warn(ctx, "RestoreSnapshot failed to Enqueue",
			mlog.Err(err))
		return &milvuspb.RestoreSnapshotResponse{Status: merr.Status(err)}, nil
	}

	if err := t.WaitToFinish(); err != nil {
		log.Warn(ctx, "RestoreSnapshot failed to WaitToFinish",
			mlog.Err(err))
		return &milvuspb.RestoreSnapshotResponse{Status: merr.Status(err)}, nil
	}

	metrics.ProxyReqLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
	return t.Result(), nil
}

func (node *Proxy) GetRestoreSnapshotState(ctx context.Context, req *milvuspb.GetRestoreSnapshotStateRequest) (*milvuspb.GetRestoreSnapshotStateResponse, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-GetRestoreSnapshotState")
	defer sp.End()

	log := mlog.With(
		mlog.Int64("jobID", req.GetJobId()),
	)

	method := "GetRestoreSnapshotState"
	tr := timerecord.NewTimeRecorder(method)
	log.Info(ctx, rpcReceived(method))

	t := NewGetRestoreSnapshotStateTask(ctx, node, req)

	err := node.sched.DdQueue.Enqueue(t)
	if err != nil {
		log.Warn(ctx, "GetRestoreSnapshotState failed to Enqueue",
			mlog.Err(err))
		return &milvuspb.GetRestoreSnapshotStateResponse{
			Status: merr.Status(err),
		}, nil
	}

	if err := t.WaitToFinish(); err != nil {
		log.Warn(ctx, "GetRestoreSnapshotState failed to WaitToFinish",
			mlog.Err(err))
		// DataCoord reports an absent job as ImportSysFailed.
		err = hideMissingJob(ctx, err, merr.ErrImportSysFailed,
			commonpb.ObjectPrivilege_PrivilegeRestoreSnapshot.String(), restoreJobDenied)
		return &milvuspb.GetRestoreSnapshotStateResponse{
			Status: merr.Status(err),
		}, nil
	}
	targetVisible, target, err := node.authorizeRestoreSnapshotJob(ctx, t.JobInfo())
	if err != nil {
		log.Info(ctx, "GetRestoreSnapshotState not authorized", mlog.Err(err))
		return &milvuspb.GetRestoreSnapshotStateResponse{
			Status: merr.Status(err),
		}, nil
	}
	result := t.Result()
	if result.GetInfo() != nil {
		switch {
		case target != nil:
			// Name the target as it was authorized, not as the metadata cache,
			// which can lag a rename, last saw it.
			result.Info.DbName = target.dbName
			result.Info.CollectionName = target.collectionName
		case !targetVisible:
			// Allowed through the source collection or an external restore,
			// not through the target: the job's state is the caller's, the
			// target's database and name are not.
			result.Info.DbName = ""
			result.Info.CollectionName = ""
		}
	}

	metrics.ProxyReqLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
	return result, nil
}

func (node *Proxy) ListRestoreSnapshotJobs(ctx context.Context, req *milvuspb.ListRestoreSnapshotJobsRequest) (*milvuspb.ListRestoreSnapshotJobsResponse, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-ListRestoreSnapshotJobs")
	defer sp.End()

	log := mlog.With(
		mlog.String("collectionName", req.GetCollectionName()),
	)

	method := "ListRestoreSnapshotJobs"
	tr := timerecord.NewTimeRecorder(method)
	log.Info(ctx, rpcReceived(method))

	t := NewListRestoreSnapshotJobsTask(ctx, node, req)

	err := node.sched.DdQueue.Enqueue(t)
	if err != nil {
		log.Warn(ctx, "ListRestoreSnapshotJobs failed to Enqueue",
			mlog.Err(err))
		return &milvuspb.ListRestoreSnapshotJobsResponse{
			Status: merr.Status(err),
		}, nil
	}

	if err := t.WaitToFinish(); err != nil {
		log.Warn(ctx, "ListRestoreSnapshotJobs failed to WaitToFinish",
			mlog.Err(err))
		return &milvuspb.ListRestoreSnapshotJobsResponse{
			Status: merr.Status(err),
		}, nil
	}

	metrics.ProxyReqLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
	return t.Result(), nil
}

func (node *Proxy) PinSnapshotData(ctx context.Context, req *milvuspb.PinSnapshotDataRequest) (*milvuspb.PinSnapshotDataResponse, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-PinSnapshotData")
	defer sp.End()

	log := mlog.With(
		mlog.String("snapshotName", req.GetName()),
		mlog.String("collectionName", req.GetCollectionName()),
		mlog.String("dbName", req.GetDbName()),
	)

	method := "PinSnapshotData"
	tr := timerecord.NewTimeRecorder(method)
	log.Info(ctx, rpcReceived(method))

	t := NewPinSnapshotDataTask(ctx, node, req)

	if err := node.sched.DdQueue.Enqueue(t); err != nil {
		log.Warn(ctx, "PinSnapshotData failed to Enqueue",
			mlog.Err(err))
		return &milvuspb.PinSnapshotDataResponse{
			Status: merr.Status(err),
		}, nil
	}

	if err := t.WaitToFinish(); err != nil {
		log.Warn(ctx, "PinSnapshotData failed to WaitToFinish",
			mlog.Err(err))
		return &milvuspb.PinSnapshotDataResponse{
			Status: merr.Status(err),
		}, nil
	}

	metrics.ProxyReqLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
	return t.Result(), nil
}

func (node *Proxy) UnpinSnapshotData(ctx context.Context, req *milvuspb.UnpinSnapshotDataRequest) (*commonpb.Status, error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-UnpinSnapshotData")
	defer sp.End()

	log := mlog.With(
		mlog.Int64("pinID", req.GetPinId()),
	)

	method := "UnpinSnapshotData"
	tr := timerecord.NewTimeRecorder(method)
	log.Info(ctx, rpcReceived(method))

	t := NewUnpinSnapshotDataTask(ctx, node, req)

	if err := node.sched.DdQueue.Enqueue(t); err != nil {
		log.Warn(ctx, "UnpinSnapshotData failed to Enqueue",
			mlog.Err(err))
		return merr.Status(err), nil
	}

	if err := t.WaitToFinish(); err != nil {
		log.Warn(ctx, "UnpinSnapshotData failed to WaitToFinish",
			mlog.Err(err))
		return merr.Status(err), nil
	}

	metrics.ProxyReqLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), method).Observe(float64(tr.ElapseSpan().Milliseconds()))
	return t.Result(), nil
}
