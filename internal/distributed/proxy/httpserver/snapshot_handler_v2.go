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

package httpserver

import (
	"context"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (h *HandlersV2) createSnapshot(ctx context.Context, c *gin.Context, anyReq any, dbName string) (interface{}, error) {
	httpReq := anyReq.(*CreateSnapshotReq)
	req := &milvuspb.CreateSnapshotRequest{
		DbName:                      dbName,
		CollectionName:              httpReq.CollectionName,
		Name:                        httpReq.SnapshotName,
		Description:                 httpReq.Description,
		CompactionProtectionSeconds: httpReq.CompactionProtectionSeconds,
	}
	c.Set(ContextRequest, req)

	resp, err := h.wrapperProxyWithLimit(ctx, c, req, h.checkAuth, false, "/milvus.proto.milvus.MilvusService/CreateSnapshot", true, h.proxy, func(reqCtx context.Context, req any) (interface{}, error) {
		return h.proxy.CreateSnapshot(reqCtx, req.(*milvuspb.CreateSnapshotRequest))
	})
	if err == nil {
		HTTPReturn(c, http.StatusOK, wrapperReturnDefault())
	}
	return resp, err
}

func batchSnapshotJobID(c *gin.Context, id int64) any {
	allowInt64, _ := strconv.ParseBool(c.Request.Header.Get(HTTPHeaderAllowInt64))
	return formatRESTInt64(id, allowInt64)
}

func (h *HandlersV2) createAllSnapshots(ctx context.Context, c *gin.Context, anyReq any, _ string) (any, error) {
	httpReq := anyReq.(*CreateAllSnapshotsReq)
	req := &milvuspb.CreateAllSnapshotsRequest{
		Name:                        httpReq.SnapshotName,
		Description:                 httpReq.Description,
		CompactionProtectionSeconds: httpReq.CompactionProtectionSeconds,
	}
	c.Set(ContextRequest, req)
	resp, err := h.wrapperProxyWithLimit(ctx, c, req, h.checkAuth, false, "/milvus.proto.milvus.MilvusService/CreateAllSnapshots", true, h.proxy, func(reqCtx context.Context, req any) (any, error) {
		return h.proxy.CreateAllSnapshots(reqCtx, req.(*milvuspb.CreateAllSnapshotsRequest))
	})
	if err != nil {
		return resp, err
	}
	result, _ := resp.(*milvuspb.CreateAllSnapshotsResponse)
	if result.GetStatus() == nil || result.GetJobId() <= 0 {
		err := merr.WrapErrServiceInternalMsg("incomplete CreateAllSnapshots response")
		abortRESTProxyError(c, resp, err)
		return nil, err
	}
	HTTPReturn(c, http.StatusOK, gin.H{
		HTTPReturnCode: merr.Code(nil),
		HTTPReturnData: gin.H{"jobId": batchSnapshotJobID(c, result.GetJobId())},
	})
	return resp, nil
}

func (h *HandlersV2) getCreateAllSnapshotsState(ctx context.Context, c *gin.Context, anyReq any, _ string) (any, error) {
	jobID, err := anyReq.(*GetCreateAllSnapshotsStateReq).JobID.Int64()
	if err != nil || jobID <= 0 {
		paramErr := merr.WrapErrParameterInvalidMsg("jobId must be a positive int64")
		HTTPAbortReturn(c, http.StatusOK, gin.H{HTTPReturnCode: merr.Code(paramErr), HTTPReturnMessage: paramErr.Error()})
		return nil, paramErr
	}
	req := &milvuspb.GetCreateAllSnapshotsStateRequest{JobId: jobID}
	c.Set(ContextRequest, req)
	resp, err := h.wrapperProxyWithLimit(ctx, c, req, h.checkAuth, false, "/milvus.proto.milvus.MilvusService/GetCreateAllSnapshotsState", true, h.proxy, func(reqCtx context.Context, req any) (any, error) {
		return h.proxy.GetCreateAllSnapshotsState(reqCtx, req.(*milvuspb.GetCreateAllSnapshotsStateRequest))
	})
	if err != nil {
		return resp, err
	}
	result, _ := resp.(*milvuspb.GetCreateAllSnapshotsStateResponse)
	info := result.GetInfo()
	if result.GetStatus() == nil || info.GetJobId() != jobID || info.GetState() == milvuspb.BatchSnapshotJobState_BatchSnapshotJobNone {
		err := merr.WrapErrServiceInternalMsg("invalid GetCreateAllSnapshotsState response")
		abortRESTProxyError(c, resp, err)
		return nil, err
	}
	HTTPReturn(c, http.StatusOK, gin.H{
		HTTPReturnCode: merr.Code(nil),
		HTTPReturnData: gin.H{
			"jobId":                batchSnapshotJobID(c, info.GetJobId()),
			"snapshotName":         info.GetSnapshotName(),
			"state":                info.GetState().String(),
			"progress":             info.GetProgress(),
			"reason":               info.GetReason(),
			"startTime":            info.GetStartTime(),
			"timeCost":             info.GetTimeCost(),
			"totalCollections":     info.GetTotalCollections(),
			"succeededCollections": info.GetSucceededCollections(),
			"skippedCollections":   info.GetSkippedCollections(),
			"failedCollections":    info.GetFailedCollections(),
		},
	})
	return resp, nil
}

func (h *HandlersV2) dropSnapshot(ctx context.Context, c *gin.Context, anyReq any, dbName string) (interface{}, error) {
	httpReq := anyReq.(*SnapshotReq)
	req := &milvuspb.DropSnapshotRequest{
		DbName:         dbName,
		CollectionName: httpReq.CollectionName,
		Name:           httpReq.SnapshotName,
	}
	c.Set(ContextRequest, req)

	resp, err := h.wrapperProxyWithLimit(ctx, c, req, h.checkAuth, false, "/milvus.proto.milvus.MilvusService/DropSnapshot", true, h.proxy, func(reqCtx context.Context, req any) (interface{}, error) {
		return h.proxy.DropSnapshot(reqCtx, req.(*milvuspb.DropSnapshotRequest))
	})
	if err == nil {
		HTTPReturn(c, http.StatusOK, wrapperReturnDefault())
	}
	return resp, err
}

func (h *HandlersV2) listSnapshots(ctx context.Context, c *gin.Context, anyReq any, dbName string) (interface{}, error) {
	httpReq := anyReq.(*CollectionNameReq)
	req := &milvuspb.ListSnapshotsRequest{
		DbName:         dbName,
		CollectionName: httpReq.CollectionName,
	}
	c.Set(ContextRequest, req)

	resp, err := h.wrapperProxyWithLimit(ctx, c, req, h.checkAuth, false, "/milvus.proto.milvus.MilvusService/ListSnapshots", true, h.proxy, func(reqCtx context.Context, req any) (interface{}, error) {
		return h.proxy.ListSnapshots(reqCtx, req.(*milvuspb.ListSnapshotsRequest))
	})
	if err == nil {
		result := resp.(*milvuspb.ListSnapshotsResponse)
		allowInt64, _ := strconv.ParseBool(c.Request.Header.Get(HTTPHeaderAllowInt64))
		summaries := make([]gin.H, 0, len(result.GetSnapshotSummaries()))
		for _, info := range result.GetSnapshotSummaries() {
			summaries = append(summaries, gin.H{
				"name":        info.GetName(),
				"createTs":    formatRESTInt64(info.GetCreateTs(), allowInt64),
				"createUtcTs": formatRESTInt64(info.GetCreateUtcTs(), allowInt64),
				"description": info.GetDescription(),
			})
		}
		body := wrapperReturnList(result.GetSnapshots())
		body["snapshotSummaries"] = summaries
		HTTPReturn(c, http.StatusOK, body)
	}
	return resp, err
}

func (h *HandlersV2) describeSnapshot(ctx context.Context, c *gin.Context, anyReq any, dbName string) (interface{}, error) {
	httpReq := anyReq.(*SnapshotReq)
	req := &milvuspb.DescribeSnapshotRequest{
		DbName:         dbName,
		CollectionName: httpReq.CollectionName,
		Name:           httpReq.SnapshotName,
	}
	c.Set(ContextRequest, req)

	resp, err := h.wrapperProxyWithLimit(ctx, c, req, h.checkAuth, false, "/milvus.proto.milvus.MilvusService/DescribeSnapshot", true, h.proxy, func(reqCtx context.Context, req any) (interface{}, error) {
		return h.proxy.DescribeSnapshot(reqCtx, req.(*milvuspb.DescribeSnapshotRequest))
	})
	if err == nil {
		snapshot := resp.(*milvuspb.DescribeSnapshotResponse)
		allowInt64, _ := strconv.ParseBool(c.Request.Header.Get(HTTPHeaderAllowInt64))
		HTTPReturn(c, http.StatusOK, gin.H{
			HTTPReturnCode: merr.Code(nil),
			HTTPReturnData: gin.H{
				"snapshotName":   snapshot.GetName(),
				"description":    snapshot.GetDescription(),
				"collectionName": snapshot.GetCollectionName(),
				"partitionNames": snapshot.GetPartitionNames(),
				"createTs":       formatRESTInt64(snapshot.GetCreateTs(), allowInt64),
				"s3Location":     snapshot.GetS3Location(),
			},
		})
	}
	return resp, err
}

func (h *HandlersV2) restoreSnapshot(ctx context.Context, c *gin.Context, anyReq any, dbName string) (interface{}, error) {
	httpReq := anyReq.(*RestoreSnapshotReq)
	targetDBName := httpReq.TargetDbName
	if targetDBName == "" {
		targetDBName = c.Request.Header.Get(HTTPHeaderDBName)
		if targetDBName == "" {
			targetDBName = DefaultDbName
		}
	}
	req := &milvuspb.RestoreSnapshotRequest{
		Name:                 httpReq.SnapshotName,
		DbName:               dbName,
		CollectionName:       httpReq.SourceCollectionName,
		TargetDbName:         targetDBName,
		TargetCollectionName: httpReq.TargetCollectionName,
	}
	c.Set(ContextRequest, req)

	resp, err := h.wrapperProxyWithLimit(ctx, c, req, h.checkAuth, false, "/milvus.proto.milvus.MilvusService/RestoreSnapshot", true, h.proxy, func(reqCtx context.Context, req any) (interface{}, error) {
		return h.proxy.RestoreSnapshot(reqCtx, req.(*milvuspb.RestoreSnapshotRequest))
	})
	if err == nil {
		allowInt64, _ := strconv.ParseBool(c.Request.Header.Get(HTTPHeaderAllowInt64))
		HTTPReturn(c, http.StatusOK, gin.H{
			HTTPReturnCode: merr.Code(nil),
			HTTPReturnData: gin.H{
				"jobId": formatRESTInt64(resp.(*milvuspb.RestoreSnapshotResponse).GetJobId(), allowInt64),
			},
		})
	}
	return resp, err
}

func (h *HandlersV2) pinSnapshotData(ctx context.Context, c *gin.Context, anyReq any, dbName string) (interface{}, error) {
	httpReq := anyReq.(*PinSnapshotDataReq)
	req := &milvuspb.PinSnapshotDataRequest{
		Name:           httpReq.SnapshotName,
		DbName:         dbName,
		CollectionName: httpReq.CollectionName,
		TtlSeconds:     httpReq.TTLSeconds,
	}
	c.Set(ContextRequest, req)

	resp, err := h.wrapperProxyWithLimit(ctx, c, req, h.checkAuth, false, "/milvus.proto.milvus.MilvusService/PinSnapshotData", true, h.proxy, func(reqCtx context.Context, req any) (interface{}, error) {
		return h.proxy.PinSnapshotData(reqCtx, req.(*milvuspb.PinSnapshotDataRequest))
	})
	if err == nil {
		allowInt64, _ := strconv.ParseBool(c.Request.Header.Get(HTTPHeaderAllowInt64))
		HTTPReturn(c, http.StatusOK, gin.H{
			HTTPReturnCode: merr.Code(nil),
			HTTPReturnData: gin.H{
				"pinId": formatRESTInt64(resp.(*milvuspb.PinSnapshotDataResponse).GetPinId(), allowInt64),
			},
		})
	}
	return resp, err
}

func (h *HandlersV2) unpinSnapshotData(ctx context.Context, c *gin.Context, anyReq any, dbName string) (interface{}, error) {
	httpReq := anyReq.(*UnpinSnapshotDataReq)
	pinID, err := strconv.ParseInt(httpReq.PinID, 10, 64)
	if err != nil || pinID <= 0 {
		paramErr := merr.WrapErrParameterInvalidMsg("pinId must be a positive decimal int64, got %q", httpReq.PinID)
		HTTPAbortReturn(c, http.StatusOK, gin.H{HTTPReturnCode: merr.Code(paramErr), HTTPReturnMessage: paramErr.Error()})
		return nil, paramErr
	}
	req := &milvuspb.UnpinSnapshotDataRequest{
		PinId: pinID,
	}
	c.Set(ContextRequest, req)

	resp, err := h.wrapperProxyWithLimit(ctx, c, req, h.checkAuth, false, "/milvus.proto.milvus.MilvusService/UnpinSnapshotData", true, h.proxy, func(reqCtx context.Context, req any) (interface{}, error) {
		return h.proxy.UnpinSnapshotData(reqCtx, req.(*milvuspb.UnpinSnapshotDataRequest))
	})
	if err == nil {
		HTTPReturn(c, http.StatusOK, wrapperReturnDefault())
	}
	return resp, err
}
