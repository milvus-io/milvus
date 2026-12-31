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
	"encoding/base64"
	"net/http"
	"strconv"
	"sync"

	"github.com/google/uuid"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	management "github.com/milvus-io/milvus/internal/http"
	"github.com/milvus-io/milvus/internal/http/response"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// this file contains proxy management restful API handler
var mgrRouteRegisterOnce sync.Once

func RegisterMgrRoute(proxy *Proxy) {
	mgrRouteRegisterOnce.Do(func() {
		// All /management/* routes are gated by common.security.adminAuthEnabled.
		// When the flag is true, requests must present HTTP Basic Auth with
		// the milvus root user's credentials; when false (default), behavior
		// is unchanged from earlier releases.
		routes := []struct {
			path    string
			handler http.HandlerFunc
		}{
			{management.RouteGcPause, proxy.PauseDatacoordGC},
			{management.RouteGcResume, proxy.ResumeDatacoordGC},
			{management.RouteCommitBackfill, proxy.CommitBackfillResult},
			{management.RouteListQueryNode, proxy.ListQueryNode},
			{management.RouteGetQueryNodeDistribution, proxy.GetQueryNodeDistribution},
			{management.RouteSuspendQueryCoordBalance, proxy.SuspendQueryCoordBalance},
			{management.RouteResumeQueryCoordBalance, proxy.ResumeQueryCoordBalance},
			{management.RouteSuspendQueryNode, proxy.SuspendQueryNode},
			{management.RouteResumeQueryNode, proxy.ResumeQueryNode},
			{management.RouteTransferSegment, proxy.TransferSegment},
			{management.RouteTransferChannel, proxy.TransferChannel},
			{management.RouteCheckQueryNodeDistribution, proxy.CheckQueryNodeDistribution},
			{management.RouteClearReadTaskQueue, proxy.ClearReadTaskQueueManagement},
			{management.RouteQueryCoordBalanceStatus, proxy.CheckQueryCoordBalanceStatus},
			{management.RouteBackupEZ, proxy.BackupEZ},
		}
		// On by default. An operator who turns it off removes the route: it is
		// not registered at all. The handler verifies root Basic Auth on its
		// own, independent of common.security.adminAuthEnabled.
		if paramtable.Get().CommonCfg.FeatureUsageEnabled.GetAsBool() {
			routes = append(routes, struct {
				path    string
				handler http.HandlerFunc
			}{management.RouteFeatureUsage, proxy.FeatureUsage})
		}
		for _, r := range routes {
			management.Register(&management.Handler{
				Path:        r.path,
				HandlerFunc: r.handler,
				AdminAuth:   true,
			})
		}
	})
}

// EncodeTicket encodes the ticket with token and collectionID
func EncodeTicket(token string, collectionID string) string {
	if collectionID == "" {
		collectionID = "-1"
	}
	m := map[string]string{
		"token":         token,
		"collection_id": collectionID,
	}
	bytes, _ := json.Marshal(m)
	ticket := base64.StdEncoding.EncodeToString(bytes)
	return ticket
}

// DecodeTicket decodes the ticket to get token and collectionID
func DecodeTicket(ticket string) (string, string, error) {
	bytes, err := base64.StdEncoding.DecodeString(ticket)
	if err != nil {
		return "", "", err
	}
	m := make(map[string]string)
	err = json.Unmarshal(bytes, &m)
	if err != nil {
		return "", "", err
	}
	return m["token"], m["collection_id"], nil
}

func (node *Proxy) PauseDatacoordGC(w http.ResponseWriter, req *http.Request) {
	pauseSeconds := req.URL.Query().Get("pause_seconds")
	// generate ticket for request
	token := uuid.New().String()
	ticket := EncodeTicket(token, req.URL.Query().Get("collection_id"))
	params := []*commonpb.KeyValuePair{
		{Key: "duration", Value: pauseSeconds},
		{Key: "ticket", Value: ticket},
	}
	if req.URL.Query().Has("collection_id") {
		params = append(params, &commonpb.KeyValuePair{
			Key:   "collection_id",
			Value: req.URL.Query().Get("collection_id"),
		})
	}

	resp, err := node.mixCoord.GcControl(req.Context(), &datapb.GcControlRequest{
		Base:    commonpbutil.NewMsgBase(),
		Command: datapb.GcCommand_Pause,
		Params:  params,
	})
	if err != nil {
		response.Message(w, http.StatusInternalServerError, "failed to pause garbage collection, "+err.Error())
		return
	}
	if resp.GetErrorCode() != commonpb.ErrorCode_Success {
		response.Message(w, http.StatusInternalServerError, "failed to pause garbage collection, "+resp.GetReason())
		return
	}
	response.JSON(w, http.StatusOK, map[string]string{"msg": "OK", "ticket": ticket})
}

type commitBackfillSegmentStatusJSON struct {
	SegmentID int64  `json:"segment_id,omitempty"`
	OK        bool   `json:"ok"`
	Reason    string `json:"reason,omitempty"`
	Kind      string `json:"kind,omitempty"`
}

func toCommitBackfillSegmentStatusesJSON(statuses []*datapb.CommitBackfillResultSegmentStatus) []*commitBackfillSegmentStatusJSON {
	result := make([]*commitBackfillSegmentStatusJSON, 0, len(statuses))
	for _, status := range statuses {
		if status == nil {
			result = append(result, nil)
			continue
		}
		result = append(result, &commitBackfillSegmentStatusJSON{
			SegmentID: status.GetSegmentId(),
			OK:        status.GetOk(),
			Reason:    status.GetReason(),
			Kind:      status.GetKind(),
		})
	}
	return result
}

// CommitBackfillResult is the proxy-side handler for the
// /management/datacoord/backfill/commit endpoint. It forwards the S3 result
// path to DataCoord.CommitBackfillResult and returns the aggregated
// per-segment commit status as JSON.
func (node *Proxy) CommitBackfillResult(w http.ResponseWriter, req *http.Request) {
	resultPath := req.URL.Query().Get("result_path")
	if resultPath == "" {
		response.Message(w, http.StatusBadRequest, "result_path query parameter is required")
		return
	}

	resp, err := node.mixCoord.CommitBackfillResult(req.Context(), &datapb.CommitBackfillResultRequest{
		Base:       commonpbutil.NewMsgBase(),
		ResultPath: resultPath,
	})
	if err != nil {
		response.Message(w, http.StatusInternalServerError, "failed to commit backfill result, "+err.Error())
		return
	}
	if !merr.Ok(resp.GetStatus()) {
		// Even on failure we include the per-segment diagnostics so callers can
		// see which segments tripped pre-validation.
		response.JSON(w, http.StatusInternalServerError, map[string]interface{}{
			"msg":                "failed to commit backfill result, " + resp.GetStatus().GetReason(),
			"total_segments":     resp.GetTotalSegments(),
			"committed_segments": resp.GetCommittedSegments(),
			"failed_segments":    resp.GetFailedSegments(),
			"segment_statuses":   toCommitBackfillSegmentStatusesJSON(resp.GetSegmentStatuses()),
		})
		return
	}
	response.JSON(w, http.StatusOK, map[string]interface{}{
		"msg":                "OK",
		"total_segments":     resp.GetTotalSegments(),
		"committed_segments": resp.GetCommittedSegments(),
		"failed_segments":    resp.GetFailedSegments(),
		"segment_statuses":   toCommitBackfillSegmentStatusesJSON(resp.GetSegmentStatuses()),
	})
}

func (node *Proxy) ResumeDatacoordGC(w http.ResponseWriter, req *http.Request) {
	ticket := req.URL.Query().Get("ticket")
	var collectionID string
	var err error
	// allow empty ticket for backward compatibility
	if ticket != "" {
		_, collectionID, err = DecodeTicket(ticket)
		if err != nil {
			response.Message(w, http.StatusBadRequest, "failed to decode ticket, "+err.Error())
			return
		}
	}
	params := []*commonpb.KeyValuePair{
		{Key: "ticket", Value: ticket},
	}
	// only forward collection_id when the ticket carries one, an empty value
	// fails to parse on the coordinator side and rejects the whole request
	if collectionID != "" {
		params = append(params, &commonpb.KeyValuePair{
			Key:   "collection_id",
			Value: collectionID,
		})
	}

	resp, err := node.mixCoord.GcControl(req.Context(), &datapb.GcControlRequest{
		Base:    commonpbutil.NewMsgBase(),
		Command: datapb.GcCommand_Resume,
		Params:  params,
	})
	if err != nil {
		response.Message(w, http.StatusInternalServerError, "failed to resume garbage collection, "+err.Error())
		return
	}
	if resp.GetErrorCode() != commonpb.ErrorCode_Success {
		response.Message(w, http.StatusInternalServerError, "failed to resume garbage collection, "+resp.GetReason())
		return
	}
	response.Message(w, http.StatusOK, "OK")
}

func (node *Proxy) ListQueryNode(w http.ResponseWriter, req *http.Request) {
	resp, err := node.mixCoord.ListQueryNode(req.Context(), &querypb.ListQueryNodeRequest{
		Base: commonpbutil.NewMsgBase(),
	})
	if err != nil {
		response.Message(w, http.StatusInternalServerError, "failed to list query node, "+err.Error())
		return
	}

	if !merr.Ok(resp.GetStatus()) {
		response.Message(w, http.StatusInternalServerError, "failed to list query node, "+resp.GetStatus().GetReason())
		return
	}

	// Omit the RPC status from the HTTP response.
	resp.Status = nil
	response.JSON(w, http.StatusOK, resp)
}

func (node *Proxy) GetQueryNodeDistribution(w http.ResponseWriter, req *http.Request) {
	err := req.ParseForm() //nolint:gosec // internal admin endpoint
	if err != nil {
		response.Message(w, http.StatusBadRequest, "failed to get query node distribution, "+err.Error())
		return
	}

	nodeID, err := strconv.ParseInt(req.FormValue("node_id"), 10, 64) //nolint:gosec // internal admin endpoint
	if err != nil {
		response.Message(w, http.StatusBadRequest, "failed to get query node distribution, "+err.Error())
		return
	}

	resp, err := node.mixCoord.GetQueryNodeDistribution(req.Context(), &querypb.GetQueryNodeDistributionRequest{
		Base:   commonpbutil.NewMsgBase(),
		NodeID: nodeID,
	})
	if err != nil {
		response.Message(w, http.StatusInternalServerError, "failed to get query node distribution, "+err.Error())
		return
	}

	if !merr.Ok(resp.GetStatus()) {
		response.Message(w, http.StatusInternalServerError, "failed to get query node distribution, "+resp.GetStatus().GetReason())
		return
	}

	// Use string array for SealedSegmentIDs to prevent precision loss in JSON parsers.
	// Large integers (int64) may be incorrectly rounded when parsed as double.
	type distribution struct {
		Channels         []string `json:"channel_names"`
		SealedSegmentIDs []string `json:"sealed_segmentIDs"`
	}

	dist := distribution{
		Channels: resp.ChannelNames,
		SealedSegmentIDs: lo.Map(resp.SealedSegmentIDs, func(id int64, _ int) string {
			return strconv.FormatInt(id, 10)
		}),
	}

	response.JSON(w, http.StatusOK, dist)
}

func (node *Proxy) SuspendQueryCoordBalance(w http.ResponseWriter, req *http.Request) {
	resp, err := node.mixCoord.SuspendBalance(req.Context(), &querypb.SuspendBalanceRequest{
		Base: commonpbutil.NewMsgBase(),
	})
	if err != nil {
		response.Message(w, http.StatusInternalServerError, "failed to suspend balance, "+err.Error())
		return
	}

	if !merr.Ok(resp) {
		response.Message(w, http.StatusInternalServerError, "failed to suspend balance, "+resp.GetReason())
		return
	}
	response.Message(w, http.StatusOK, "OK")
}

func (node *Proxy) ResumeQueryCoordBalance(w http.ResponseWriter, req *http.Request) {
	resp, err := node.mixCoord.ResumeBalance(req.Context(), &querypb.ResumeBalanceRequest{
		Base: commonpbutil.NewMsgBase(),
	})
	if err != nil {
		response.Message(w, http.StatusInternalServerError, "failed to resume balance, "+err.Error())
		return
	}

	if !merr.Ok(resp) {
		response.Message(w, http.StatusInternalServerError, "failed to resume balance, "+resp.GetReason())
		return
	}
	response.Message(w, http.StatusOK, "OK")
}

func (node *Proxy) CheckQueryCoordBalanceStatus(w http.ResponseWriter, req *http.Request) {
	resp, err := node.mixCoord.CheckBalanceStatus(req.Context(), &querypb.CheckBalanceStatusRequest{
		Base: commonpbutil.NewMsgBase(),
	})
	if err != nil {
		response.Message(w, http.StatusInternalServerError, "failed to check balance status, "+err.Error())
		return
	}

	if !merr.Ok(resp.GetStatus()) {
		response.Message(w, http.StatusInternalServerError, "failed to check balance status, "+resp.GetStatus().GetReason())
		return
	}
	balanceStatus := "suspended"
	if resp.IsActive {
		balanceStatus = "active"
	}
	response.JSON(w, http.StatusOK, map[string]string{"msg": "OK", "status": balanceStatus})
}

// Deprecated: retained as a successful no-op for legacy management clients.
func (node *Proxy) ClearReadTaskQueueManagement(w http.ResponseWriter, req *http.Request) {
	response.Message(w, http.StatusOK, "deprecated: ClearReadTaskQueue is unsupported; no queues were cleared")
}

func (node *Proxy) SuspendQueryNode(w http.ResponseWriter, req *http.Request) {
	err := req.ParseForm() //nolint:gosec // internal admin endpoint
	if err != nil {
		response.Message(w, http.StatusBadRequest, "failed to suspend node, "+err.Error())
		return
	}

	nodeID, err := strconv.ParseInt(req.FormValue("node_id"), 10, 64) //nolint:gosec // internal admin endpoint
	if err != nil {
		response.Message(w, http.StatusBadRequest, "failed to suspend node, "+err.Error())
		return
	}
	resp, err := node.mixCoord.SuspendNode(req.Context(), &querypb.SuspendNodeRequest{
		Base:   commonpbutil.NewMsgBase(),
		NodeID: nodeID,
	})
	if err != nil {
		response.Message(w, http.StatusInternalServerError, "failed to suspend node, "+err.Error())
		return
	}

	if !merr.Ok(resp) {
		response.Message(w, http.StatusInternalServerError, "failed to suspend node, "+resp.GetReason())
		return
	}
	response.Message(w, http.StatusOK, "OK")
}

func (node *Proxy) ResumeQueryNode(w http.ResponseWriter, req *http.Request) {
	err := req.ParseForm() //nolint:gosec // internal admin endpoint
	if err != nil {
		response.Message(w, http.StatusBadRequest, "failed to resume node, "+err.Error())
		return
	}

	nodeID, err := strconv.ParseInt(req.FormValue("node_id"), 10, 64) //nolint:gosec // internal admin endpoint
	if err != nil {
		response.Message(w, http.StatusBadRequest, "failed to resume node, "+err.Error())
		return
	}
	resp, err := node.mixCoord.ResumeNode(req.Context(), &querypb.ResumeNodeRequest{
		Base:   commonpbutil.NewMsgBase(),
		NodeID: nodeID,
	})
	if err != nil {
		response.Message(w, http.StatusInternalServerError, "failed to resume node, "+err.Error())
		return
	}

	if !merr.Ok(resp) {
		response.Message(w, http.StatusInternalServerError, "failed to resume node, "+resp.GetReason())
		return
	}
	response.Message(w, http.StatusOK, "OK")
}

func (node *Proxy) TransferSegment(w http.ResponseWriter, req *http.Request) {
	err := req.ParseForm() //nolint:gosec // internal admin endpoint
	if err != nil {
		response.Message(w, http.StatusBadRequest, "failed to transfer segment, "+err.Error())
		return
	}

	request := &querypb.TransferSegmentRequest{
		Base: commonpbutil.NewMsgBase(),
	}

	source, err := strconv.ParseInt(req.FormValue("source_node_id"), 10, 64) //nolint:gosec // internal admin endpoint
	if err != nil {
		response.Message(w, http.StatusBadRequest, "failed to transfer segment, "+err.Error())
		return
	}
	request.SourceNodeID = source

	target := req.FormValue("target_node_id") //nolint:gosec // internal admin endpoint
	if len(target) == 0 {
		request.ToAllNodes = true
	} else {
		value, err := strconv.ParseInt(target, 10, 64)
		if err != nil {
			response.Message(w, http.StatusBadRequest, "failed to transfer segment, "+err.Error())
			return
		}
		request.TargetNodeID = value
	}

	segmentID := req.FormValue("segment_id") //nolint:gosec // internal admin endpoint
	if len(segmentID) == 0 {
		request.TransferAll = true
	} else {
		value, err := strconv.ParseInt(segmentID, 10, 64)
		if err != nil {
			response.Message(w, http.StatusBadRequest, "failed to transfer segment, "+err.Error())
			return
		}
		request.SegmentID = value
	}

	// Legacy copy_mode parameters are ignored; all transfers are moves.

	resp, err := node.mixCoord.TransferSegment(req.Context(), request)
	if err != nil {
		response.Message(w, http.StatusInternalServerError, "failed to transfer segment, "+err.Error())
		return
	}

	if !merr.Ok(resp) {
		response.Message(w, http.StatusInternalServerError, "failed to transfer segment, "+resp.GetReason())
		return
	}
	response.Message(w, http.StatusOK, "OK")
}

// Deprecated: channel migration is managed by the Streaming REST API.
// Keep the legacy endpoint as a successful no-op for existing automation.
func (node *Proxy) TransferChannel(w http.ResponseWriter, req *http.Request) {
	response.Message(w, http.StatusOK, "deprecated: no migration performed; use /management/streaming/transfer on Coordinator")
}

// Deprecated: retained as a successful no-op for legacy management clients.
func (node *Proxy) CheckQueryNodeDistribution(w http.ResponseWriter, req *http.Request) {
	response.Message(w, http.StatusOK, "deprecated: no distribution check performed; use migration APIs to wait for completion")
}

func (node *Proxy) BackupEZ(w http.ResponseWriter, req *http.Request) {
	dbName := req.URL.Query().Get("db_name")
	if dbName == "" {
		response.Message(w, http.StatusBadRequest, "db_name parameter is required")
		return
	}

	resp, err := node.mixCoord.BackupEzk(req.Context(), &internalpb.BackupEzkRequest{
		Base:   commonpbutil.NewMsgBase(),
		DbName: dbName,
	})
	if err != nil {
		response.Message(w, http.StatusInternalServerError, "failed to backup EZK, "+err.Error())
		return
	}

	if !merr.Ok(resp.GetStatus()) {
		response.Message(w, http.StatusInternalServerError, "failed to backup EZK, "+resp.GetStatus().GetReason())
		return
	}

	response.JSON(w, http.StatusOK, map[string]string{"msg": "OK", "ezk": resp.Ezk})
}

// FeatureUsage serves GET /management/feature_usage: the merged feature usage
// report collected by MixCoord. It requires HTTP Basic Auth as the root user
// even when common.security.adminAuthEnabled is off, verified by CheckRootAuth
// so it shares the root credential cache of the other management routes.
func (node *Proxy) FeatureUsage(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		response.Message(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	// With adminAuthEnabled the route wrapper has already verified root; do
	// not run a second bcrypt comparison.
	if _, ok := management.AuthenticatedAdminFromContext(req.Context()); !ok {
		if err := management.CheckRootAuth(req.Context(), req, management.RouteFeatureUsage); err != nil {
			status := management.HTTPStatusFromPrivilegeError(err)
			if status == http.StatusUnauthorized {
				management.WriteBasicAuthChallenge(w)
			}
			response.Message(w, status, err.Error())
			return
		}
	}

	resp, err := node.mixCoord.GetFeatureUsage(req.Context(), &internalpb.GetFeatureUsageRequest{
		Base: commonpbutil.NewMsgBase(),
	})
	if err == nil {
		err = merr.Error(resp.GetStatus())
	}
	if err != nil {
		response.Message(w, http.StatusInternalServerError, "failed to get feature usage, "+err.Error())
		return
	}

	// skip marshal status to output
	resp.Status = nil
	response.JSON(w, http.StatusOK, resp)
}
