package coordinator

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	management "github.com/milvus-io/milvus/internal/http"
	"github.com/milvus-io/milvus/internal/http/response"
	"github.com/milvus-io/milvus/internal/json"
	walbalancer "github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	pkgconfig "github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/crypto"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// this file contains proxy management restful API handler
var mgrRouteRegisterOnce sync.Once

func RegisterMgrRoute(s *mixCoordImpl) {
	mgrRouteRegisterOnce.Do(func() {
		// Define a slice of structs to hold route information.
		// This replaces the repetitive management.Register calls.
		routes := []struct {
			path    string
			handler http.HandlerFunc
		}{
			// batch
			{management.BatchBalanceStatusPath, s.HandleBatchBalanceStatus},
			{management.BatchNodesPath, s.ListBatchQueryNodes},
			{management.BatchNodeStatusPath, s.HandleBatchNodeStatus},
			{management.BatchNodeDistributionPath, s.GetBatchNodeDistribution},
			{management.BatchTransferPath, s.TransferBatchSegment},
			// streaming
			{management.StreamingBalanceStatusPath, s.HandleStreamingBalanceStatus},
			{management.StreamingNodesPath, s.HandleStreamingNodes},
			{management.StreamingNodeStatusPath, s.HandleStreamingNodeStatus},
			{management.StreamingNodeDistributionPath, s.GetStreamingNodeDistribution},
			{management.StreamingTransferPath, s.TransferStreamingChannel},
			{management.DataGCPath, s.HandleDatacoordGC}, // This route is unique, so it's included here.
			// WAL
			{management.WALAlterPath, s.HandleAlterWAL},
			// config
			{management.ConfigAlterPath, s.HandleAlterConfig},
			{management.ConfigGetPath, s.HandleGetConfig},
			// ops
			{management.ReplicaLoadConfigCompliancePath, s.HandleReplicaLoadConfigCompliance},
		}

		// Loop through the slice and register each route.
		for _, route := range routes {
			management.Register(&management.Handler{
				Path:        route.path,
				HandlerFunc: route.handler,
				AdminAuth:   true,
			})
		}
	})
}

func (s *mixCoordImpl) HandleDatacoordGC(w http.ResponseWriter, req *http.Request) {
	switch req.Method {
	case http.MethodGet:
		s.GetDatacoordGCStatus(w, req)
	case http.MethodPut:
		s.ControlDatacoordGC(w, req)
	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

// GetDatacoordGCStatus handles GET requests to fetch the current GC status
// by calling the dedicated GetGcStatus method on MixCoord.
func (s *mixCoordImpl) GetDatacoordGCStatus(w http.ResponseWriter, req *http.Request) {
	// Call the dedicated GetGcStatus method, which expects an empty request body.
	logger := mlog.With(mlog.String("Scope", "Rolling"))
	resp, err := s.datacoordServer.GetGcStatus(req.Context())
	if err != nil {
		logger.Info(req.Context(), "failed to GetGcStatus", mlog.Err(err))
		response.Message(w, http.StatusInternalServerError, "failed to get garbage collection status: "+err.Error())
		return
	}

	// Create a client-friendly JSON response.
	jsonResponse := struct {
		Msg           string `json:"msg"`
		Status        string `json:"status"`
		TimeRemaining int32  `json:"time_remaining_seconds,omitempty"`
	}{
		Msg:    "OK", // Add this line to set the message
		Status: "active",
	}

	if resp.GetIsPaused() {
		jsonResponse.Status = "suspended"
		jsonResponse.TimeRemaining = resp.GetTimeRemainingSeconds()
	}
	logger.Info(req.Context(), "GetGcStatus success", mlog.Any("resp", jsonResponse))
	response.JSON(w, http.StatusOK, jsonResponse)
}

func (s *mixCoordImpl) ControlDatacoordGC(w http.ResponseWriter, req *http.Request) {
	// Defines the request body struct, including status and an optional pause_seconds.
	var requestBody struct {
		Status       string `json:"status"`
		PauseSeconds int64  `json:"pause_seconds"`
	}

	logger := mlog.With(mlog.String("Scope", "Rolling"))

	// Parses the JSON from the request body.
	if err := json.NewDecoder(req.Body).Decode(&requestBody); err != nil {
		logger.Info(req.Context(), "ControlDataCoordGC failed to decode body", mlog.Err(err))
		response.Message(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	var gcCommand datapb.GcCommand
	var params []*commonpb.KeyValuePair

	// Determines the operation based on the status parameter.
	switch requestBody.Status {
	case "suspended":
		gcCommand = datapb.GcCommand_Pause
		// If pause_seconds is provided, add it to the parameters.
		if requestBody.PauseSeconds > 0 {
			params = append(params, &commonpb.KeyValuePair{
				Key:   "duration",
				Value: fmt.Sprintf("%d", requestBody.PauseSeconds),
			})
		}
	case "resumed", "active":
		gcCommand = datapb.GcCommand_Resume
	default:
		logger.Info(req.Context(), "ControlDataCoordGC invalid status value", mlog.Any("status", requestBody.Status))
		response.Message(w, http.StatusBadRequest, "Invalid status value. Use 'suspended', 'resumed' or 'active'.")
		return
	}

	resp, err := s.GcControl(req.Context(), &datapb.GcControlRequest{
		Base:    commonpbutil.NewMsgBase(),
		Command: gcCommand,
		Params:  params,
	})
	err = merr.CheckRPCCall(resp, err)
	if err != nil {
		logger.Info(req.Context(), "ControlDataCoordGC GcControl failed", mlog.Err(err))
		response.Message(w, http.StatusInternalServerError, "failed to control garbage collection: "+err.Error())
		return
	}

	logger.Info(req.Context(), "ControlDataCoordGC GcControl success", mlog.String("gcCommand", gcCommand.String()))

	response.Message(w, http.StatusOK, "OK")
}

// HandleStreamingNodes lists registered StreamingNodes and their freeze state.
func (s *mixCoordImpl) HandleStreamingNodes(w http.ResponseWriter, req *http.Request) {
	nodes, err := streaming.WAL().Balancer().ListStreamingNode(req.Context())
	if err != nil {
		writeStreamingManagementError(w, err)
		return
	}
	frozen, err := streaming.WAL().Balancer().GetFrozenNodeIDs(req.Context())
	if err != nil {
		writeStreamingManagementError(w, err)
		return
	}
	frozenSet := make(map[int64]struct{}, len(frozen))
	for _, id := range frozen {
		frozenSet[id] = struct{}{}
	}
	type nodeResponse struct {
		ID      int64  `json:"ID"`
		Address string `json:"address"`
		State   string `json:"state"`
	}
	infos := make([]nodeResponse, 0, len(nodes))
	for _, node := range nodes {
		state := "active"
		if _, ok := frozenSet[node.ServerID]; ok {
			state = "suspended"
		}
		infos = append(infos, nodeResponse{ID: node.ServerID, Address: node.Address, State: state})
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].ID < infos[j].ID })
	response.JSON(w, http.StatusOK, struct {
		Msg       string         `json:"msg"`
		NodeInfos []nodeResponse `json:"nodeInfos"`
	}{Msg: "OK", NodeInfos: infos})
}

// getQueryNodes handles the RPC call to list query nodes and checks for errors.
func (s *mixCoordImpl) getQueryNodes(ctx context.Context) (*querypb.ListQueryNodeResponse, error) {
	resp, err := s.ListQueryNode(ctx, &querypb.ListQueryNodeRequest{
		Base: commonpbutil.NewMsgBase(),
	})
	if err != nil {
		return nil, merr.Wrapf(err, "failed to list query nodes")
	}
	if !merr.Ok(resp.GetStatus()) {
		return nil, merr.Wrapf(merr.Error(resp.GetStatus()), "failed to list query nodes")
	}
	return resp, nil
}

func (s *mixCoordImpl) ListBatchQueryNodes(w http.ResponseWriter, req *http.Request) {
	logger := mlog.With(mlog.String("Scope", "Rolling"))
	resp, err := s.getQueryNodes(req.Context())
	if err != nil {
		logger.Info(req.Context(), "ListBatchQueryNodes failed to list query nodes", mlog.Err(err))
		response.Message(w, http.StatusInternalServerError, "failed to list query node, "+err.Error())
		return
	}

	// Omit the RPC status from the HTTP response.
	resp.Status = nil
	if err := response.JSON(w, http.StatusOK, resp); err != nil {
		logger.Warn(req.Context(), "ListBatchQueryNodes failed to write response", mlog.Err(err))
		return
	}
	logger.Info(req.Context(), "ListBatchQueryNodes success", mlog.Stringer("response", resp))
}

// GetStreamingNodeDistribution returns confirmed WAL assignments for an SN.
func (s *mixCoordImpl) GetStreamingNodeDistribution(w http.ResponseWriter, req *http.Request) {
	nodeID, err := strconv.ParseInt(req.URL.Query().Get("node_id"), 10, 64)
	if err != nil || nodeID <= 0 {
		response.Message(w, http.StatusBadRequest, "invalid node_id")
		return
	}
	assignment, err := streaming.WAL().Balancer().GetWALDistribution(req.Context(), nodeID)
	if err != nil {
		writeStreamingManagementError(w, err)
		return
	}
	names := make([]string, 0, len(assignment.Channels))
	for name := range assignment.Channels {
		names = append(names, name)
	}
	sort.Strings(names)
	response.JSON(w, http.StatusOK, struct {
		ChannelNames     []string `json:"channel_names"`
		SealedSegmentIDs []string `json:"sealed_segmentIDs"`
	}{ChannelNames: names, SealedSegmentIDs: []string{}})
}

// GetBatchNodeDistribution handles GET requests to retrieve node distribution.
// This handler should be registered to the new path.
func (s *mixCoordImpl) GetBatchNodeDistribution(w http.ResponseWriter, req *http.Request) {
	logger := mlog.With(mlog.String("Scope", "Rolling"))
	if err := req.ParseForm(); err != nil { //nolint:gosec // internal admin endpoint
		logger.Info(req.Context(), "GetBatchNodeDistribution failed to parse form", mlog.Err(err))
		response.Message(w, http.StatusBadRequest, "failed to parse form data, "+err.Error())
		return
	}

	nodeID, err := strconv.ParseInt(req.FormValue("node_id"), 10, 64) //nolint:gosec // internal admin endpoint
	if err != nil {
		logger.Info(req.Context(), "GetBatchNodeDistribution failed to parse form", mlog.Err(err))
		response.Message(w, http.StatusBadRequest, "failed to get query node distribution, invalid node_id: "+err.Error())
		return
	}

	resp, err2 := s.GetQueryNodeDistribution(req.Context(), &querypb.GetQueryNodeDistributionRequest{
		Base:   commonpbutil.NewMsgBase(),
		NodeID: nodeID,
	})

	err = merr.CheckRPCCall(resp, err2)
	if err != nil {
		logger.Info(req.Context(), "GetBatchNodeDistribution GetQueryNodeDistribution failed", mlog.Err(err))
		response.Message(w, http.StatusInternalServerError, "failed to get query node distribution, "+err.Error())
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
	if err := response.JSON(w, http.StatusOK, dist); err != nil {
		logger.Warn(req.Context(), "GetBatchNodeDistribution failed to write response", mlog.Err(err))
		return
	}
	logger.Info(req.Context(), "GetBatchNodeDistribution success", mlog.Any("response", dist))
}

// HandleBatchBalanceStatus is the main handler for the unified endpoint.
func (s *mixCoordImpl) HandleBatchBalanceStatus(w http.ResponseWriter, req *http.Request) {
	switch req.Method {
	case http.MethodGet:
		s.getBatchBalanceStatus(w, req)
	case http.MethodPut:
		s.controlBatchBalanceStatus(w, req)
	default:
		response.Message(w, http.StatusMethodNotAllowed, "Method not allowed")
	}
}

func (s *mixCoordImpl) getQueryCoordBalanceActive(ctx context.Context) (bool, error) {
	resp, err := s.CheckBalanceStatus(ctx, &querypb.CheckBalanceStatusRequest{
		Base: commonpbutil.NewMsgBase(),
	})
	if err != nil {
		return false, err
	}
	if !merr.Ok(resp.GetStatus()) {
		return false, merr.Error(resp.GetStatus())
	}
	return resp.IsActive, nil
}

// getBatchBalanceStatus handles GET requests to fetch the balance status.
func (s *mixCoordImpl) getBatchBalanceStatus(w http.ResponseWriter, req *http.Request) {
	logger := mlog.With(mlog.String("Scope", "Rolling"))
	isActive, err := s.getQueryCoordBalanceActive(req.Context())
	if err != nil {
		logger.Warn(req.Context(), "getBatchBalanceStatus getQueryCoordBalance failed", mlog.Err(err))
		response.Message(w, http.StatusInternalServerError, "failed to check balance status, "+err.Error())
		return
	}

	balanceStatus := "suspended"
	if isActive {
		balanceStatus = "active"
	}
	logger.Info(req.Context(), "getBatchBalanceStatus success", mlog.Any("response", balanceStatus))

	response.JSON(w, http.StatusOK, map[string]string{"msg": "OK", "status": balanceStatus})
}

func (s *mixCoordImpl) controlBatchBalanceStatus(w http.ResponseWriter, req *http.Request) {
	logger := mlog.With(mlog.String("Scope", "Rolling"))
	// Define the request body struct for the PUT request.
	var requestBody struct {
		Status string `json:"status"`
	}

	// Decode the JSON from the request body.
	if err := json.NewDecoder(req.Body).Decode(&requestBody); err != nil {
		logger.Warn(req.Context(), "ControlBatchBalanceStatus failed to decode request", mlog.Err(err))
		response.Message(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	var resp *commonpb.Status
	var err error
	var errMsg string

	// Call the appropriate MixCoord method based on the status.
	switch requestBody.Status {
	case "suspended":
		resp, err = s.SuspendBalance(req.Context(), &querypb.SuspendBalanceRequest{
			Base: commonpbutil.NewMsgBase(),
		})
		errMsg = "failed to suspend balance"
	case "resumed", "active":
		resp, err = s.ResumeBalance(req.Context(), &querypb.ResumeBalanceRequest{
			Base: commonpbutil.NewMsgBase(),
		})
		errMsg = "failed to resume balance"
	default:
		logger.Warn(req.Context(), "ControlBatchBalanceStatus invalid status", mlog.String("status", requestBody.Status))
		response.Message(w, http.StatusBadRequest, "Invalid status value. Use 'suspended', 'resumed' or 'active'.")
		return
	}
	err = merr.CheckRPCCall(resp, err)
	if err != nil {
		logger.Warn(req.Context(), "ControlBatchBalanceStatus failed", mlog.Err(err))
		response.Message(w, http.StatusInternalServerError, errMsg+", "+err.Error())
		return
	}
	logger.Info(req.Context(), "ControlBatchBalanceStatus success")
	response.Message(w, http.StatusOK, "OK")
}

// HandleStreamingBalanceStatus is the main handler for the unified endpoint.
func (s *mixCoordImpl) HandleStreamingBalanceStatus(w http.ResponseWriter, req *http.Request) {
	switch req.Method {
	case http.MethodGet:
		s.getStreamingBalanceStatus(w, req)
	case http.MethodPut:
		s.controlStreamingBalanceStatus(w, req)
	default:
		response.Message(w, http.StatusMethodNotAllowed, "Method not allowed")
	}
}

// getStreamingBalanceStatus reports only the WAL automatic-optimization setting.
func (s *mixCoordImpl) getStreamingBalanceStatus(w http.ResponseWriter, req *http.Request) {
	state := "active"
	if !paramtable.Get().StreamingCfg.WALBalancerPolicyAllowRebalance.GetAsBool() {
		state = "suspended"
	}
	response.JSON(w, http.StatusOK, map[string]string{"msg": "OK", "status": state})
}

func (s *mixCoordImpl) controlStreamingBalanceStatus(w http.ResponseWriter, req *http.Request) {
	var body struct {
		Status string `json:"status"`
	}
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
		response.Message(w, http.StatusBadRequest, "Invalid request body")
		return
	}
	var enabled bool
	switch body.Status {
	case "suspended":
		enabled = false
	case "resumed", "active":
		enabled = true
	default:
		response.Message(w, http.StatusBadRequest, "Invalid status value. Use 'suspended', 'resumed' or 'active'.")
		return
	}
	if err := walbalancer.SetRebalanceEnabled(enabled); err != nil {
		writeStreamingManagementError(w, err)
		return
	}
	response.Message(w, http.StatusOK, "OK")
}

// HandleStreamingNodeStatus is the main handler that dispatches requests
// based on the HTTP method.
func (s *mixCoordImpl) HandleStreamingNodeStatus(w http.ResponseWriter, req *http.Request) {
	switch req.Method {
	case http.MethodGet:
		s.handleGetStreamingNodeStatus(w, req)
	case http.MethodPut:
		s.handlePutStreamingNodeStatus(w, req)
	default:
		response.Message(w, http.StatusMethodNotAllowed, "Method not allowed")
	}
}

// handleGetNodeStatus handles GET requests to retrieve a node's status.
func (s *mixCoordImpl) handleGetStreamingNodeStatus(w http.ResponseWriter, req *http.Request) {
	logger := mlog.With(mlog.String("Scope", "Rolling"))
	// Parse the request form to access URL query parameters.
	if err := req.ParseForm(); err != nil { //nolint:gosec // internal admin endpoint
		logger.Info(req.Context(), "handleGetStreamingNodeStatus parse form failed", mlog.Err(err))
		response.Message(w, http.StatusBadRequest, "failed to parse form, "+err.Error())
		return
	}

	// Access the query parameter from the populated req.Form field.
	nodeIDStr := req.Form.Get("node_id")
	if nodeIDStr == "" {
		logger.Info(req.Context(), "handleGetStreamingNodeStatus missing node_id")
		response.Message(w, http.StatusBadRequest, "node_id query parameter is required")
		return
	}

	nodeID, err := strconv.ParseInt(nodeIDStr, 10, 64)
	if err != nil || nodeID <= 0 {
		logger.Info(req.Context(), "handleGetStreamingNodeStatus invalid node_id", mlog.Err(err))
		response.Message(w, http.StatusBadRequest, "Invalid node_id parameter")
		return
	}

	if err := checkStreamingNode(req.Context(), nodeID); err != nil {
		writeStreamingManagementError(w, err)
		return
	}
	// 1. Call GetFrozenNodeIDs to get the list of suspended nodes.
	frozenNodeIDs, err := streaming.WAL().Balancer().GetFrozenNodeIDs(req.Context())
	if err != nil {
		logger.Info(req.Context(), "handleGetStreamingNodeStatus getFrozenNodeIDs failed", mlog.Err(err))
		response.Message(w, http.StatusInternalServerError, "failed to get frozen nodes, "+err.Error())
		return
	}
	logger.Info(req.Context(), "handleGetStreamingNodeStatus getFrozenNodeIDs", mlog.Any("frozen nodes", frozenNodeIDs))

	// 2. Use lo.Contains to check if the nodeID is in the list.
	isSuspended := lo.Contains(frozenNodeIDs, nodeID)

	status := "active"
	if isSuspended {
		status = "suspended"
	}

	responseBody := struct {
		NodeID int64  `json:"node_id"`
		Status string `json:"status"`
	}{
		NodeID: nodeID,
		Status: status,
	}
	logger.Info(req.Context(), "handleGetStreamingNodeStatus success", mlog.Any("responseBody", responseBody))
	response.JSON(w, http.StatusOK, responseBody)
}

// handlePutNodeStatus handles PUT requests to update a node's status.
func (s *mixCoordImpl) handlePutStreamingNodeStatus(w http.ResponseWriter, req *http.Request) {
	var requestBody struct {
		Status string `json:"status"`
		NodeID int64  `json:"node_id"`
	}
	logger := mlog.With(mlog.String("Scope", "Rolling"))
	if err := json.NewDecoder(req.Body).Decode(&requestBody); err != nil {
		logger.Info(req.Context(), "handlePutStreamingNodeStatus json decoder failed", mlog.Err(err))
		response.Message(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if requestBody.NodeID <= 0 {
		logger.Info(req.Context(), "handlePutStreamingNodeStatus missing node_id")
		response.Message(w, http.StatusBadRequest, "node_id is required")
		return
	}

	nodeIDs := []int64{requestBody.NodeID}
	var err error
	var errMsg string

	switch requestBody.Status {
	case "suspended":
		err = streaming.WAL().Balancer().FreezeNodeIDs(req.Context(), nodeIDs)
		errMsg = "failed to suspend streaming node"
	case "active":
		err = streaming.WAL().Balancer().DefreezeNodeIDs(req.Context(), nodeIDs)
		errMsg = "failed to activate streaming node"
	default:
		logger.Info(req.Context(), "handlePutStreamingNodeStatus invalid status value", mlog.Any("status", requestBody.Status))
		response.Message(w, http.StatusBadRequest, "Invalid status value. Use 'suspended' or 'active'.")
		return
	}

	if err != nil {
		logger.Info(req.Context(), "handlePutStreamingNodeStatus failed", mlog.Err(err))
		writeStreamingManagementError(w, merr.Wrap(err, errMsg))
		return
	}
	logger.Info(req.Context(), "handlePutStreamingNodeStatus success", mlog.Any("status", requestBody.Status))
	response.Message(w, http.StatusOK, "OK")
}

// Scheduling status is meaningful only for a registered StreamingNode.

// HandleBatchNodeStatus is the main handler that dispatches requests
// based on the HTTP method.
func (s *mixCoordImpl) HandleBatchNodeStatus(w http.ResponseWriter, req *http.Request) {
	switch req.Method {
	case http.MethodGet:
		s.handleGetBatchNodeStatus(w, req)
	case http.MethodPut:
		s.handlePutBatchNodeStatus(w, req)
	default:
		response.Message(w, http.StatusMethodNotAllowed, "Method not allowed")
	}
}

// handleGetBatchNodeStatus handles GET requests to retrieve a node's status.
func (s *mixCoordImpl) handleGetBatchNodeStatus(w http.ResponseWriter, req *http.Request) {
	logger := mlog.With(mlog.String("Scope", "Rolling"))
	// Parse the request form to access URL query parameters.
	if err := req.ParseForm(); err != nil { //nolint:gosec // internal admin endpoint
		logger.Warn(req.Context(), "handleGetBatchNodeStatus", mlog.Err(err))
		response.Message(w, http.StatusBadRequest, "failed to parse form, "+err.Error())
		return
	}

	// Access the query parameter from the populated req.Form field.
	nodeIDStr := req.Form.Get("node_id")
	if nodeIDStr == "" {
		logger.Warn(req.Context(), "handleGetBatchNodeStatus missing node_id")
		response.Message(w, http.StatusBadRequest, "node_id query parameter is required")
		return
	}

	nodeID, err := strconv.ParseInt(nodeIDStr, 10, 64)
	if err != nil {
		logger.Info(req.Context(), "handleGetBatchNodeStatus invalid node_id", mlog.Err(err))
		response.Message(w, http.StatusBadRequest, "Invalid node_id parameter")
		return
	}

	// Call the gRPC method to check the node's status
	isSuspended, err := s.queryCoordServer.IsNodeSuspended(req.Context(), nodeID)
	if err != nil {
		logger.Info(req.Context(), "handleGetBatchNodeStatus queryCoord IsNodeSuspended", mlog.Err(err))
		response.Message(w, http.StatusInternalServerError, "failed to get node status, "+err.Error())
		return
	}

	status := "active"
	if isSuspended {
		status = "suspended"
	}

	responseBody := struct {
		NodeID int64  `json:"node_id"`
		Status string `json:"status"`
	}{
		NodeID: nodeID,
		Status: status,
	}
	logger.Info(req.Context(), "handleGetBatchNodeStatus success", mlog.Any("responseBody", responseBody))
	response.JSON(w, http.StatusOK, responseBody)
}

func (s *mixCoordImpl) handleQueryNodeStatusUpdate(ctx context.Context, nodeID int64, status string) error {
	var resp *commonpb.Status
	var err error
	var errMsg string

	switch status {
	case "suspended":
		resp, err = s.SuspendNode(ctx, &querypb.SuspendNodeRequest{
			Base:   commonpbutil.NewMsgBase(),
			NodeID: nodeID,
		})
		errMsg = "failed to suspend node"
	case "resumed", "active":
		resp, err = s.ResumeNode(ctx, &querypb.ResumeNodeRequest{
			Base:   commonpbutil.NewMsgBase(),
			NodeID: nodeID,
		})
		errMsg = "failed to resume node"
	default:
		errMsg = "invalid status value. Use 'suspended', 'resumed' or 'active'"
		err = merr.WrapErrParameterInvalidMsg("%s", errMsg)
	}
	err = merr.CheckRPCCall(resp, err)
	if err != nil {
		err = merr.Wrap(err, errMsg)
	}
	return err
}

// handlePutBatchNodeStatus handles PUT requests to change the node status.
func (s *mixCoordImpl) handlePutBatchNodeStatus(w http.ResponseWriter, req *http.Request) {
	logger := mlog.With(mlog.String("Scope", "Rolling"))
	var requestBody struct {
		NodeID int64  `json:"node_id"`
		Status string `json:"status"`
	}

	if err := json.NewDecoder(req.Body).Decode(&requestBody); err != nil {
		logger.Info(req.Context(), "handlePutBatchNodeStatus json decoder failed", mlog.Err(err))
		response.Message(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if requestBody.NodeID == 0 {
		logger.Info(req.Context(), "handlePutBatchNodeStatus missing node_id")
		response.Message(w, http.StatusBadRequest, "node_id is required")
		return
	}

	// Call the new helper function
	if err := s.handleQueryNodeStatusUpdate(req.Context(), requestBody.NodeID, requestBody.Status); err != nil {
		logger.Info(req.Context(), "handlePutBatchNodeStatus queryCoord handleQueryNodeStatus", mlog.Err(err))
		// Handle errors returned by the helper function
		if strings.Contains(err.Error(), "invalid status value") {
			logger.Info(req.Context(), "handlePutBatchNodeStatus invalid status", mlog.Err(err))
			response.Message(w, http.StatusBadRequest, "Invalid status value. Use 'suspended', 'resumed' or 'active'.")
			return
		}
		logger.Info(req.Context(), "handlePutBatchNodeStatus queryCoord handleQueryNodeStatus", mlog.Err(err))
		response.Message(w, http.StatusInternalServerError, err.Error())
		return
	}
	logger.Info(req.Context(), "handlePutBatchNodeStatus success", mlog.Any("status", requestBody.Status))
	// Success response
	response.Message(w, http.StatusOK, "OK")
}

func (s *mixCoordImpl) TransferBatchSegment(w http.ResponseWriter, req *http.Request) {
	// Defines the request body struct with all parameters.
	var requestBody struct {
		SourceNodeID int64 `json:"source_node_id"`
		TargetNodeID int64 `json:"target_node_id,omitempty"`
		SegmentID    int64 `json:"segment_id,omitempty"`
	}
	logger := mlog.With(mlog.String("Scope", "Rolling"))
	// Decodes the JSON from the request body.
	if err := json.NewDecoder(req.Body).Decode(&requestBody); err != nil {
		logger.Info(req.Context(), "TransferBatchSegment json decoder failed", mlog.Err(err))
		response.Message(w, http.StatusBadRequest, "Invalid request body, "+err.Error())
		return
	}

	// Check if the mandatory field is provided.
	if requestBody.SourceNodeID == 0 {
		logger.Info(req.Context(), "TransferBatchSegment missing source_node_id")
		response.Message(w, http.StatusBadRequest, "source_node_id is required")
		return
	}

	request := &querypb.TransferSegmentRequest{
		Base: commonpbutil.NewMsgBase(),
	}
	request.SourceNodeID = requestBody.SourceNodeID

	// Handle optional fields based on whether they were present in the JSON.
	if requestBody.TargetNodeID != 0 {
		request.TargetNodeID = requestBody.TargetNodeID
		request.ToAllNodes = false
	} else {
		request.ToAllNodes = true
	}

	if requestBody.SegmentID != 0 {
		request.SegmentID = requestBody.SegmentID
		request.TransferAll = false
	} else {
		request.TransferAll = true
	}

	// Legacy copy_mode fields are ignored; all segment transfers are moves.

	resp, err := s.TransferSegment(req.Context(), request)
	err = merr.CheckRPCCall(resp, err)
	if err != nil {
		logger.Info(req.Context(), "TransferBatchSegment failed", mlog.Err(err))
		response.Message(w, http.StatusInternalServerError, "failed to transfer segment, "+err.Error())
		return
	}
	logger.Info(req.Context(), "TransferBatchSegment success")
	response.Message(w, http.StatusOK, "OK")
}

// TransferStreamingChannel transfers WAL ownership; node freeze state is managed separately.
func (s *mixCoordImpl) TransferStreamingChannel(w http.ResponseWriter, req *http.Request) {
	logger := mlog.With(mlog.String("Scope", "Rolling"))
	if req.Method != http.MethodPost {
		logger.Info(req.Context(), "TransferStreamingChannel invalid method")
		response.Message(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	var requestBody struct {
		SourceNodeID int64  `json:"source_node_id"`
		TargetNodeID *int64 `json:"target_node_id,omitempty"`
		ChannelName  string `json:"channel_name,omitempty"`
		CopyMode     bool   `json:"copy_mode,omitempty"`
	}

	if err := json.NewDecoder(req.Body).Decode(&requestBody); err != nil {
		logger.Info(req.Context(), "TransferStreamingChannel json decoder failed", mlog.Err(err))
		response.Message(w, http.StatusBadRequest, "Invalid request body, "+err.Error())
		return
	}

	if requestBody.SourceNodeID == 0 {
		logger.Info(req.Context(), "TransferStreamingChannel missing source_node_id")
		response.Message(w, http.StatusBadRequest, "source_node_id is required")
		return
	}

	// --- 1. Call the TransferChannel method ---
	transferReq := &querypb.TransferChannelRequest{
		Base:         commonpbutil.NewMsgBase(),
		SourceNodeID: requestBody.SourceNodeID,
		ChannelName:  requestBody.ChannelName,
		CopyMode:     requestBody.CopyMode,
	}

	if requestBody.TargetNodeID != nil {
		transferReq.TargetNodeID = *requestBody.TargetNodeID
		transferReq.ToAllNodes = false
	} else {
		transferReq.ToAllNodes = true
	}

	if len(requestBody.ChannelName) == 0 {
		transferReq.TransferAll = true
	} else {
		transferReq.TransferAll = false
	}

	resp, err := s.TransferChannel(req.Context(), transferReq)
	err = merr.CheckRPCCall(resp, err)
	if err != nil {
		logger.Info(req.Context(), "TransferStreamingChannel failed", mlog.Err(err))
		response.Message(w, http.StatusInternalServerError, "failed to transfer channel, "+err.Error())
		return
	}
	logger.Info(req.Context(), "TransferStreamingChannel success")
	response.Message(w, http.StatusOK, "OK")
}

// HandleAlterWAL handles POST requests to alter the Write-Ahead Log (WAL) implementation.
// This endpoint broadcasts an AlterWALMessage to all active pChannels to switch WAL across the cluster.
func (s *mixCoordImpl) HandleAlterWAL(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		response.Message(w, http.StatusMethodNotAllowed, "Method not allowed, use POST")
		return
	}

	logger := mlog.With(mlog.String("Scope", "WAL"))

	var requestBody struct {
		TargetWALName string            `json:"target_wal_name"`  // e.g., "woodpecker", "kafka", "pulsar", "rocksmq"
		Config        map[string]string `json:"config,omitempty"` // Optional config for target WAL
	}

	if err := json.NewDecoder(req.Body).Decode(&requestBody); err != nil {
		// Decoder errors may quote request keys and credential values.
		logger.Info(req.Context(), "HandleAlterWAL failed to decode request body")
		response.Message(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if requestBody.TargetWALName == "" {
		logger.Info(req.Context(), "HandleAlterWAL missing target_wal_name")
		response.Message(w, http.StatusBadRequest, "target_wal_name is required")
		return
	}

	targetWAL := message.NewWALName(strings.ToLower(requestBody.TargetWALName))
	if targetWAL == message.WALNameUnknown {
		logger.Info(req.Context(), "HandleAlterWAL unknown target_wal_name")
		response.Message(w, http.StatusBadRequest, "unknown target_wal_name")
		return
	}

	if targetWAL == message.WALNameRocksmq && !paramtable.IsStandalone() {
		logger.Info(req.Context(), "HandleAlterWAL rocksmq is only valid in standalone mode",
			mlog.String("role", paramtable.GetRole()))
		response.Message(w, http.StatusBadRequest, "rocksmq WAL is only valid in standalone mode")
		return
	}

	// Check if targetWALName is the same as current mq.type
	// GetValue() will automatically resolve from all config sources including etcd
	currentMQType := paramtable.Get().MQCfg.Type.GetValue()
	if currentMQType != "" && currentMQType != "default" {
		// Convert persisted mq.type string to WALName
		currentWALFromConfig := message.NewWALName(strings.ToLower(currentMQType))
		if currentWALFromConfig != message.WALNameUnknown && currentWALFromConfig == targetWAL {
			logger.Info(req.Context(), "HandleAlterWAL target WAL is same as current mq.type",
				mlog.String("currentMQType", currentMQType),
				mlog.String("targetWAL", requestBody.TargetWALName))
			response.Message(w, http.StatusOK, fmt.Sprintf("target WAL type '%s' is already configured, no change needed", currentMQType))
			return
		}
	}

	// Both keys and values are request payload. A caller can put secret material
	// in either, so logs retain only the number of supplied options.
	logger.Info(req.Context(), "HandleAlterWAL start",
		mlog.String("targetWAL", requestBody.TargetWALName),
		mlog.Int("configCount", len(requestBody.Config)))

	if err := s.broadcastAlterWALMessage(req.Context(), commonpb.WALName(targetWAL), requestBody.Config); err != nil {
		logger.Info(req.Context(), "HandleAlterWAL failed to broadcast AlterWALMessage",
			mlog.String("targetWAL", requestBody.TargetWALName),
			mlog.Err(err))
		response.Message(w, http.StatusInternalServerError, "failed to broadcast AlterWALMessage, "+err.Error())
		return
	}

	logger.Info(req.Context(), "HandleAlterWAL success", mlog.String("targetWAL", requestBody.TargetWALName))
	response.Message(w, http.StatusOK, "OK")
}

// broadcastAlterWALMessage broadcasts an AlterWALMessage to all active pChannels.
func (s *mixCoordImpl) broadcastAlterWALMessage(ctx context.Context, targetWALName commonpb.WALName, config map[string]string) error {
	logger := mlog.With(mlog.String("Scope", "WAL"), mlog.Stringer("targetWAL", targetWALName))

	// Start broadcast with an exclusive cluster resource key to ensure only one WAL switch operation at a time
	broadcaster, err := broadcast.StartBroadcastWithResourceKeys(ctx, message.NewExclusiveClusterResourceKey())
	if err != nil {
		if errors.Is(err, broadcast.ErrNotPrimary) {
			logger.Info(ctx, "broadcastAlterWALMessage failed, current cluster is not primary", mlog.Err(err))
			return errors.Wrap(err, "current cluster is not primary, cannot perform WAL switch")
		}
		logger.Info(ctx, "broadcastAlterWALMessage failed to start broadcast", mlog.Err(err))
		return errors.Wrap(err, "failed to start broadcast")
	}
	defer broadcaster.Close()

	// Create AlterWAL broadcast message
	broadcastMsg, err := newAlterWALBroadcastMessage(targetWALName, config, channel.GetClusterChannels())
	if err != nil {
		logger.Info(ctx, "broadcastAlterWALMessage failed to build broadcast message", mlog.Err(err))
		return errors.Wrap(err, "failed to build broadcast message")
	}

	// Broadcast the message to all pChannels
	result, err := broadcaster.Broadcast(ctx, broadcastMsg)
	if err != nil {
		logger.Info(ctx, "broadcastAlterWALMessage failed to broadcast message", mlog.Err(err))
		return errors.Wrap(err, "failed to broadcast message")
	}

	logger.Info(ctx, "broadcastAlterWALMessage success",
		mlog.Int("pChannelCount", len(result.AppendResults)),
		mlog.FieldBroadcastID(result.BroadcastID))

	return nil
}

// newAlterWALBroadcastMessage builds the AlterWAL broadcast message.
//
// The message is unreplicable: the WAL backend is a per-cluster deployment choice,
// so a local migration must not make a secondary cluster migrate as well, and the
// secondary may not even run the target MQ.
//
// The broadcast acks in sync with consumption: the ack callback writes the
// cluster-wide mq.type into etcd, so it must not run while the streaming nodes
// have not observed the AlterWAL marker yet. Without this option the broadcast is
// fast-acked as soon as every pchannel append succeeds.
func newAlterWALBroadcastMessage(
	targetWALName commonpb.WALName,
	config map[string]string,
	clusterChannels message.ClusterChannels,
) (message.BroadcastMutableMessage, error) {
	return message.NewAlterWALMessageBuilderV2().
		WithHeader(&message.AlterWALMessageHeader{
			TargetWalName: targetWALName,
			Config:        config,
		}).
		WithBody(&message.AlterWALMessageBody{}).
		WithUnreplicable().
		WithClusterLevelBroadcast(clusterChannels, message.OptBuildBroadcastAckSyncUp()).
		BuildBroadcast()
}

// HandleAlterConfig handles POST requests to alter configuration items.
// Immutable configurations cannot be modified through this endpoint.
// For mqtype modifications, use the alterWAL endpoint instead.
//
// Each config entry has a key and an optional value pointer:
//   - value present (including empty string): set the config
//   - value absent (null/omitted): reset the config (delete from etcd, revert to default)
//
// Supported request formats:
//
//	Batch format: {"configs": [{"key": "k1", "value": "v1"}, {"key": "k2"}]}
//	Legacy single format: {"key": "config.key", "value": "value"}
func (s *mixCoordImpl) HandleAlterConfig(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		response.Message(writer, http.StatusMethodNotAllowed, "Method not allowed, use POST")
		return
	}

	logger := mlog.With(mlog.String("Scope", "Config"))
	paramMgr := paramtable.GetBaseTable().Manager()

	type ConfigPair struct {
		Key   string  `json:"key"`
		Value *string `json:"value"` // nil means reset (delete from etcd)
	}

	var requestBody struct {
		// Batch format
		Configs []ConfigPair `json:"configs"`
		// Legacy single-key format (backward compatibility)
		Key   string  `json:"key"`
		Value *string `json:"value"`
	}

	if err := json.NewDecoder(request.Body).Decode(&requestBody); err != nil {
		// Decoder errors may quote request keys and credential values.
		logger.Info(request.Context(), "HandleAlterConfig failed to decode request body")
		response.Message(writer, http.StatusBadRequest, "Invalid request body")
		return
	}

	// Backward compatibility: if "configs" is empty but "key" is set, convert legacy format.
	if len(requestBody.Configs) == 0 && requestBody.Key != "" {
		requestBody.Configs = []ConfigPair{{Key: requestBody.Key, Value: requestBody.Value}}
	}

	if len(requestBody.Configs) == 0 {
		logger.Info(request.Context(), "HandleAlterConfig no configs provided")
		response.Message(writer, http.StatusBadRequest, "configs array is required and cannot be empty")
		return
	}

	// Classify into updates and deletes, and validate.
	seen := make(map[string]struct{}, len(requestBody.Configs))
	configsToUpdate := make(map[string]string)
	keysToDelete := make([]string, 0)
	passwordHashAlgorithmKey := paramtable.Get().CommonCfg.PasswordHashAlgorithm.Key
	normalizedPasswordHashAlgorithmKey := pkgconfig.FormatKey(passwordHashAlgorithmKey)

	for _, config := range requestBody.Configs {
		if config.Key == "" {
			logger.Info(request.Context(), "HandleAlterConfig config missing key")
			response.Message(writer, http.StatusBadRequest, "all configs must have a non-empty key")
			return
		}

		// Preserve the existing write contract independently of read visibility:
		// validate and deduplicate the caller's spelling, then let etcd storage
		// apply its usual key formatting. Sensitivity only controls projections
		// and logging; it does not add a write restriction.
		if _, exists := seen[config.Key]; exists {
			logger.Info(request.Context(), "HandleAlterConfig duplicate key found")
			response.Message(writer, http.StatusBadRequest, fmt.Sprintf("duplicate key found: %s", config.Key))
			return
		}
		seen[config.Key] = struct{}{}

		// The identity the key is stored under, shared with pkg/config rather
		// than recomputed here: separators are stripped, not translated, so a
		// hand-rolled normalization would let common_security_adminAuthEnabled
		// -- or the separator-free spelling -- land on the same etcd key while
		// missing every guard below.
		normalizedKey := pkgconfig.FormatKey(config.Key)
		if strings.Contains(normalizedKey, "mqtype") {
			logger.Info(request.Context(), "HandleAlterConfig attempted to modify mqtype")
			response.Message(writer, http.StatusBadRequest, fmt.Sprintf("mqtype configuration cannot be modified through this endpoint. Please use the alterWAL endpoint instead. Invalid key: %s", config.Key))
			return
		}

		if normalizedKey == pkgconfig.FormatKey(paramtable.Get().CommonCfg.CredentialBrokerAllowedEndpoints.Key) {
			response.Message(writer, http.StatusBadRequest, "credentialBrokerAllowedEndpoints cannot be modified through this endpoint; set it in the configuration file and restart")
			return
		}
		if normalizedKey == pkgconfig.FormatKey(paramtable.Get().CommonCfg.AllowExternalTableServerIdentity.Key) {
			response.Message(writer, http.StatusBadRequest, "allowExternalTableServerIdentity cannot be modified through this endpoint; set it in the configuration file and restart")
			return
		}

		// The management-plane auth gate is not settable here. This endpoint is
		// itself behind that gate, so allowing it would mean: while the gate is
		// off, anyone who can reach port 9091 -- the exposure the gate exists to
		// close -- writes false into etcd, and because the etcd source outranks
		// file and env, the operator's later adminAuthEnabled: true in yaml
		// never takes effect and nothing says so.
		if normalizedKey == pkgconfig.FormatKey(paramtable.Get().CommonCfg.AdminAuthEnabled.Key) {
			logger.Info(request.Context(), "HandleAlterConfig attempted to modify the management auth gate")
			response.Message(writer, http.StatusBadRequest, fmt.Sprintf("%s cannot be modified through this endpoint; set it in the configuration file. Invalid key: %s", paramtable.Get().CommonCfg.AdminAuthEnabled.Key, config.Key))
			return
		}

		// Check if the configuration is immutable - immutable keys cannot be modified
		if paramMgr.IsImmutable(config.Key) {
			logger.Info(request.Context(), "HandleAlterConfig attempted to modify immutable config")
			response.Message(writer, http.StatusBadRequest, fmt.Sprintf("immutable configuration cannot be modified through this endpoint. Invalid key: %s", config.Key))
			return
		}

		if config.Value == nil {
			keysToDelete = append(keysToDelete, config.Key)
			continue
		}
		value := *config.Value
		if normalizedKey == normalizedPasswordHashAlgorithmKey && value != crypto.PasswordHashBcrypt && value != crypto.PasswordHashPBKDF2SHA512 {
			err := merr.WrapErrParameterInvalidMsg("%s must be %q or %q", passwordHashAlgorithmKey,
				crypto.PasswordHashBcrypt, crypto.PasswordHashPBKDF2SHA512)
			response.Message(writer, http.StatusBadRequest, err.Error())
			return
		}
		configsToUpdate[config.Key] = value
	}

	// Get EtcdSource to save the configuration
	etcdSource, ok := paramMgr.GetEtcdSource()
	if !ok {
		logger.Info(request.Context(), "HandleAlterConfig failed, etcd source not enabled")
		response.Message(writer, http.StatusInternalServerError, "etcd source is not enabled")
		return
	}

	// Alter configuration(s) in etcd atomically (updates + deletes in one transaction).
	// AlterConfigsInEtcd also proactively refreshes the local EtcdSource so that the write
	// is immediately visible in this process before we return.
	if err := paramMgr.AlterConfigsInEtcd(etcdSource, configsToUpdate, keysToDelete); err != nil {
		logger.Error(request.Context(), "HandleAlterConfig failed to atomically alter configs in etcd",
			mlog.Int("updateCount", len(configsToUpdate)),
			mlog.Int("deleteCount", len(keysToDelete)),
			mlog.Err(err))
		response.Message(writer, http.StatusInternalServerError, fmt.Sprintf("failed to atomically alter configurations in etcd: %s", err.Error()))
		return
	}

	logger.Info(request.Context(), "HandleAlterConfig success",
		mlog.Int("updateCount", len(configsToUpdate)),
		mlog.Int("deleteCount", len(keysToDelete)))

	response.Message(writer, http.StatusOK, "OK")
}

// HandleGetConfig handles GET requests to retrieve paramtable configuration.
//
// Query parameters:
//   - keys: comma-separated config keys to retrieve (required)
//
// Response: ordered list matching the input keys order.
//
//	{"configs": [{"key": "k1", "value": "v1", "source": "EtcdSource"}, {"key": "k2", "error": "key not found"}]}
func (s *mixCoordImpl) HandleGetConfig(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		response.Message(writer, http.StatusMethodNotAllowed, "Method not allowed, use GET")
		return
	}

	keysParam := request.URL.Query().Get("keys")
	if keysParam == "" {
		response.Message(writer, http.StatusBadRequest, "query parameter 'keys' is required")
		return
	}

	paramMgr := paramtable.GetBaseTable().Manager()

	type configResult struct {
		Key    string `json:"key"`
		Value  string `json:"value,omitempty"`
		Source string `json:"source,omitempty"`
		Error  string `json:"error,omitempty"`
	}

	keys := strings.Split(keysParam, ",")
	results := make([]configResult, 0, len(keys))
	for _, key := range keys {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		source, value, err := paramMgr.GetRegisteredConfig(key)
		switch {
		case errors.Is(err, pkgconfig.ErrKeyUnregistered):
			results = append(results, configResult{Key: key, Error: "access to unregistered config key is denied"})
		case errors.Is(err, pkgconfig.ErrKeySensitive):
			results = append(results, configResult{Key: key, Value: pkgconfig.RedactedValue})
		case err != nil:
			results = append(results, configResult{Key: key, Error: err.Error()})
		default:
			results = append(results, configResult{Key: key, Value: value, Source: source})
		}
	}

	if len(results) == 0 {
		response.Message(writer, http.StatusBadRequest, "no valid keys provided")
		return
	}

	response.JSON(writer, http.StatusOK, map[string]interface{}{
		"configs": results,
	})
}

func writeStreamingManagementError(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	if errors.Is(err, merr.ErrNodeNotFound) {
		code = http.StatusNotFound
	}
	response.Message(w, code, err.Error())
}

func checkStreamingNode(ctx context.Context, nodeID int64) error {
	nodes, err := streaming.WAL().Balancer().ListStreamingNode(ctx)
	if err != nil {
		return err
	}
	for _, node := range nodes {
		if node.ServerID == nodeID {
			return nil
		}
	}
	return merr.WrapErrNodeNotFound(nodeID, "StreamingNode not found")
}
