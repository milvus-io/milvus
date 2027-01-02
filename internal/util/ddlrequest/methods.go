// Package ddlrequest identifies one logical Proxy write across MixCoord RPC
// attempts. It is independent of WAL idempotency for DML, Import and Flush.
package ddlrequest

import (
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
)

// PartitionPublished signals that the coordinator already published the
// partition in QueryViews. Only new peers exchange this internal status flag.
const PartitionPublished = "milvus.partition-published"

type methodSpec struct {
	// A nil constructor returns the status itself.
	reply      func(*commonpb.Status) proto.Message
	postACK    bool
	lookup     bool
	recordNoop bool
}

var statusReply = methodSpec{}

// The Proxy client and MixCoord server use the same allowlist. A method must
// also have a replay strategy before it can join the retry protocol.
var methods = map[string]methodSpec{
	rootcoordpb.RootCoord_CreateDatabase_FullMethodName:           statusReply,
	rootcoordpb.RootCoord_DropDatabase_FullMethodName:             statusReply,
	rootcoordpb.RootCoord_AlterDatabase_FullMethodName:            statusReply,
	rootcoordpb.RootCoord_CreateCollection_FullMethodName:         statusReply,
	rootcoordpb.RootCoord_DropCollection_FullMethodName:           {lookup: true},
	rootcoordpb.RootCoord_TruncateCollection_FullMethodName:       {reply: func(s *commonpb.Status) proto.Message { return &milvuspb.TruncateCollectionResponse{Status: s} }},
	rootcoordpb.RootCoord_RenameCollection_FullMethodName:         statusReply,
	rootcoordpb.RootCoord_AddCollectionField_FullMethodName:       {lookup: true},
	rootcoordpb.RootCoord_AddCollectionStructField_FullMethodName: {lookup: true},
	rootcoordpb.RootCoord_AlterCollection_FullMethodName:          {lookup: true},
	rootcoordpb.RootCoord_AlterCollectionSchema_FullMethodName:    {lookup: true, reply: func(s *commonpb.Status) proto.Message { return &milvuspb.AlterCollectionSchemaResponse{AlterStatus: s} }},
	rootcoordpb.RootCoord_AlterCollectionField_FullMethodName:     {lookup: true},
	rootcoordpb.RootCoord_AlterCollectionFunction_FullMethodName:  {lookup: true},
	rootcoordpb.RootCoord_CreateAlias_FullMethodName:              statusReply,
	rootcoordpb.RootCoord_AlterAlias_FullMethodName:               statusReply,
	rootcoordpb.RootCoord_DropAlias_FullMethodName:                statusReply,
	rootcoordpb.RootCoord_CreatePartitionV2_FullMethodName:        {reply: func(s *commonpb.Status) proto.Message { return &rootcoordpb.CreatePartitionResponse{Status: s} }},
	rootcoordpb.RootCoord_DropPartition_FullMethodName:            {lookup: true},
	querypb.QueryCoord_SyncNewCreatedPartition_FullMethodName:     statusReply,
	querypb.QueryCoord_LoadCollection_FullMethodName:              statusReply,
	querypb.QueryCoord_LoadPartitions_FullMethodName:              statusReply,
	querypb.QueryCoord_ReleaseCollection_FullMethodName:           statusReply,
	querypb.QueryCoord_ReleasePartitions_FullMethodName:           {postACK: true},
	querypb.QueryCoord_CreateResourceGroup_FullMethodName:         statusReply,
	querypb.QueryCoord_UpdateResourceGroups_FullMethodName:        statusReply,
	querypb.QueryCoord_DropResourceGroup_FullMethodName:           statusReply,
	querypb.QueryCoord_TransferNode_FullMethodName:                statusReply,
	querypb.QueryCoord_TransferReplica_FullMethodName:             statusReply,
	datapb.DataCoord_CreateIndex_FullMethodName:                   statusReply,
	datapb.DataCoord_AlterIndex_FullMethodName:                    {lookup: true},
	datapb.DataCoord_DropIndex_FullMethodName:                     {lookup: true, recordNoop: true},
	rootcoordpb.RootCoord_AddFileResource_FullMethodName:          {postACK: true},
	rootcoordpb.RootCoord_RemoveFileResource_FullMethodName:       {postACK: true},
	// The deprecated manifest API is scheduled on DdQueue and still
	// commits through a control-channel broadcast.
	datapb.DataCoord_BatchUpdateManifest_FullMethodName:        statusReply,
	datapb.DataCoord_CreateSnapshot_FullMethodName:             statusReply,
	datapb.DataCoord_DropSnapshot_FullMethodName:               statusReply,
	datapb.DataCoord_RestoreSnapshot_FullMethodName:            {reply: func(s *commonpb.Status) proto.Message { return &datapb.RestoreSnapshotResponse{Status: s} }},
	datapb.DataCoord_PinSnapshotData_FullMethodName:            {reply: func(s *commonpb.Status) proto.Message { return &datapb.PinSnapshotDataResponse{Status: s} }},
	datapb.DataCoord_UnpinSnapshotData_FullMethodName:          statusReply,
	datapb.DataCoord_ExportSnapshot_FullMethodName:             {reply: func(s *commonpb.Status) proto.Message { return &datapb.ExportSnapshotResponse{Status: s} }},
	datapb.DataCoord_RefreshExternalCollection_FullMethodName:  {reply: func(s *commonpb.Status) proto.Message { return &datapb.RefreshExternalCollectionResponse{Status: s} }},
	datapb.DataCoord_ImportV2_FullMethodName:                   {reply: func(s *commonpb.Status) proto.Message { return &internalpb.ImportResponse{Status: s} }},
	datapb.DataCoord_CommitImport_FullMethodName:               statusReply,
	datapb.DataCoord_AbortImport_FullMethodName:                statusReply,
	datapb.DataCoord_Flush_FullMethodName:                      {postACK: true, reply: func(s *commonpb.Status) proto.Message { return &datapb.FlushResponse{Status: s} }},
	datapb.DataCoord_FlushAll_FullMethodName:                   {reply: func(s *commonpb.Status) proto.Message { return &datapb.FlushAllResponse{Status: s} }},
	rootcoordpb.RootCoord_CreateCredential_FullMethodName:      statusReply,
	rootcoordpb.RootCoord_DeleteCredential_FullMethodName:      statusReply,
	rootcoordpb.RootCoord_UpdateCredential_FullMethodName:      {lookup: true},
	rootcoordpb.RootCoord_CreateRole_FullMethodName:            statusReply,
	rootcoordpb.RootCoord_AlterRole_FullMethodName:             statusReply,
	rootcoordpb.RootCoord_DropRole_FullMethodName:              statusReply,
	rootcoordpb.RootCoord_OperateUserRole_FullMethodName:       statusReply,
	rootcoordpb.RootCoord_OperatePrivilege_FullMethodName:      statusReply,
	rootcoordpb.RootCoord_CreatePrivilegeGroup_FullMethodName:  statusReply,
	rootcoordpb.RootCoord_DropPrivilegeGroup_FullMethodName:    statusReply,
	rootcoordpb.RootCoord_OperatePrivilegeGroup_FullMethodName: statusReply,
	rootcoordpb.RootCoord_RestoreRBAC_FullMethodName:           statusReply,
}

var entryPoints = func() map[string]bool {
	entries := map[string]bool{
		"CreatePartition": true, "OperatePrivilegeV2": true, "Import": true,
		"RestoreExternalSnapshot": true,
		"TransferMaster":          true, // REST transfer_replica route tag
	}
	for method := range methods {
		entries[shortName(method)] = true
	}
	return entries
}()

func shortName(method string) string {
	return method[strings.LastIndexByte(method, '/')+1:]
}

// IsWrite only accepts full internal gRPC names. An external API of the same
// name (including Proxy.ImportV2) must never become an internal operation.
func IsWrite(method string) bool {
	_, ok := methods[method]
	return ok
}

// NeedsPostACK marks operations whose broadcast alone cannot prove completion.
func NeedsPostACK(method string) bool {
	return methods[method].postACK
}

// NewResponse allocates a fresh response for a known method.
func NewResponse(method string, status *commonpb.Status) proto.Message {
	spec, ok := methods[method]
	if !ok {
		return nil
	}
	if status == nil {
		status = &commonpb.Status{}
	}
	if spec.reply != nil {
		return spec.reply(status)
	}
	return status
}
