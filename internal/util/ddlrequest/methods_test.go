package ddlrequest

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/requestutil"
)

// Classify the actual unary service descriptors. Adding a write cannot
// silently opt out by choosing a different client field or a helper function.
// The exclusions cover reads, maintenance, internal and retired endpoints.
// CreatePartition is retired at this boundary (Proxy calls CreatePartitionV2).
func TestDDLRegistry(t *testing.T) {
	excluded := map[*grpc.ServiceDesc]string{
		&rootcoordpb.RootCoord_ServiceDesc: `
            AddCollectionFunction AllocID AllocTimestamp BackupEzk BackupRBAC CancelRequests CheckHealth
            ClearReadTaskQueue ClientHeartbeat CreatePartition CreateRowPolicy DeleteClientCommand
            DeleteRLSPrincipalTags DescribeAlias DescribeCollection DescribeCollectionInternal
            DescribeDatabase DropCollectionFunction DropRowPolicy FetchFileResources GetClientTelemetry
            GetComponentStates GetCredential GetFeatureUsage GetMetrics GetPChannelInfo GetQuotaMetrics
            GetRLSMetadata GetRLSPrincipalTags GetStatisticsChannel GetTimeTickChannel HasCollection
            HasPartition InvalidateCollectionMetaCache ListAliases ListClientCommands ListCredUsers
            ListDatabases ListFileResources ListPolicy ListPrivilegeGroups ListRLSPrincipals ListRowPolicies
            ListRunningRequests PushClientCommand SelectGrant SelectRole SelectUser SetRLSPrincipalTags
            ShowCollectionIDs ShowCollections ShowConfigurations ShowPartitions ShowPartitionsInternal
            ShowSegments UpdateChannelTimeTick UpdateRowPolicy`,
		&datapb.DataCoord_ServiceDesc: `
            AllocSegment AssignSegmentID BroadcastAlteredCollection CheckHealth
            CommitBackfillResult DescribeIndex DescribeSnapshot DropVirtualChannel GcConfirm GcControl
            GetChannelRecoveryInfo GetCollectionStatistics GetCompactionState GetCompactionStateWithPlans
            GetDataViewRetention GetExportSnapshotState GetFlushAllState GetFlushState GetFlushedSegments
            GetImportProgress GetIndexBuildProgress GetIndexInfos GetIndexState GetIndexStatistics
            GetInsertBinlogPaths GetMetrics GetPartitionStatistics GetRecoveryInfo GetRecoveryInfoV2
            GetRefreshExternalCollectionProgress GetRestoreSnapshotState GetSegmentIndexState GetSegmentInfo
            GetSegmentInfoChannel GetSegmentStates GetSegmentsByStates GetStreamingNodeQueryViewResources
            HandleCommitVchannel ListImports ListIndexes ListRefreshExternalCollectionJobs ListRestoreSnapshotJobs
            ListSnapshots ManualCompaction MarkSegmentsDropped ReportDataNodeTtMsgs SaveBinlogPaths
            SetSegmentState ShowConfigurations UpdateChannelCheckpoint UpdateSegmentStatistics WatchChannels`,
		&querypb.QueryCoord_ServiceDesc: `
            ActivateChecker CheckBalanceStatus CheckHealth CheckQueryNodeDistribution ClearReadTaskQueue
            ComputePhraseMatchSlop DeactivateChecker DescribeResourceGroup EnsureCollectionReady GetLoadSegmentInfo
            GetMetrics GetPartitionStates GetQueryNodeDistribution GetQueryViewLoadInfo GetQueryViewSegmentLoadInfo
            GetReplicas GetShardLeaders ListCheckers ListLoadedSegments ListQueryNode ListResourceGroups
            LoadBalance ResumeBalance ResumeNode RunAnalyzer ShowConfigurations ShowLoadCollections
            ShowLoadPartitions SuspendBalance SuspendNode TransferChannel TransferSegment UpdateLoadConfig
            ValidateAnalyzer`,
	}
	writes := 0
	for service, exceptions := range excluded {
		skip := make(map[string]bool)
		for _, method := range strings.Fields(exceptions) {
			skip[method] = true
		}
		for _, rpc := range service.Methods {
			method := "/" + service.ServiceName + "/" + rpc.MethodName
			if skip[rpc.MethodName] {
				require.False(t, IsWrite(method), method)
				continue
			}
			require.True(t, IsWrite(method), "classify %s before exposing it to Proxy", method)
			require.True(t, entryPoints[rpc.MethodName], method)
			descriptor, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(service.ServiceName + "." + rpc.MethodName))
			require.NoError(t, err)
			status := merr.Status(merr.ErrServiceUnavailable)
			reply := NewResponse(method, status)
			require.Equal(t, descriptor.(protoreflect.MethodDescriptor).Output().FullName(), reply.ProtoReflect().Descriptor().FullName(), method)
			observed, ok := requestutil.GetStatusFromResponse(reply)
			require.True(t, ok, method)
			require.Same(t, status, observed, method)
			require.NotSame(t, reply, NewResponse(method, nil))
			if RecordNoop.Allowed(method) {
				require.True(t, LookupOnly.Allowed(method), method)
				require.Equal(t, datapb.DataCoord_DropIndex_FullMethodName, method)
			}
			if LookupOnly.Allowed(method) {
				require.False(t, NeedsPostACK(method), method)
				if reply != status {
					require.Equal(t, 1, reply.ProtoReflect().Descriptor().Fields().Len(), method)
				}
			}
			writes++
		}
	}
	require.Len(t, methods, writes)
	for _, method := range []string{"CreatePartition", "OperatePrivilegeV2", "Import", "RestoreExternalSnapshot", "TransferMaster"} {
		require.True(t, entryPoints[method])
	}
	require.False(t, IsWrite("/milvus.proto.milvus.MilvusService/CreateCollection"))
	require.Nil(t, NewResponse("/other/DropCollection", nil))
}
