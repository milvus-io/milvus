package shallowcopy

import (
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

// Message copies a generated protobuf into a new message of the same type.
// A typed nil source has no populated fields.
// Bytes, repeated fields, submessages and unknown fields remain read-only and
// shared. Callers can replace top-level fields without modifying the source.
func Message[T proto.Message](src T) T {
	from := src.ProtoReflect()
	to := from.New()
	from.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		to.Set(field, value)
		return true
	})
	to.SetUnknown(from.GetUnknown())
	return to.Interface().(T)
}

// ShallowCopyLoadSegmentsRequest copies the request envelope while sharing all
// nested messages, slices, and maps. Callers must copy a shared child before
// mutating it.
func ShallowCopyLoadSegmentsRequest(src *querypb.LoadSegmentsRequest) *querypb.LoadSegmentsRequest {
	if src == nil {
		return nil
	}
	return &querypb.LoadSegmentsRequest{
		Base:           src.Base,
		DstNodeID:      src.DstNodeID,
		Infos:          src.Infos,
		Schema:         src.Schema,
		SourceNodeID:   src.SourceNodeID,
		CollectionID:   src.CollectionID,
		LoadMeta:       src.LoadMeta,
		ReplicaID:      src.ReplicaID,
		DeltaPositions: src.DeltaPositions,
		Version:        src.Version,
		NeedTransfer:   src.NeedTransfer,
		LoadScope:      src.LoadScope,
		IndexInfoList:  src.IndexInfoList,
		LazyLoad:       src.LazyLoad,
	}
}

// ShallowCopySegmentLoadInfo copies the segment envelope while sharing its
// potentially large binlog, stats, and manifest metadata. Callers must copy a
// shared child before mutating it.
func ShallowCopySegmentLoadInfo(src *querypb.SegmentLoadInfo) *querypb.SegmentLoadInfo {
	if src == nil {
		return nil
	}
	return &querypb.SegmentLoadInfo{
		SegmentID:                   src.SegmentID,
		PartitionID:                 src.PartitionID,
		CollectionID:                src.CollectionID,
		DbID:                        src.DbID,
		FlushTime:                   src.FlushTime,
		BinlogPaths:                 src.BinlogPaths,
		NumOfRows:                   src.NumOfRows,
		Statslogs:                   src.Statslogs,
		Deltalogs:                   src.Deltalogs,
		CompactionFrom:              src.CompactionFrom,
		IndexInfos:                  src.IndexInfos,
		SegmentSize:                 src.SegmentSize,
		InsertChannel:               src.InsertChannel,
		StartPosition:               src.StartPosition,
		DeltaPosition:               src.DeltaPosition,
		ReadableVersion:             src.ReadableVersion,
		Level:                       src.Level,
		StorageVersion:              src.StorageVersion,
		IsSorted:                    src.IsSorted,
		TextStatsLogs:               src.TextStatsLogs,
		Bm25Logs:                    src.Bm25Logs,
		JsonKeyStatsLogs:            src.JsonKeyStatsLogs,
		Priority:                    src.Priority,
		ManifestPath:                src.ManifestPath,
		DataVersion:                 src.DataVersion,
		UseTakeForOutput:            src.UseTakeForOutput,
		EstimatedBytesPerRow:        src.EstimatedBytesPerRow,
		CommitTimestamp:             src.CommitTimestamp,
		ChildManifestPaths:          src.ChildManifestPaths,
		Stats:                       src.Stats,
		TransformStartAfterTimetick: src.TransformStartAfterTimetick,
	}
}

// ShallowCopyFieldIndexInfo copies the index descriptor envelope while sharing
// its parameter messages and index-file paths. Callers must copy a shared slice
// before changing its length or elements.
func ShallowCopyFieldIndexInfo(src *querypb.FieldIndexInfo) *querypb.FieldIndexInfo {
	if src == nil {
		return nil
	}
	return &querypb.FieldIndexInfo{
		FieldID:                   src.FieldID,
		EnableIndex:               src.EnableIndex,
		IndexName:                 src.IndexName,
		IndexID:                   src.IndexID,
		BuildID:                   src.BuildID,
		IndexParams:               src.IndexParams,
		IndexFilePaths:            src.IndexFilePaths,
		IndexSize:                 src.IndexSize,
		IndexVersion:              src.IndexVersion,
		NumRows:                   src.NumRows,
		CurrentIndexVersion:       src.CurrentIndexVersion,
		IndexStoreVersion:         src.IndexStoreVersion,
		CurrentScalarIndexVersion: src.CurrentScalarIndexVersion,
		IndexStorePathVersion:     src.IndexStorePathVersion,
		HasArtifact:               src.HasArtifact,
		EncryptionState:           src.EncryptionState,
	}
}
