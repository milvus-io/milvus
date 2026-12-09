package queryresource

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// SearchOptimizationInfo borrows the selected View's metadata during planning.
// Only scalar tuning inputs cross the wire, never a Schema or segment row array.
func (r *ReadRuntime) SearchOptimizationInfo(fieldID int64, count uint32) (*viewpb.SearchOptimizationInfo, error) {
	field := typeutil.GetField(r.Schema(), fieldID)
	if field == nil {
		return nil, merr.WrapErrServiceInternalMsg("search optimization field %d is missing from view schema", fieldID)
	}
	info := &viewpb.SearchOptimizationInfo{SealedSegmentCount: count}
	if field.GetDataType() != schemapb.DataType_SparseFloatVector {
		dim, err := typeutil.GetDim(field)
		if err != nil {
			return nil, err
		}
		info.VectorDim = dim
	}
	indexMetas := r.schema.collection.IndexMeta().GetIndexMetas()
	if len(indexMetas) > 0 {
		fieldIndexes := make(map[int64]*viewpb.FieldIndexTypes, len(indexMetas))
		for _, index := range indexMetas {
			idxType := common.GetIndexType(index.GetIndexParams())
			if idxType == "" {
				continue
			}
			fid := index.GetFieldID()
			if fid == fieldID && info.IndexType == "" {
				info.IndexType = idxType
			}
			entry := fieldIndexes[fid]
			if entry == nil {
				entry = &viewpb.FieldIndexTypes{}
				fieldIndexes[fid] = entry
			}
			entry.IndexTypes = append(entry.IndexTypes, idxType)
		}
		if len(fieldIndexes) > 0 {
			info.FieldIndexTypes = fieldIndexes
		}
	}
	return info, nil
}
