package queryresource

import (
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (s *readSchema) cachedFieldIndexTypes() map[int64]*viewpb.FieldIndexTypes {
	s.fieldIndexOnce.Do(func() {
		indexMetas := s.collection.IndexMeta().GetIndexMetas()
		if len(indexMetas) == 0 {
			return
		}
		built := make(map[int64]*viewpb.FieldIndexTypes, len(indexMetas))
		for _, index := range indexMetas {
			idxType := common.GetIndexType(index.GetIndexParams())
			if idxType == "" {
				continue
			}
			fid := index.GetFieldID()
			entry := built[fid]
			if entry == nil {
				entry = &viewpb.FieldIndexTypes{}
				built[fid] = entry
			}
			entry.IndexTypes = append(entry.IndexTypes, idxType)
		}
		if len(built) > 0 {
			for _, entry := range built {
				slices.Sort(entry.IndexTypes)
			}
			s.fieldIndexTypes = built
		}
	})
	return s.fieldIndexTypes
}

// SearchOptimizationInfo borrows the selected View's metadata during planning.
func (r *ReadRuntime) SearchOptimizationInfo(fieldID int64, count uint32, rowCounts []int64) (*viewpb.SearchOptimizationInfo, error) {
	field := typeutil.GetField(r.Schema(), fieldID)
	if field == nil {
		return nil, merr.WrapErrServiceInternalMsg("search optimization field %d is missing from view schema", fieldID)
	}
	info := &viewpb.SearchOptimizationInfo{SealedSegmentCount: count}
	if count > 0 && len(rowCounts) == int(count) {
		info.SealedSegmentRowCounts = rowCounts
	}
	if field.GetDataType() != schemapb.DataType_SparseFloatVector {
		dim, err := typeutil.GetDim(field)
		if err != nil {
			return nil, err
		}
		info.VectorDim = dim
	}
	if fieldIndexes := r.schema.cachedFieldIndexTypes(); len(fieldIndexes) > 0 {
		info.FieldIndexTypes = fieldIndexes
		if types := fieldIndexes[fieldID].GetIndexTypes(); len(types) > 0 {
			info.IndexType = types[0]
		}
	}
	return info, nil
}
