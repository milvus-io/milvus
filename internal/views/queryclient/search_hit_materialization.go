package queryclient

import (
	"context"
	"slices"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/searchutil/hitlocation"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Row references use a temporary column inside a single Proxy reduction. Its
// row gathers already implement grouping, offset, element hits and tie breaks.
// It is removed before results reach a function chain or the public API.
const searchHitRefFieldID int64 = -1

// HitRowTags binds temporary reducer row indices to the source hits.
type HitRowTags struct{ refs []SearchHitRef }

func (tags *HitRowTags) Attach(data *schemapb.SearchResultData, loc *internalpb.SearchHitLocations) (func(), error) {
	rows := len(data.Scores)
	if err := hitlocation.Validate(loc, rows); err != nil {
		return nil, err
	}
	original := data.FieldsData
	if rows == 0 && len(original) == 0 {
		return func() {}, nil
	}
	indices := make([]int64, rows)
	for i := range indices {
		indices[i] = int64(len(tags.refs))
		tags.refs = append(tags.refs, SearchHitRef{Locations: loc, Row: int64(i)})
	}
	marker := &schemapb.FieldData{
		FieldId: searchHitRefFieldID,
		Type:    schemapb.DataType_Int64,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: indices}},
		}},
	}
	data.FieldsData = append(slices.Clip(original), marker)
	return func() { data.FieldsData = original }, nil
}

// The temporary int64 row reference is internal and does not count towards
// the user-visible field payload limit.
func AppendSearchFields(dst, src []*schemapb.FieldData, row int64, indices ...int64) int64 {
	size := typeutil.AppendFieldData(dst, src, row, indices...)
	if len(src) > 0 && src[len(src)-1].GetFieldId() == searchHitRefFieldID {
		size -= 8
	}
	return size
}

type logicalSearchHit struct {
	query   int
	pk      any
	element int64
}

type SearchHitMaterialization struct {
	session      SearchHitReader
	mu           sync.Mutex
	missing      bool
	exact        map[*schemapb.SearchResultData][][]SearchHitRef
	contributors map[logicalSearchHit][]SearchHitRef
}

func NewSearchHitMaterialization(session SearchHitReader) *SearchHitMaterialization {
	return &SearchHitMaterialization{
		session:      session,
		exact:        make(map[*schemapb.SearchResultData][][]SearchHitRef),
		contributors: make(map[logicalSearchHit][]SearchHitRef),
	}
}

func (m *SearchHitMaterialization) Capture(data *schemapb.SearchResultData, tags *HitRowTags) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	rows := len(data.Scores)
	last := len(data.FieldsData) - 1
	if last < 0 || data.FieldsData[last].GetFieldId() != searchHitRefFieldID {
		if rows == 0 {
			return nil
		}
		return merr.WrapErrServiceInternalMsg("Search reduction dropped hit references")
	}
	column := data.FieldsData[last]
	data.FieldsData = data.FieldsData[:last]
	indices := column.GetScalars().GetLongData().GetData()
	if len(indices) != rows || typeutil.GetSizeOfIDs(data.Ids) != rows ||
		(data.ElementIndices != nil && len(data.ElementIndices.Data) != rows) {
		return merr.WrapErrServiceInternalMsg("Search hit references do not match reduced rows")
	}
	refs := make([]SearchHitRef, rows)
	slots := make([][]SearchHitRef, rows)
	for i, index := range indices {
		if index < 0 || index >= int64(len(tags.refs)) {
			return merr.WrapErrServiceInternalMsg("invalid Search hit source index")
		}
		refs[i] = tags.refs[index]
		slots[i] = refs[i : i+1]
		if refs[i].Locations == nil {
			m.missing = true
		}
	}
	m.exact[data] = slots
	return m.indexSlots(data, slots)
}

// indexSlots keeps query vectors distinct when a reranker produces new rows.
func (m *SearchHitMaterialization) indexSlots(data *schemapb.SearchResultData, slots [][]SearchHitRef) error {
	row := 0
	for qi, count := range data.GetTopks() {
		if count < 0 || count > int64(len(slots)-row) {
			return merr.WrapErrServiceInternalMsg("invalid Search hit query boundaries")
		}
		for range count {
			key := logicalSearchHit{qi, typeutil.GetPK(data.Ids, int64(row)), -1}
			m.contributors[key] = append(m.contributors[key], slots[row]...)
			if data.ElementIndices != nil {
				key.element = data.ElementIndices.Data[row]
				m.contributors[key] = append(m.contributors[key], slots[row]...)
			}
			row++
		}
	}
	if row != len(slots) {
		return merr.WrapErrServiceInternalMsg("incomplete Search hit query boundaries")
	}
	return nil
}

// CollapseRows transfers all score contributors of each collapsed output row.
func (m *SearchHitMaterialization) CollapseRows(src, dst *schemapb.SearchResultData, selected [][]int64) error {
	original := m.exact[src]
	slots := make([][]SearchHitRef, len(selected))
	for i, group := range selected {
		for _, row := range group {
			if row < 0 || row >= int64(len(original)) {
				return merr.WrapErrServiceInternalMsg("invalid collapsed Search hit source")
			}
			slots[i] = append(slots[i], original[row]...)
		}
	}
	m.exact[dst] = slots
	return nil
}

func (m *SearchHitMaterialization) IndexCollapsed(results []*milvuspb.SearchResults) error {
	clear(m.contributors)
	for _, result := range results {
		data := result.GetResults()
		if err := m.indexSlots(data, m.exact[data]); err != nil {
			return err
		}
	}
	return nil
}

func (m *SearchHitMaterialization) HasMissingLocations() bool { return m.missing }

// Read projects stored fields in the final output order. Reduced sub-results
// can still address exact rows; fused results require contributor agreement.
func (m *SearchHitMaterialization) Read(ctx context.Context, results []*milvuspb.SearchResults, reduced bool, fields []int64, dynamic []string) ([][]*schemapb.FieldData, error) {
	out := make([][]*schemapb.FieldData, len(results))
	if len(fields) == 0 {
		return out, nil
	}
	var total int64
	limit := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	for i, result := range results {
		data := result.GetResults()
		var slots [][]SearchHitRef
		row := 0
		for qi, count := range data.GetTopks() {
			for range count {
				var refs []SearchHitRef
				if exact := m.exact[data]; reduced && exact != nil {
					refs = exact[row]
				} else {
					key := logicalSearchHit{qi, typeutil.GetPK(data.Ids, int64(row)), -1}
					if data.ElementIndices != nil {
						key.element = data.ElementIndices.Data[row]
					}
					refs = m.contributors[key]
				}
				slots = append(slots, refs)
				row++
			}
		}
		projected, err := m.session.ReadFused(ctx, slots, fields, dynamic)
		if err != nil {
			return nil, err
		}
		for _, field := range projected {
			total += int64(proto.Size(field))
		}
		if total > limit {
			return nil, merr.WrapErrServiceQuotaExceeded("Search hit materialization exceeds output limit")
		}
		out[i] = projected
	}
	return out, nil
}
