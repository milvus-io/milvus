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
type HitRowTags struct{ refs []searchHitRef }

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
		tags.refs = append(tags.refs, searchHitRef{loc, int64(i)})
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

type searchHitRef struct {
	locations *internalpb.SearchHitLocations
	row       int64
}

type physicalSearchHit struct {
	query           int
	segment, offset int64
}

type SearchHitMaterialization struct {
	reader  SearchHitReader
	mu      sync.Mutex // independent sub-search reductions can capture concurrently
	missing bool
	exact   map[*schemapb.SearchResultData]*internalpb.SearchHitLocations
}

func NewSearchHitMaterialization(reader SearchHitReader) *SearchHitMaterialization {
	return &SearchHitMaterialization{reader: reader, exact: make(map[*schemapb.SearchResultData]*internalpb.SearchHitLocations)}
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
	remaining := rows
	for _, count := range data.Topks {
		if count < 0 || count > int64(remaining) {
			return merr.WrapErrServiceInternalMsg("invalid Search hit query boundaries")
		}
		remaining -= int(count)
	}
	if remaining != 0 {
		return merr.WrapErrServiceInternalMsg("incomplete Search hit query boundaries")
	}
	var selected hitlocation.Builder
	for _, index := range indices {
		if index < 0 || index >= int64(len(tags.refs)) {
			return merr.WrapErrServiceInternalMsg("invalid Search hit source index")
		}
		ref := tags.refs[index]
		selected.Append(ref.locations, ref.row)
	}
	m.exact[data] = selected.Locations()
	if rows > 0 && selected.Locations() == nil {
		m.missing = true
	}
	return nil
}

func (m *SearchHitMaterialization) Locations(data *schemapb.SearchResultData) (*internalpb.SearchHitLocations, error) {
	loc := m.exact[data]
	if len(data.GetScores()) > 0 && loc == nil {
		return nil, merr.Wrap(merr.ErrQueryViewNotReady, "Search is missing physical hit locations")
	}
	return loc, nil
}

func (m *SearchHitMaterialization) Gather(src, dst *schemapb.SearchResultData, rows []int64) {
	var selected hitlocation.Builder
	for _, row := range rows {
		selected.Append(m.exact[src], row)
	}
	m.exact[dst] = selected.Locations()
}

// BindRanked binds each exported physical row to a source from a contributing
// sub-search of the same query vector. Input order breaks ties between sources.
func (m *SearchHitMaterialization) BindRanked(inputs []*milvuspb.SearchResults, dst *schemapb.SearchResultData, segments, offsets []int64) error {
	if len(segments) != len(dst.Scores) || len(offsets) != len(segments) {
		return merr.WrapErrServiceInternalMsg("invalid ranked physical hit count")
	}
	// A ranked window or page can be much smaller than the union of ANN
	// routes. Keep references only for its distinct physical hits.
	sources := make(map[physicalSearchHit]searchHitRef, len(segments))
	dstRow := 0
	for qi, count := range dst.Topks {
		if count < 0 || count > int64(len(segments)-dstRow) {
			return merr.WrapErrServiceInternalMsg("invalid ranked query boundaries")
		}
		for range count {
			sources[physicalSearchHit{qi, segments[dstRow], offsets[dstRow]}] = searchHitRef{}
			dstRow++
		}
	}
	if dstRow != len(segments) {
		return merr.WrapErrServiceInternalMsg("incomplete ranked query boundaries")
	}

	remaining := len(sources)
	for _, input := range inputs {
		data := input.GetResults()
		loc, err := m.Locations(data)
		if err != nil {
			return err
		}
		start := 0
		for qi, count := range data.GetTopks() {
			if count < 0 || count > int64(len(loc.GetSegmentIds())-start) {
				return merr.WrapErrServiceInternalMsg("invalid physical hit query boundaries")
			}
			end := start + int(count)
			for row := start; row < end && remaining > 0; row++ {
				key := physicalSearchHit{qi, loc.SegmentIds[row], loc.SegmentOffsets[row]}
				if ref, wanted := sources[key]; wanted && ref.locations == nil {
					sources[key] = searchHitRef{loc, int64(row)}
					remaining--
				}
			}
			start = end
		}
	}
	if remaining > 0 {
		return merr.WrapErrServiceInternalMsg("ranked Search lost its physical hit")
	}

	var selected hitlocation.Builder
	dstRow = 0
	for qi, count := range dst.Topks {
		for range count {
			ref := sources[physicalSearchHit{qi, segments[dstRow], offsets[dstRow]}]
			selected.Append(ref.locations, ref.row)
			dstRow++
		}
	}
	m.exact[dst] = selected.Locations()
	return nil
}

func (m *SearchHitMaterialization) HasMissingLocations() bool { return m.missing }

// Read projects stored fields in the final output order.
func (m *SearchHitMaterialization) Read(ctx context.Context, results []*milvuspb.SearchResults, fields []int64, dynamic []string) ([][]*schemapb.FieldData, error) {
	out := make([][]*schemapb.FieldData, len(results))
	if len(fields) == 0 {
		return out, nil
	}
	var total int64
	limit := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	for i, result := range results {
		data := result.GetResults()
		if len(data.GetScores()) == 0 {
			continue
		}
		loc, err := m.Locations(data)
		if err != nil {
			return nil, err
		}
		projected, err := m.reader.Read(ctx, loc, fields, dynamic)
		if err != nil {
			return nil, err
		}
		for _, field := range projected {
			total += int64(proto.Size(field))
		}
		if total > limit {
			return nil, merr.WrapErrParameterInvalidMsg("Search hit materialization exceeds the maxOutputSize limit %d", limit)
		}
		out[i] = projected
	}
	return out, nil
}
