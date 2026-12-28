package segments

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments/state"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestQueryViewRequiresMaterializedFunctionOutputs(t *testing.T) {
	for _, kind := range []schemapb.DataType{schemapb.DataType_SparseFloatVector, schemapb.DataType_BinaryVector} {
		t.Run(kind.String(), func(t *testing.T) {
			collection := NewCollectionWithoutSegcoreForTest(1, &schemapb.CollectionSchema{Version: 2, Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "derived", DataType: kind, IsFunctionOutput: true},
				{FieldID: 102, Name: "nullable", DataType: schemapb.DataType_Int64, Nullable: true},
			}})
			collection.loadFields = typeutil.NewSet[int64](100, 101, 102)
			native := &readinessNativeSegment{}
			physical := &LocalSegment{
				baseSegment:  baseSegment{segmentType: SegmentTypeSealed, loadInfo: atomic.NewPointer(&querypb.SegmentLoadInfo{SegmentID: 10})},
				fieldIndexes: typeutil.NewConcurrentMap[int64, *IndexedFieldInfo](),
				ptrLock:      state.NewLoadStateLock(state.LoadStateDataLoaded),
				csegment:     native,
			}
			defer mockey.Mock(segcore.PinSealedReadState).Return(segcore.CSegment(native), nil).Build().UnPatch()

			check := func(want error) {
				t.Helper()
				info := &querypb.SegmentLoadInfo{SegmentID: 10}
				for _, index := range physical.GetIndex(101) {
					info.IndexInfos = append(info.IndexInfos, index.IndexInfo)
				}
				require.ErrorIs(t, physical.ValidateQueryViewFields(collection), want)
				initial, err := physical.PinInitialReadState(t.Context(), info, collection)
				require.ErrorIs(t, err, want)
				if initial != nil {
					initial.ReleaseReadState()
				}
				read, err := prepareReadStateForTest(t.Context(), physical, nil, info, collection)
				require.ErrorIs(t, err, want)
				if read != nil {
					read.ReleaseReadState()
				}
			}
			check(merr.ErrServiceNotReady)
			native.hasFieldData = true
			check(nil)
			native.hasFieldData = false

			// Legacy catalog-backed empty completions still enter the Go index map.
			index := &querypb.FieldIndexInfo{IndexID: 5, BuildID: 30, FieldID: 101, EnableIndex: true}
			physical.fieldIndexes.Insert(index.IndexID, &IndexedFieldInfo{IndexInfo: index, IsLoaded: true, FieldBinlog: &datapb.FieldBinlog{FieldID: index.FieldID}})
			check(merr.ErrServiceNotReady)
			index.IndexFilePaths = []string{"index.bin"}
			check(nil)
			index.EnableIndex = false
			check(merr.ErrServiceNotReady)
			collection.loadFields.Remove(101)
			check(nil)
		})
	}
}

type readinessNativeSegment struct {
	segcore.CSegment
	hasFieldData bool
	onRelease    func()
}

func (s *readinessNativeSegment) HasFieldData(fieldID int64) bool {
	return fieldID == 101 && s.hasFieldData
}

func (*readinessNativeSegment) Reopen(context.Context, *segcore.ReopenRequest) error { return nil }
func (s *readinessNativeSegment) Release() {
	if s.onRelease != nil {
		s.onRelease()
	}
}
