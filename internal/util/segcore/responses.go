package segcore

/*
#cgo pkg-config: milvus_core

#include "segcore/plan_c.h"
#include "segcore/segment_c.h"
#include "segcore/search_result_export_c.h"
*/
import "C"

import (
	"unsafe"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type SearchResult struct {
	cSearchResult C.CSearchResult
}

func (r *SearchResult) Release() {
	C.DeleteSearchResult(r.cSearchResult)
	r.cSearchResult = nil
}

// SplitByNQ returns independently owned segment results for nonempty
// member slices, before candidate selection, PK fill or Arrow export.
func (r *SearchResult) SplitByNQ(nqs []int64) ([]*SearchResult, error) {
	if r == nil || r.cSearchResult == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing search result to split")
	}
	if len(nqs) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("empty NQ split")
	}
	ptrs := make([]C.CSearchResult, len(nqs))
	status := C.SplitSearchResultByNQ(r.cSearchResult, (*C.int64_t)(unsafe.Pointer(&nqs[0])), C.int64_t(len(nqs)), &ptrs[0])
	if err := ConsumeCStatusIntoError(&status); err != nil {
		return nil, err
	}
	results := make([]*SearchResult, len(ptrs))
	for i, ptr := range ptrs {
		results[i] = &SearchResult{cSearchResult: ptr}
	}
	return results, nil
}

// ScanFeatureBits returns the features of this segment scan.
func (r *SearchResult) ScanFeatureBits() uint64 {
	if r == nil || r.cSearchResult == nil {
		return 0
	}
	return uint64(C.GetSearchResultFeatureBits(r.cSearchResult))
}

// SearchResultMetadata is the post-search information attached to a
// SearchResult: group-by configuration plus accumulated storage cost.
// All fields are populated by a single CGO call (GetMetadata).
type SearchResultMetadata struct {
	HasGroupBy bool
	// GroupSize is meaningful only when HasGroupBy is true; 0 otherwise.
	GroupSize   int64
	StorageCost StorageCost
}

// GetMetadata returns the post-search metadata for this SearchResult. Storage
// cost is incremented by the segment search itself, by Arrow stream export
// when reading extra fields, and by FillOutputFieldsOrdered during late
// materialization — call this after all those phases complete.
func (r *SearchResult) GetMetadata() SearchResultMetadata {
	var has C.bool
	var gs, remote, total C.int64_t
	C.GetSearchResultMetadata(r.cSearchResult, &has, &gs, &remote, &total)
	return SearchResultMetadata{
		HasGroupBy: bool(has),
		GroupSize:  int64(gs),
		StorageCost: StorageCost{
			ScannedRemoteBytes: int64(remote),
			ScannedTotalBytes:  int64(total),
		},
	}
}

// GetExplain returns the execution explain recorded by the segment search, or nil
// when nothing was recorded.
func (r *SearchResult) GetExplain() (*explainpb.ExecutionExplain, error) {
	var blob unsafe.Pointer
	var size C.int
	C.GetSearchResultExplain(r.cSearchResult, &blob, &size)
	if blob == nil {
		return nil, nil
	}
	defer C.free(blob)
	if size <= 0 {
		return nil, nil
	}
	explain := &explainpb.ExecutionExplain{}
	if err := proto.Unmarshal(C.GoBytes(blob, size), explain); err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "failed to unmarshal segment search explain")
	}
	return explain, nil
}

// ValidCount returns the count of rows that pass the filter (for two-stage search).
// Returns -1 if not set (normal search mode).
func (r *SearchResult) ValidCount() int64 {
	return int64(C.GetSearchResultValidCount(r.cSearchResult))
}

type RetrieveResult struct {
	cRetrieveResult *C.CRetrieveResult
}

func (r *RetrieveResult) GetResult() (*segcorepb.RetrieveResults, error) {
	retrieveResult := new(segcorepb.RetrieveResults)
	if err := unmarshalCProto(r.cRetrieveResult, retrieveResult); err != nil {
		return nil, err
	}
	return retrieveResult, nil
}

func (r *RetrieveResult) Release() {
	C.DeleteRetrieveResult(r.cRetrieveResult)
	r.cRetrieveResult = nil
}

type InsertResult struct {
	InsertedRows int64
}

type DeleteResult struct{}

type LoadFieldDataResult struct{}
