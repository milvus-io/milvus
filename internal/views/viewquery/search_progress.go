package viewquery

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	sq "github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Each subquery has at most one outstanding stage. Only the RPC goroutine
// reads stage outputs and submits continuations, in completion order.
type searchProgress struct {
	wait       searchWait
	step       int
	candidates sq.SearchCandidates
	selected   sq.RefineSelection
	hits       sq.SearchHits
	result     *internalpb.SearchResults
}

type searchWait struct {
	done    <-chan struct{}
	receive func() error
}

func receiveInto[T any](dst *T) func(*sq.Future[T], error) (searchWait, error) {
	return func(f *sq.Future[T], err error) (searchWait, error) {
		if err != nil {
			return searchWait{}, err
		}
		return searchWait{f.Done(), func() error {
			out, err := f.Await()
			if dst != nil {
				*dst = out.Payload
			}
			return err
		}}, nil
	}
}

func (p *searchProgress) advance(h *sq.SQHandle) (searchWait, error) {
	const (
		selectRefine = iota
		refine
		reduce
		rerankInputs
		rerank
		fetch
		encode
	)
	for {
		step := p.step
		p.step++
		switch step {
		case selectRefine:
			if p.result = p.candidates.FilterResult(); p.result != nil {
				return searchWait{}, nil
			}
			if p.candidates.NeedsLocalRefine() {
				return receiveInto(&p.selected)(h.SubmitRefineSelection(sq.SQInput[sq.SearchCandidates]{Payload: p.candidates}))
			}
			p.step = reduce
		case refine:
			return receiveInto(&p.candidates)(h.SubmitLocalRefine(sq.SQInput[sq.RefineSelection]{Payload: p.selected}))
		case reduce:
			return receiveInto(&p.hits)(h.SubmitSearchReduce(sq.SQInput[sq.SearchCandidates]{Payload: p.candidates}))
		case rerankInputs:
			if p.result = p.hits.ReadyResult; p.result != nil {
				return searchWait{}, nil
			}
			if p.hits.NeedsRerankInputs() {
				return receiveInto[struct{}](nil)(h.SubmitRerankInputs(sq.SQInput[sq.SearchHits]{Payload: p.hits}))
			}
		case rerank:
			if p.hits.NeedsRerank() {
				return receiveInto(&p.hits)(h.SubmitRerank(sq.SQInput[sq.SearchHits]{Payload: p.hits}))
			}
		case fetch:
			if p.hits.NeedsFetch() {
				return receiveInto[[]*schemapb.FieldData](nil)(h.SubmitFetchFields(sq.SQInput[sq.FieldSelection]{Payload: p.hits}))
			}
		case encode:
			return receiveInto(&p.result)(h.SubmitSearchResult(sq.SQInput[sq.SearchHits]{Payload: p.hits}))
		default:
			return searchWait{}, nil
		}
	}
}

func finishSearches(h *sq.SQHandle, scans []*sq.Future[sq.SearchCandidates], indices []int, results []*internalpb.SearchResults, advanced bool) error {
	flows := make([]searchProgress, len(scans))
	for i, scan := range scans {
		flows[i].wait, _ = receiveInto(&flows[i].candidates)(scan, nil)
	}
	var ready <-chan struct{}
	if len(scans) > 1 {
		ready = h.StageReady()
	}
	for remaining := len(scans); remaining > 0; {
		if ready != nil {
			<-ready
		}
		for i := range flows {
			flow := &flows[i]
			if ready != nil {
				select {
				case <-flow.wait.done:
				default:
					continue
				}
			}
			if err := flow.wait.receive(); err != nil {
				return err
			}
			next, err := flow.advance(h)
			if err != nil {
				return err
			}
			flow.wait = next
			if next.done == nil {
				if advanced && !merr.Ok(flow.result.GetStatus()) {
					return merr.Error(flow.result.GetStatus())
				}
				results[indices[i]] = flow.result
				remaining--
			}
		}
	}
	return nil
}
