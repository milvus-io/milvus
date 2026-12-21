package milvusclient

import (
	"encoding/json"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

const (
	rerankType    = "strategy"
	rerankParams  = "params"
	rffParam      = "k"
	weightedParam = "weights"

	rrfRerankType      = `rrf`
	weightedRerankType = `weighted`
)

type Reranker interface {
	GetParams() ([]*commonpb.KeyValuePair, error)
}

type rrfReranker struct {
	K       float64 `json:"k,omitempty"`
	weights *[]float64
}

func (r *rrfReranker) WithK(k float64) *rrfReranker {
	r.K = k
	return r
}

// WithWeights sets optional reciprocal-rank coefficients in ANN request order.
// The server requires a non-empty slice, one value in [0, 1] per ANN request;
// nil and empty slices are serialized so the server can reject them.
func (r *rrfReranker) WithWeights(weights []float64) *rrfReranker {
	var copied []float64
	if weights != nil {
		copied = make([]float64, len(weights))
		copy(copied, weights)
	}
	r.weights = &copied
	return r
}

func (r *rrfReranker) GetParams() ([]*commonpb.KeyValuePair, error) {
	params := struct {
		K       float64    `json:"k,omitempty"`
		Weights *[]float64 `json:"weights,omitempty"`
	}{
		K:       r.K,
		Weights: r.weights,
	}
	bs, err := json.Marshal(params)
	if err != nil {
		// A marshal failure yields an empty params string on the wire: the
		// rerank strategy would be silently dropped. Surface the
		// unserializable value to the caller.
		return nil, merr.WrapErrParameterInvalidErr(err, "rerank params are not JSON-serializable")
	}

	return []*commonpb.KeyValuePair{
		{Key: rerankType, Value: rrfRerankType},
		{Key: rerankParams, Value: string(bs)},
	}, nil
}

func NewRRFReranker() *rrfReranker {
	return &rrfReranker{K: 60}
}

type weightedReranker struct {
	Weights []float64 `json:"weights,omitempty"`
}

func (r *weightedReranker) GetParams() ([]*commonpb.KeyValuePair, error) {
	bs, err := json.Marshal(r)
	if err != nil {
		// A marshal failure yields an empty params string on the wire: the
		// rerank strategy would be silently dropped. Surface the
		// unserializable value to the caller.
		return nil, merr.WrapErrParameterInvalidErr(err, "rerank params are not JSON-serializable")
	}

	return []*commonpb.KeyValuePair{
		{Key: rerankType, Value: weightedRerankType},
		{Key: rerankParams, Value: string(bs)},
	}, nil
}

func NewWeightedReranker(weights []float64) *weightedReranker {
	return &weightedReranker{
		Weights: weights,
	}
}
