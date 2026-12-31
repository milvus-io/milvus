//go:build test

package globalstats

import "github.com/milvus-io/milvus/internal/storage"

// SelectTerms models a query without growing segments.
func (h *Handle) SelectTerms(terms []uint32) (*storage.BM25StatsSum, error) {
	sum, _ := h.SelectTermsAndLegacy(terms)
	_, err := sum.NormalizeForQuery()
	return sum, err
}
