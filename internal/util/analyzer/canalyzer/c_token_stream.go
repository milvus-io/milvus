package canalyzer

/*
#cgo pkg-config: milvus_core
#include "segcore/token_stream_c.h"
*/
import "C"

import (
	"sync"
	"unsafe"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/util/analyzer/interfaces"
)

var _ interfaces.TokenStream = (*CTokenStream)(nil)

type CTokenStream struct {
	ptr C.CTokenStream
}

func NewCTokenStream(ptr C.CTokenStream) *CTokenStream {
	return &CTokenStream{
		ptr: ptr,
	}
}

func (impl *CTokenStream) Advance() bool {
	return bool(C.token_stream_advance(impl.ptr))
}

func (impl *CTokenStream) Token() string {
	return tokenText(C.token_stream_get_token_view(impl.ptr))
}

func tokenText(token C.CToken) string {
	return string(unsafe.Slice((*byte)(unsafe.Pointer(token.token)), token.token_len))
}

func (impl *CTokenStream) DetailedToken() *milvuspb.AnalyzerToken {
	token := C.token_stream_get_token_view(impl.ptr)
	return &milvuspb.AnalyzerToken{
		Token:          tokenText(token),
		StartOffset:    int64(token.start_offset),
		EndOffset:      int64(token.end_offset),
		Position:       int64(token.position),
		PositionLength: int64(token.position_length),
	}
}

func (impl *CTokenStream) Destroy() {
	C.free_token_stream(impl.ptr)
}

var tokenBatchPool = sync.Pool{
	New: func() any { return new(C.CTokenBatch) },
}

// VisitTokenTexts consumes the remaining tokens in batches. The visitor must
// not retain the borrowed string or advance the stream during the callback.
func (impl *CTokenStream) VisitTokenTexts(visit func(string)) error {
	batch := tokenBatchPool.Get().(*C.CTokenBatch)
	defer func() {
		batch.overflow = nil
		tokenBatchPool.Put(batch)
	}()

	for {
		status := C.token_stream_read_batch(impl.ptr, batch)
		if err := HandleCStatus(&status, "read token batch"); err != nil {
			return err
		}
		text := unsafe.String((*byte)(unsafe.Pointer(&batch.data[0])), len(batch.data))
		start := 0
		for _, end := range batch.ends[:batch.count] {
			visit(text[start:int(end)])
			start = int(end)
		}
		if batch.overflow != nil {
			visit(unsafe.String((*byte)(unsafe.Pointer(batch.overflow)), int(batch.overflow_len)))
		}
		if batch.done {
			return nil
		}
	}
}
