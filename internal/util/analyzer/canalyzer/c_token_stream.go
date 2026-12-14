package canalyzer

/*
#cgo pkg-config: milvus_core
#include "segcore/token_stream_c.h"
*/
import "C"

import (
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
