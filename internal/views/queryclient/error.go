package queryclient

import "github.com/milvus-io/milvus/internal/views/queryclient/frame"

// ToMilvusError shares the terminal error boundary with stream consumers.
func ToMilvusError(err error) error {
	return frame.ToMilvusError(err)
}
