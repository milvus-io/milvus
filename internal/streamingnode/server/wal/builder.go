package wal

import (
	"context"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

// ErrWriterTermConsumed marks an abandoned writer attempt after term-scoped
// side effects became possible. Opening a new writer requires a fresh term.
var ErrWriterTermConsumed = status.NewUnrecoverableError("writer term has already been used")

// ErrReplicaCheckpointNotReady means only a writer can establish the reader baseline.
var ErrReplicaCheckpointNotReady = status.NewIgnoreOperation("waiting for writer to publish the replica recovery checkpoint")

// OpenerBuilder is the interface for build wal opener.
type OpenerBuilder interface {
	// Name of the wal builder, should be a lowercase string.
	Name() message.WALName

	Build() (Opener, error)
}

// OpenOption is the option for allocating wal instance.
type OpenOption struct {
	Channel        types.PChannelInfo
	DisableFlusher bool // disable flusher for test, only use in test.
}

// Opener is the interface for build wal instance.
type Opener interface {
	// Open open a wal instance.
	Open(ctx context.Context, opt *OpenOption) (WAL, error)

	// Close closes the opener resources.
	Close()
}
