// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package reduce

import (
	"context"
	"io"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// SearchStreamPullMetadataKey is the gRPC metadata header opting an ordinary
// SearchOnViewStream RPC into zero-proto bidirectional pull pacing. Its value
// is the initial Chunk credit count (currently "1").
const (
	SearchStreamPullMetadataKey      = "search-stream-pull"
	SearchStreamModeMetadataKey      = "search-stream-mode"
	SearchStreamBatchSizeMetadataKey = "search-stream-batch-size"
	SearchStreamPrefillMetadataKey   = "search-stream-prefill"

	SearchStreamModeBatch       = "batch"
	SearchStreamModeStream      = "stream"
	SearchStreamModeProgressive = "stream_progressive"
	SearchStreamModeAnnIter     = "stream_ann_iter"
)

// SearchStreamOverrides carries optional per-request streaming / segmentIterator
// overrides propagated from Proxy to QueryNode over SearchOnViewStream gRPC
// metadata without changing any protobuf definitions.
type SearchStreamOverrides struct {
	Mode         string
	BatchSize    int64
	HasBatchSize bool
	Prefill      bool
	HasPrefill   bool
}

func (o SearchStreamOverrides) Empty() bool {
	return o.Mode == "" && !o.HasBatchSize && !o.HasPrefill
}

type (
	searchStreamPullCreditsCtxKey struct{}
	searchStreamPullGateCtxKey    struct{}
	searchStreamOverridesCtxKey   struct{}
)

// WithSearchStreamOverrides attaches per-request overrides to ctx.
func WithSearchStreamOverrides(ctx context.Context, overrides SearchStreamOverrides) context.Context {
	if overrides.Empty() {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, searchStreamOverridesCtxKey{}, overrides)
}

// SearchStreamOverridesFromContext extracts per-request overrides from ctx.
func SearchStreamOverridesFromContext(ctx context.Context) SearchStreamOverrides {
	if ctx == nil {
		return SearchStreamOverrides{}
	}
	overrides, _ := ctx.Value(searchStreamOverridesCtxKey{}).(SearchStreamOverrides)
	return overrides
}

// IncomingSearchStreamOverrides decodes per-request overrides from incoming
// SearchOnViewStream gRPC metadata.
func IncomingSearchStreamOverrides(ctx context.Context) SearchStreamOverrides {
	if ctx == nil {
		return SearchStreamOverrides{}
	}
	var out SearchStreamOverrides
	if vals := metadata.ValueFromIncomingContext(ctx, SearchStreamModeMetadataKey); len(vals) > 0 {
		switch vals[0] {
		case SearchStreamModeBatch, SearchStreamModeStream, SearchStreamModeProgressive, SearchStreamModeAnnIter:
			out.Mode = vals[0]
		}
	}
	if vals := metadata.ValueFromIncomingContext(ctx, SearchStreamBatchSizeMetadataKey); len(vals) > 0 {
		if v, err := strconv.ParseInt(vals[0], 10, 64); err == nil && v >= -1 {
			out.BatchSize = v
			out.HasBatchSize = true
		}
	}
	if vals := metadata.ValueFromIncomingContext(ctx, SearchStreamPrefillMetadataKey); len(vals) > 0 {
		if v, err := strconv.ParseBool(vals[0]); err == nil {
			out.Prefill = v
			out.HasPrefill = true
		}
	}
	return out
}

// WithSearchStreamPullCredits marks ctx so NewSearchGRPCReduceStream opts the
// outgoing SearchOnViewStream RPC into zero-proto pull pacing.
func WithSearchStreamPullCredits(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, searchStreamPullCreditsCtxKey{}, true)
}

// SearchStreamPullCreditsEnabled reports whether ctx opted into client-side
// SearchOnViewStream pull pacing.
func SearchStreamPullCreditsEnabled(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	enabled, _ := ctx.Value(searchStreamPullCreditsCtxKey{}).(bool)
	return enabled
}

// SearchStreamPullGate paces a server-side bidirectional SearchOnViewStream so
// each Chunk pull waits for an explicit credit before reading from its source.
// A nil gate represents legacy push mode and is a no-op.
type SearchStreamPullGate struct {
	recv    func() (*viewpb.SearchOnViewStreamRequest, error)
	credits int64
}

// NewSearchStreamPullGate inspects incoming gRPC metadata on stream.Context().
// Returns nil when the client did not opt into pull pacing (legacy push mode).
func NewSearchStreamPullGate(stream interface {
	Context() context.Context
	Recv() (*viewpb.SearchOnViewStreamRequest, error)
}) *SearchStreamPullGate {
	if stream == nil {
		return nil
	}
	vals := metadata.ValueFromIncomingContext(stream.Context(), SearchStreamPullMetadataKey)
	if len(vals) == 0 {
		return nil
	}
	initial, err := strconv.ParseInt(vals[0], 10, 64)
	if err != nil || initial <= 0 {
		return nil
	}
	return &SearchStreamPullGate{
		recv:    stream.Recv,
		credits: initial,
	}
}

// Wait consumes one available credit or blocks on stream.Recv() for an empty
// follow-up SearchOnViewStreamRequest doorbell (+1 credit).
func (g *SearchStreamPullGate) Wait() error {
	if g == nil {
		return nil
	}
	if g.credits > 0 {
		g.credits--
		return nil
	}
	_, err := g.recv()
	return err
}

// WithSearchStreamPullGate attaches gate to ctx so downstream stream openers
// know the RPC is pull-paced.
func WithSearchStreamPullGate(ctx context.Context, gate *SearchStreamPullGate) context.Context {
	if gate == nil {
		return ctx
	}
	return context.WithValue(ctx, searchStreamPullGateCtxKey{}, gate)
}

// SearchStreamPullGateEnabled reports whether ctx carries an active server-side
// SearchStreamPullGate.
func SearchStreamPullGateEnabled(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	gate, _ := ctx.Value(searchStreamPullGateCtxKey{}).(*SearchStreamPullGate)
	return gate != nil
}

// grpcReduceStream shares the lifecycle of Query and Search RPCs; constructors
// retain their typed request/response handling and existing error contracts.
type grpcReduceStream[T any] struct {
	recv         func() (T, error)  // Receives and unwraps one operation-specific response.
	sendDoorbell func() error       // Optional zero-proto +1 credit doorbell sent before Recv #2+.
	closeSend    func() error       // Closes the request-scoped RPC's send side.
	cancel       context.CancelFunc // Cancels the RPC and unblocks Recv.
	interruptErr func() error       // Preserves the operation's unimplemented Interrupt error.

	sendMu      sync.Mutex  // Serializes doorbell Send with CloseSend on concurrent Close.
	closeOnce   sync.Once   // Ensures the RPC is closed once.
	closeErr    error       // Result of closing the client send side.
	closed      atomic.Bool // Records Close across concurrent Recv and Close calls.
	receivedOne bool        // Tracks whether Chunk #1 has already been read.
	finished    bool        // Whether the server has returned EOF.
}

// NewQueryGRPCReduceStream opens QueryOnViewStream and sends its initial request.
func NewQueryGRPCReduceStream(ctx context.Context, client viewpb.ViewQueryServiceClient, request *viewpb.QueryOnViewRequest) (ReduceStream[*internalpb.RetrieveResults], error) {
	if client == nil {
		return nil, merr.WrapErrServiceInternalMsg("NewGRPCReduceStream requires a gRPC client")
	}
	if request == nil {
		return nil, merr.WrapErrServiceInternalMsg("NewGRPCReduceStream requires a QueryOnView request")
	}

	streamContext, cancel := context.WithCancel(ctx)
	clientStream, err := client.QueryOnViewStream(streamContext)
	if err != nil {
		cancel()
		return nil, err
	}
	// Send EOF can hide the server status, which must be read by Recv.
	if err := clientStream.Send(&viewpb.QueryOnViewStreamRequest{
		Payload: &viewpb.QueryOnViewStreamRequest_Request{Request: request},
	}); err != nil && !errors.Is(err, io.EOF) {
		cancel()
		_ = clientStream.CloseSend()
		return nil, err
	}

	return &grpcReduceStream[*internalpb.RetrieveResults]{
		recv: func() (*internalpb.RetrieveResults, error) {
			response, err := clientStream.Recv()
			if err != nil {
				return nil, err
			}
			if response == nil {
				return nil, merr.WrapErrServiceInternalMsg("QueryOnViewStream returned a nil response")
			}
			if chunk := response.GetChunk(); chunk != nil {
				return chunk, nil
			}
			if response.GetMetadata() != nil {
				return nil, merr.WrapErrServiceInternalMsg("QueryOnViewStream returned metadata during Recv")
			}
			return nil, merr.WrapErrServiceInternalMsg("QueryOnViewStream returned a response without a payload")
		},
		closeSend: clientStream.CloseSend,
		cancel:    cancel,
		interruptErr: func() error {
			return merr.WrapErrServiceUnimplemented(status.Error(codes.Unimplemented, "gRPC Query ReduceStream Interrupt is not implemented"))
		},
	}, nil
}

// NewSearchGRPCReduceStream opens SearchOnViewStream and sends its initial request.
func NewSearchGRPCReduceStream(ctx context.Context, client viewpb.ViewQueryServiceClient, request *viewpb.SearchOnViewRequest) (ReduceStream[*internalpb.SearchResults], error) {
	if client == nil {
		return nil, merr.WrapErrServiceInternalMsg("NewGRPCReduceStream requires a gRPC client")
	}
	if request == nil {
		return nil, merr.WrapErrServiceInternalMsg("NewGRPCReduceStream requires a SearchOnView request")
	}

	pullCredits := SearchStreamPullCreditsEnabled(ctx)
	overrides := SearchStreamOverridesFromContext(ctx)
	streamContext, cancel := context.WithCancel(ctx)
	if pullCredits {
		streamContext = metadata.AppendToOutgoingContext(streamContext, SearchStreamPullMetadataKey, "1")
	}
	if !overrides.Empty() {
		kv := make([]string, 0, 6)
		if overrides.Mode != "" {
			kv = append(kv, SearchStreamModeMetadataKey, overrides.Mode)
		}
		if overrides.HasBatchSize {
			kv = append(kv, SearchStreamBatchSizeMetadataKey, strconv.FormatInt(overrides.BatchSize, 10))
		}
		if overrides.HasPrefill {
			kv = append(kv, SearchStreamPrefillMetadataKey, strconv.FormatBool(overrides.Prefill))
		}
		streamContext = metadata.AppendToOutgoingContext(streamContext, kv...)
	}
	clientStream, err := client.SearchOnViewStream(streamContext)
	if err != nil {
		cancel()
		return nil, err
	}
	// Send EOF can hide the server status, which must be read by Recv.
	if err := clientStream.Send(&viewpb.SearchOnViewStreamRequest{
		Payload: &viewpb.SearchOnViewStreamRequest_Request{Request: request},
	}); err != nil && !errors.Is(err, io.EOF) {
		cancel()
		_ = clientStream.CloseSend()
		return nil, err
	}

	var sendDoorbell func() error
	if pullCredits {
		sendDoorbell = func() error {
			return clientStream.Send(&viewpb.SearchOnViewStreamRequest{})
		}
	}

	return &grpcReduceStream[*internalpb.SearchResults]{
		recv: func() (*internalpb.SearchResults, error) {
			response, err := clientStream.Recv()
			if err != nil {
				return nil, err
			}
			if response == nil {
				return nil, merr.WrapErrServiceInternalMsg("SearchOnViewStream returned a nil response")
			}
			if chunk := response.GetChunk(); chunk != nil {
				return chunk, nil
			}
			if response.GetMetadata() != nil {
				return nil, merr.WrapErrServiceInternalMsg("SearchOnViewStream returned metadata during Recv")
			}
			return nil, merr.WrapErrServiceInternalMsg("SearchOnViewStream returned response without a payload")
		},
		sendDoorbell: sendDoorbell,
		closeSend:    clientStream.CloseSend,
		cancel:       cancel,
		interruptErr: func() error {
			return merr.WrapErrServiceUnimplemented(status.Error(codes.Unimplemented, "gRPC ReduceStream Interrupt is not implemented"))
		},
	}, nil
}

func (s *grpcReduceStream[T]) Recv() (T, error) {
	var zero T
	if s.finished {
		return zero, io.EOF
	}
	if s.closed.Load() {
		return zero, io.ErrClosedPipe
	}
	if s.receivedOne && s.sendDoorbell != nil {
		s.sendMu.Lock()
		if !s.closed.Load() {
			// Send an empty SearchOnViewStreamRequest doorbell (+1 credit).
			// Ignore send errors (such as io.EOF on an older push-mode server
			// that already finished) so Recv delivers the authoritative result.
			_ = s.sendDoorbell()
		}
		s.sendMu.Unlock()
	}

	chunk, err := s.recv()
	if errors.Is(err, io.EOF) {
		s.finished = true
		return zero, io.EOF
	}
	if err == nil {
		s.receivedOne = true
	}
	return chunk, err
}

func (s *grpcReduceStream[T]) Close() error {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		// Cancel first so any blocked Send/Recv unwinds before sendMu is acquired.
		s.cancel()
		s.sendMu.Lock()
		s.closeErr = s.closeSend()
		s.sendMu.Unlock()
	})
	return s.closeErr
}

func (s *grpcReduceStream[T]) Interrupt() (T, error) {
	var zero T
	return zero, s.interruptErr()
}
