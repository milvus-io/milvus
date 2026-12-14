// Package cchannel manages the immutable binding between the control channel and its PChannel.
package cchannel

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	streamingcatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const key = streamingcatalog.CChannelMetaKey

var local atomic.Pointer[loader]

type loader struct {
	store kv.MetaKv
	done  chan struct{}
	name  string
	err   error
}

// Register starts one loader during node startup. Stop it before closing the MetaKV.
func Register(ctx context.Context, store kv.MetaKv) func() {
	ctx, cancel := context.WithCancel(ctx)
	l := &loader{store: store, done: make(chan struct{})}
	local.Store(l)
	go func() {
		defer close(l.done)
		delay := backoff.NewExponentialBackOff()
		delay.MaxElapsedTime = 0
		delay.MaxInterval = 3 * time.Second
		reader := streamingcatalog.NewCChannelReader(store)
		l.err = backoff.RetryNotify(func() error {
			meta, err := reader.GetCChannel(ctx)
			if err != nil {
				return err
			}
			if meta.GetPchannel() == "" {
				return merr.WrapErrServiceNotReadyMsg("missing control PChannel binding")
			}
			l.name = funcutil.GetControlChannel(meta.Pchannel)
			return nil
		}, backoff.WithContext(delay, ctx), func(err error, _ time.Duration) {
			mlog.RatedWarn(ctx, 10, "waiting for control channel binding", mlog.Err(err))
		})
	}()
	return func() {
		cancel()
		<-l.done
		local.CompareAndSwap(l, nil)
	}
}

// Get waits for this node's loader. Canceling a waiter leaves the loader running.
func Get(ctx context.Context) (string, error) {
	l := local.Load()
	if l == nil {
		return "", merr.WrapErrServiceNotReadyMsg("control channel loader is not registered")
	}
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-l.done:
		return l.name, l.err
	}
}

// Initialize binds the first candidate if the cluster has no control PChannel yet.
// Only the active coordinator initializes the key and repairs its historical trailing slash.
func Initialize(ctx context.Context, incoming ...string) (*streamingpb.CChannelMeta, error) {
	l := local.Load()
	if l == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("control channel loader is not registered")
	}
	store := l.store
	legacy, err := store.Load(ctx, key+"/")
	if err == nil {
		meta, err := load(ctx, store)
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			if meta, err = decode(legacy); err == nil {
				meta, err = create(ctx, store, meta)
			}
		}
		if err != nil {
			return nil, err
		}
		return meta, store.Remove(ctx, key+"/")
	}
	if !errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil, err
	}
	if len(incoming) == 0 || incoming[0] == "" {
		return load(ctx, store)
	}
	return create(ctx, store, &streamingpb.CChannelMeta{Pchannel: incoming[0]})
}

func create(ctx context.Context, store kv.MetaKv, candidate *streamingpb.CChannelMeta) (*streamingpb.CChannelMeta, error) {
	data, err := proto.Marshal(candidate)
	if err != nil {
		return nil, err
	}
	created, err := store.CompareVersionAndSwap(ctx, key, 0, string(data))
	if err != nil {
		return nil, err
	}
	if created {
		return candidate, nil
	}
	return load(ctx, store)
}

func load(ctx context.Context, store kv.MetaKv) (*streamingpb.CChannelMeta, error) {
	data, err := store.Load(ctx, key)
	if err != nil {
		return nil, err
	}
	return decode(data)
}

func decode(data string) (*streamingpb.CChannelMeta, error) {
	var meta streamingpb.CChannelMeta
	if err := proto.Unmarshal([]byte(data), &meta); err != nil {
		return nil, merr.Wrap(err, "decode control channel binding")
	}
	if meta.Pchannel == "" {
		return nil, merr.WrapErrDataIntegrityMsg("empty control PChannel binding")
	}
	return &meta, nil
}
