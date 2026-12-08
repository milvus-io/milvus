// Package cchannel manages the immutable binding between the control channel and its PChannel.
package cchannel

import (
	"context"
	"time"

	"github.com/cenkalti/backoff/v4"

	"github.com/milvus-io/milvus/internal/metastore"
	streamingcatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Loader resolves and caches the control channel for one WAL accessor.
type Loader struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	name   string
	err    error
}

// NewLoader starts loading the control channel binding in the background.
func NewLoader(ctx context.Context) *Loader {
	ctx, cancel := context.WithCancel(ctx)
	l := &Loader{ctx: ctx, cancel: cancel, done: make(chan struct{})}
	go l.load()
	return l
}

func (l *Loader) load() {
	defer close(l.done)
	delay := backoff.NewExponentialBackOff()
	delay.MaxElapsedTime = 0
	delay.MaxInterval = 3 * time.Second
	var reader metastore.CChannelReader
	var closeStore func()
	defer func() {
		if closeStore != nil {
			closeStore()
		}
	}()
	l.err = backoff.RetryNotify(func() error {
		if err := l.ctx.Err(); err != nil {
			return err
		}
		if reader == nil {
			store, close, err := kvfactory.OpenMetaKV()
			if err != nil {
				return err
			}
			closeStore = close
			reader = streamingcatalog.NewCChannelReader(store)
		}
		meta, err := reader.GetCChannel(l.ctx)
		if err != nil {
			return err
		}
		if meta.GetPchannel() == "" {
			return merr.WrapErrServiceNotReadyMsg("missing control PChannel binding")
		}
		l.name = funcutil.GetControlChannel(meta.Pchannel)
		return nil
	}, backoff.WithContext(delay, l.ctx), func(err error, _ time.Duration) {
		mlog.RatedWarn(l.ctx, 10, "waiting for control channel binding", mlog.Err(err))
	})
}

// Close releases waiters immediately. The worker closes its own store when
// any in-flight backend call returns.
func (l *Loader) Close() {
	l.cancel()
}

// Get waits for the binding or cancellation of either the caller or the loader.
func (l *Loader) Get(ctx context.Context) (string, error) {
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-l.ctx.Done():
		return "", l.ctx.Err()
	case <-l.done:
		if err := l.ctx.Err(); err != nil {
			return "", err
		}
		return l.name, l.err
	}
}
