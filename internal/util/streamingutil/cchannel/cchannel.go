// Package cchannel manages the immutable binding between the control channel and its PChannel.
package cchannel

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"

	"github.com/milvus-io/milvus/internal/metastore"
	streamingcatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var local atomic.Pointer[loader]

type loader struct {
	done chan struct{}
	name string
	err  error
}

// Register starts the process-local catalog loader and returns its shutdown function.
func Register(ctx context.Context) func() {
	ctx, cancel := context.WithCancel(ctx)
	l := &loader{done: make(chan struct{})}
	local.Store(l)
	go func() {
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
			if reader == nil {
				store, close, err := kvfactory.OpenMetaKV()
				if err != nil {
					return err
				}
				closeStore = close
				reader = streamingcatalog.NewCChannelReader(store)
			}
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
