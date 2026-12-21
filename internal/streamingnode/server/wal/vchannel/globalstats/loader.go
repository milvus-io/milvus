package globalstats

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

type fileLoadLimiter struct {
	*syncutil.Semaphore // Actual I/O can outlive the last caller.
	workers             *syncutil.Semaphore
}

func (l *fileLoadLimiter) SetCapacity(n int) {
	l.Semaphore.SetCapacity(n)
	l.workers.SetCapacity(n)
}

var getFileLoadLimiter = sync.OnceValue(func() *fileLoadLimiter {
	params := paramtable.Get()
	limiter := &fileLoadLimiter{Semaphore: syncutil.NewSemaphore(1), workers: syncutil.NewSemaphore(1)}
	var resizeMu sync.Mutex
	resize := func(_ *config.Event) {
		resizeMu.Lock()
		defer resizeMu.Unlock()
		limiter.SetCapacity(fileLoadConcurrency(
			hardware.GetCPUNum(),
			params.QueryViewCfg.GlobalStatsLoadConcurrencyRatio.GetAsFloat(),
		))
	}
	params.Watch(params.QueryViewCfg.GlobalStatsLoadConcurrencyRatio.Key,
		config.NewHandler("sn.global-stats.load", resize))
	resize(nil)
	return limiter
})

func fileLoadConcurrency(cpu int, ratio float64) int {
	if cpu <= 0 || ratio <= 0 {
		return 1
	}
	return max(1, int(float64(cpu)*ratio))
}

// Charge only the actual read and decode. A canceled waiter may leave before the I/O exits.
func (m *Manager) loadFile(ctx context.Context, path string) (storage.BM25StatsReader, error) {
	return ReadFile(ctx, func() (storage.BM25StatsReader, error) { return m.read(ctx, path) })
}

// ReadFile shares the process I/O budget between manifests and statistics files.
func ReadFile[T any](ctx context.Context, read func() (T, error)) (T, error) {
	var zero T
	limiter := getFileLoadLimiter()
	if err := limiter.Acquire(ctx); err != nil {
		return zero, err
	}
	defer limiter.Release()
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return read()
}

// Pin each contribution before dispatch. On failure the caller releases the whole batch.
func (m *Manager) pinObject(path string, subtract bool) contribution {
	m.mu.Lock()
	obj := m.objects[path]
	if obj == nil {
		obj = &object{path: path}
		m.objects[path] = obj
	}
	obj.refs++
	m.mu.Unlock()
	return contribution{object: obj, subtract: subtract}
}

func (m *Manager) loadObjects(ctx context.Context, files []contribution) error {
	// Versions usually share most files. Schedule only cache misses.
	var pending []*object
	m.mu.Lock()
	for _, file := range files {
		if file.object.stats == nil {
			pending = append(pending, file.object)
		}
	}
	m.mu.Unlock()
	return LoadBatch(ctx, len(pending), func(ctx context.Context, i int) error {
		return m.loadObject(ctx, pending[i])
	})
}

// LoadBatch schedules independent reads and waits for all workers, including on failure.
func LoadBatch(ctx context.Context, count int, load func(context.Context, int) error) error {
	switch count {
	case 0:
		return ctx.Err()
	case 1:
		return load(ctx, 0)
	}
	// Share extra workers across all batches. A busy process falls back to the caller.
	workers := getFileLoadLimiter().workers
	readCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	// Workers keep draining the batch even if the caller is busy with a slow file.
	var cursor atomic.Uint64
	next := func() int { return int(cursor.Add(1) - 1) }
	run := func(i int) {
		if err := load(readCtx, i); err != nil {
			cancel(err)
		}
	}
	var wg sync.WaitGroup
	for i := next(); i < count && readCtx.Err() == nil; i = next() {
		if !workers.TryAcquire() {
			run(i)
			continue
		}
		wg.Go(func() {
			defer workers.Release()
			for j := i; j < count && readCtx.Err() == nil; j = next() {
				run(j)
			}
		})
	}
	wg.Wait()
	return context.Cause(readCtx)
}

func (m *Manager) loadObject(ctx context.Context, obj *object) error {
	_, err := m.reads.Do(ctx, obj.path, func(ctx context.Context) (*object, error) {
		// Another read may have completed between the cache lookup and Do.
		m.mu.Lock()
		ready := obj.stats != nil
		m.mu.Unlock()
		if ready {
			return obj, nil
		}
		stats, err := m.loadFile(ctx, obj.path)
		if err != nil {
			return nil, merr.Wrapf(err, "load Global stats object %s", obj.path)
		}
		if stats == nil {
			return nil, merr.WrapErrDataIntegrityMsg("Global stats reader returned no data")
		}
		m.mu.Lock()
		if err = ctx.Err(); err == nil {
			obj.stats = stats
		}
		m.mu.Unlock()
		return obj, err
	})
	return err
}
