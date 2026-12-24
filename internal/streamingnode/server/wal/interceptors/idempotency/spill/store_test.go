package spill

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func record(key string, tt uint64) *idempotencyview.Record {
	return &idempotencyview.Record{
		IdempotencyKey: key, SourceTimeTick: tt,
		SourceMessageID: &commonpb.MessageID{Id: "10"}, LastConfirmedMessageID: &commonpb.MessageID{Id: "7"},
		InsertResult: &messagespb.IdempotentInsertResult{RowOffsets: []uint32{3, 19}, Ids: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"a", strings.Repeat("z", 1024)}}}}},
	}
}

func TestSpillRoundTripAndIsolation(t *testing.T) {
	root := t.TempDir()
	pool := &Pool{}
	ch := types.PChannelInfo{Name: "p\x00", Term: 2}
	old, err := pool.Open(root, ch)
	require.NoError(t, err)
	next, err := pool.Open(root, ch)
	require.NoError(t, err)
	defer func() { require.NoError(t, next.Close()) }()
	require.Same(t, old.db, next.db)
	vc, key := "a\x00b", "k\x00"
	r := record(key, 10)
	require.NoError(t, old.Put(vc, Pack(r)))
	got, err := old.Get(vc, key, 9)
	require.NoError(t, err)
	require.Equal(t, r.SourceTimeTick, got.SourceTimeTick)
	require.True(t, proto.Equal(r.SourceMessageID, got.Id))
	require.True(t, proto.Equal(r.LastConfirmedMessageID, got.LastConfirmedId))
	expanded, err := got.Expand()
	require.NoError(t, err)
	require.True(t, proto.Equal(r.InsertResult, expanded.InsertResult))
	got, err = old.Get(vc, key, 10)
	require.NoError(t, err)
	require.Nil(t, got)
	got, err = old.Get("a", "\x00bk\x00", 0)
	require.NoError(t, err)
	require.Nil(t, got)
	require.False(t, next.MayContain(vc))
	r = record(key, 20)
	require.NoError(t, next.Put(vc, Pack(r)))
	require.NoError(t, old.Close())
	got, err = next.Get(vc, key, 0)
	require.NoError(t, err)
	require.EqualValues(t, 20, got.SourceTimeTick)

	// A valid timestamp whose paired response is unreadable must fail closed.
	require.NoError(t, next.db.Delete(next.key(result, vc, key), pebble.NoSync))
	_, err = next.Get(vc, key, 0)
	require.ErrorContains(t, err, "missing idempotency spill result")
}

func TestSweepSurvivesKeyReuseBetweenBatches(t *testing.T) {
	s, err := new(Pool).Open(t.TempDir(), types.PChannelInfo{Name: "p"})
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	for _, key := range []string{"a", "b", "c"} {
		require.NoError(t, s.Put("v", Pack(record(key, 1))))
	}
	more, err := s.Sweep(1, 1)
	require.NoError(t, err)
	require.True(t, more)
	require.True(t, s.MayContain("v"))
	require.NoError(t, s.Put("v", Pack(record("b", 2))))
	for more {
		more, err = s.Sweep(1, 1)
		require.NoError(t, err)
	}
	got, err := s.Get("v", "b", 1)
	require.NoError(t, err)
	require.EqualValues(t, 2, got.SourceTimeTick)
	got, err = s.Get("v", "a", 0)
	require.NoError(t, err)
	require.Nil(t, got)
	require.NoError(t, s.Forget("v", "b"))
	require.False(t, s.MayContain("v"))
	for _, key := range []string{"a", "b", "c"} {
		_, _, err = s.db.Get(s.key(result, "v", key))
		require.ErrorIs(t, err, pebble.ErrNotFound)
	}
}

func TestRestartWithStaleSameTermSST(t *testing.T) {
	root := t.TempDir()
	ch := types.PChannelInfo{Name: "p", Term: 1}
	old, err := new(Pool).Open(root, ch)
	require.NoError(t, err)
	dir := old.db.dir
	require.NoError(t, old.Close())
	require.NoDirExists(t, dir)
	// Leave a real SST on the volume as a killed process would.
	abandoned, err := pebble.Open(dir, &pebble.Options{DisableWAL: true})
	require.NoError(t, err)
	require.NoError(t, abandoned.Set(old.key(meta, "v", "stale"), binary.BigEndian.AppendUint64(nil, 12), pebble.NoSync))
	require.NoError(t, abandoned.Flush())
	require.NoError(t, abandoned.Close())
	ssts, err := filepath.Glob(filepath.Join(dir, "*.sst"))
	require.NoError(t, err)
	require.NotEmpty(t, ssts)
	fresh, err := new(Pool).Open(root, ch)
	require.NoError(t, err)
	defer func() { require.NoError(t, fresh.Close()) }()
	for _, sst := range ssts {
		require.NoFileExists(t, sst)
	}
	require.Equal(t, old.prefix, fresh.prefix)
	require.NoError(t, fresh.Put("v", Pack(record("current", 20))))
	got, err := fresh.Get("v", "stale", 0)
	require.NoError(t, err)
	require.Nil(t, got)
	// A second independent owner cannot clear ranges in a locked directory.
	_, err = new(Pool).Open(root, ch)
	require.Error(t, err)
	invalidRoot := filepath.Join(root, "file")
	require.NoError(t, os.WriteFile(invalidRoot, nil, 0o600))
	_, err = new(Pool).Open(invalidRoot, ch)
	require.Error(t, err)
}

func TestSpillPreservesUnownedDirectories(t *testing.T) {
	root := t.TempDir()
	base := filepath.Join(root, common.IdempotencySpillRootPath)
	dir := filepath.Join(base, "101", "db")
	require.NoError(t, os.MkdirAll(dir, 0o750))
	_, err := openDatabase(root, 101, &pebble.Options{})
	require.Error(t, err)
	require.NoFileExists(t, filepath.Join(base, "101", "LOCK"))
	require.NoError(t, os.Symlink(filepath.Dir(dir), filepath.Join(base, "102")))
	_, err = openDatabase(root, 102, &pebble.Options{})
	require.Error(t, err)
	other, err := openDatabase(root, 103, &pebble.Options{})
	require.NoError(t, err)
	require.NoError(t, other.Close())
	require.DirExists(t, dir)
}

func TestNodeSpillDirectoryOwnership(t *testing.T) {
	root := t.TempDir()
	first, err := openDatabase(root, 101, &pebble.Options{})
	require.NoError(t, err)
	defer func() { require.NoError(t, first.Close()) }()
	require.Equal(t, filepath.Join(root, common.IdempotencySpillRootPath, "101", "db"), first.dir)
	require.NoError(t, first.Set([]byte("live"), []byte("value"), pebble.NoSync))
	require.NoError(t, first.Flush())

	second, err := openDatabase(root, 102, &pebble.Options{})
	require.NoError(t, err)
	require.NotEqual(t, first.dir, second.dir)
	require.NoError(t, second.Close())
	require.NoDirExists(t, second.dir)
	// Simulate a leftover database belonging to a previous node ID.
	stale, err := pebble.Open(second.dir, &pebble.Options{})
	require.NoError(t, err)
	require.NoError(t, stale.Close())
	third, err := openDatabase(root, 103, &pebble.Options{})
	require.NoError(t, err)
	require.NoError(t, third.Close())
	require.NoDirExists(t, second.dir)
	ssts, err := filepath.Glob(filepath.Join(first.dir, "*.sst"))
	require.NoError(t, err)
	require.NotEmpty(t, ssts)
	value, closer, err := first.Get([]byte("live"))
	require.NoError(t, err)
	require.Equal(t, "value", string(value))
	require.NoError(t, closer.Close())
}

// Hold the first SST creation until the foreground writer has entered a
// memtable stall, then keep failing flushes until the test repairs the disk.
type stalledSSTFS struct {
	vfs.FS
	resume chan struct{}
	broken atomic.Bool
}

func (fs *stalledSSTFS) Create(name string) (vfs.File, error) {
	if strings.HasSuffix(name, ".sst") {
		<-fs.resume
		if fs.broken.Load() {
			return nil, syscall.EIO
		}
	}
	return fs.FS.Create(name)
}

func TestFlushFailureReleasesSharedWriters(t *testing.T) {
	for _, broken := range []bool{false, true} {
		t.Run(map[bool]string{false: "slow", true: "failed"}[broken], func(t *testing.T) {
			root := t.TempDir()
			fs := &stalledSSTFS{FS: vfs.Default, resume: make(chan struct{})}
			resume := sync.OnceFunc(func() { close(fs.resume) })
			defer resume()
			defer fs.broken.Store(false)
			stalled := make(chan struct{})
			stall := sync.OnceFunc(func() { close(stalled) })
			db, err := openDatabase(root, 42, &pebble.Options{
				FS: fs, MemTableSize: 128 << 10,
				EventListener: &pebble.EventListener{
					WriteStallBegin: func(pebble.WriteStallBeginInfo) { stall() },
				},
			})
			require.NoError(t, err)
			pool := &Pool{db: db}
			first, err := pool.Open(root, types.PChannelInfo{Name: "first"})
			require.NoError(t, err)
			second, err := pool.Open(root, types.PChannelInfo{Name: "second"})
			require.NoError(t, err)
			idle, err := pool.Open(root, types.PChannelInfo{Name: "idle"})
			require.NoError(t, err)

			writes := make(chan error, 2)
			go func() {
				r := Pack(record("k", 1))
				r.Id.Id = strings.Repeat("a", 8192)
				for i := range 128 {
					r.IdempotencyKey = strconv.Itoa(i)
					if err := first.Put("v", r); err != nil {
						writes <- err
						return
					}
				}
				writes <- nil
			}()
			select {
			case <-stalled:
			case <-time.After(10 * time.Second):
				t.Fatal("foreground commit did not reach the memtable stall")
			}
			require.NoError(t, first.Err())
			go func() { writes <- second.Put("v", Pack(record("second", 1))) }()
			fs.broken.Store(broken)
			resume()
			checkResult := func(results <-chan error) {
				t.Helper()
				select {
				case err := <-results:
					if broken {
						require.ErrorIs(t, err, syscall.EIO)
					} else {
						require.NoError(t, err)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("operation still blocked after flush notification")
				}
			}
			checkResult(writes)
			checkResult(writes)
			if broken {
				require.ErrorIs(t, idle.Err(), syscall.EIO)
				_, err := pool.Open(root, types.PChannelInfo{Name: "late"})
				require.ErrorIs(t, err, syscall.EIO)
				_, err = second.Get("v", "missing", 0)
				require.ErrorIs(t, err, syscall.EIO)
			}
			done := make(chan error, 3)
			go func() {
				done <- idle.Close()
				done <- second.Close()
				done <- first.Close()
			}()
			for range 3 {
				checkResult(done)
			}
			if broken {
				// Pebble's commit is still blocked. A new owner cannot remove its files.
				_, err := openDatabase(root, 42, &pebble.Options{})
				require.Error(t, err)
				fs.broken.Store(false)
				select {
				case err := <-db.closed:
					require.NoError(t, err)
				case <-time.After(10 * time.Second):
					t.Fatal("database did not close after disk recovery")
				}
			}
			reopened, err := openDatabase(root, 42, &pebble.Options{})
			require.NoError(t, err)
			require.NoError(t, reopened.Close())
		})
	}
}

func TestCachedResultRoundTrip(t *testing.T) {
	s, err := new(Pool).Open(t.TempDir(), types.PChannelInfo{Name: "p"})
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()

	intIDs := func(values ...int64) *schemapb.IDs {
		return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: values}}}
	}
	compressible := record("large", 10).InsertResult
	compressible.ProtoReflect().SetUnknown([]byte{0x78, 0x01})
	compressible.Ids.GetStrId().ProtoReflect().SetUnknown([]byte{0x78, 0x02})
	for _, tc := range []struct {
		name       string
		result     *messagespb.IdempotentInsertResult
		compressed bool
	}{
		{"absent", nil, false},
		{"present empty", &messagespb.IdempotentInsertResult{}, false},
		{"empty integer IDs", &messagespb.IdempotentInsertResult{Ids: intIDs()}, false},
		{"reordered PKs and offsets", &messagespb.IdempotentInsertResult{Ids: intIDs(7, 3, 7), RowOffsets: []uint32{2, 0, 2}}, false},
		{"compressible strings and unknown fields", compressible, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := record(tc.name, 23)
			src.InsertResult = tc.result
			want := proto.Clone(tc.result)
			cached := Pack(src)
			require.Equal(t, tc.compressed, len(cached.GetSnappyInsertResult()) > 0)
			hot, err := cached.Expand()
			require.NoError(t, err)
			require.True(t, proto.Equal(want, hot.InsertResult))
			require.NoError(t, s.Put("vc", cached))
			cold, err := s.Get("vc", tc.name, 22)
			require.NoError(t, err)
			got, err := cold.Expand()
			require.NoError(t, err)
			require.True(t, proto.Equal(want, got.InsertResult))
			require.True(t, proto.Equal(src.SourceMessageID, got.SourceMessageID))
			require.True(t, proto.Equal(src.LastConfirmedMessageID, got.LastConfirmedMessageID))
			require.Equal(t, src.SourceTimeTick, got.SourceTimeTick)
			require.True(t, proto.Equal(want, src.InsertResult))
		})
	}
}

func TestPackKeepsOversizedOrUnserializableResults(t *testing.T) {
	src := record("k", 10)
	ids := src.InsertResult.Ids.GetStrId()
	value := strings.Repeat("p", 1024)
	ids.Data = make([]string, maxSnappyResultSize/len(value))
	for i := range ids.Data {
		ids.Data[i] = value
	}
	require.Greater(t, proto.Size(src.InsertResult), maxSnappyResultSize)
	require.Same(t, src.InsertResult, Pack(src).GetInsertResult())

	ids.Data = []string{string([]byte{0xff})}
	cached := Pack(src)
	require.Same(t, src.InsertResult, cached.GetInsertResult())
	s, err := new(Pool).Open(t.TempDir(), types.PChannelInfo{Name: "p"})
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	require.Error(t, s.Put("vc", cached))
	got, err := s.Get("vc", src.IdempotencyKey, 0)
	require.NoError(t, err)
	require.Nil(t, got)
}

func TestCorruptSpillBlockFailsClosed(t *testing.T) {
	s, err := new(Pool).Open(t.TempDir(), types.PChannelInfo{Name: "p"})
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	r := Pack(record("k", 10))
	for _, block := range [][]byte{
		{}, {0x80}, {10, 0xff}, binary.AppendUvarint(nil, maxSnappyResultSize+1), snappy.Encode(nil, []byte{0xff}),
	} {
		r.Result = &streamingpb.CachedIdempotencyResult_SnappyInsertResult{SnappyInsertResult: block}
		require.NoError(t, s.Put("v", r))
		got, err := s.Get("v", "k", 0)
		require.NoError(t, err)
		_, err = got.Expand()
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
}
