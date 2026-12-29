package vchannel

import (
	"context"
	"fmt"
	"io"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"weak"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	sncatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

// Each op measures one capture or one read-schema binding.
// Use -benchtime=128x (or a multiple) to visit all targets equally often.
// Concurrent ns/op reflects throughput, including the wave launch and join.
func BenchmarkReplicaCapture(b *testing.B) {
	for _, path := range []string{"full", "readSchema"} {
		for _, width := range []int{1, 16} {
			b.Run(fmt.Sprintf("%s/VC%d/concurrent%d", path, captureVCCount, width), func(b *testing.B) {
				f := newCaptureFixture(b)
				run := f.fullCapture(b)
				if path == "readSchema" {
					run = f.readSchema(b)
				}
				// Initial module attachment itself captures a view. Count only the
				// subsequent per-binding reads, including any over-read of adjacent keys.
				f.resetReads()
				b.ReportAllocs()
				b.ResetTimer()
				for start := 0; start < b.N; start += width {
					if width == 1 {
						run(start % captureVCCount)
						continue
					}
					gate := make(chan struct{})
					var wg sync.WaitGroup
					for i := start; i < min(start+width, b.N); i++ {
						wg.Go(func() {
							<-gate
							run(i % captureVCCount)
						})
					}
					close(gate)
					wg.Wait()
				}
				b.StopTimer()
				f.full.report(b, "vc")
				f.target.report(b, "single-vc")
				f.segments.report(b, "segment")
				f.summary.report(b, "manifest")
				if path == "full" {
					f.reportRuntimeRetention(b)
				}
			})
		}
	}
}

func (f *captureFixture) fullCapture(b *testing.B) func(int) {
	ctx := b.Context()
	return func(i int) {
		meta := f.targets[i]
		var view walview.VChannelWALView
		if err := f.q.capture(ctx, meta, func(v walview.VChannelWALView) { view = v }); err != nil {
			b.Error(err)
			return
		}
		s := view.SegmentSnapshot
		if view.VChannel != meta.Vchannel || view.CollectionID != meta.CollectionId || view.Schema.GetVersion() != meta.SchemaVersion ||
			len(s.Segments) != 4 || len(s.FlushedSegments) != 4 || view.TransformLogStream == nil {
			b.Errorf("incomplete capture for %s", meta.Vchannel)
		}
		for _, segment := range s.Segments {
			if segment.Assignment.GetVchannel() != meta.Vchannel || segment.Schema.GetVersion() != meta.SchemaVersion {
				b.Errorf("wrong assignment or encoding schema for %s", meta.Vchannel)
			}
		}
	}
}

// Stop after Prepare has verified the requested schema, before native
// collection creation. A capture failure never reaches this provider.
type captureLoadInfo struct {
	b    *testing.B
	meta *viewpb.QueryViewMeta
}

func (p captureLoadInfo) QueryViewLoadInfo(_ context.Context, id int64, version uint64) (queryresource.QueryViewLoadInfo, error) {
	if id != p.meta.CollectionId || version != p.meta.LoadInfoVersion {
		p.b.Errorf("unexpected identity for %s: collection %d load version %d", p.meta.Vchannel, id, version)
	}
	return queryresource.QueryViewLoadInfo{}, io.EOF
}

func (f *captureFixture) readSchema(b *testing.B) func(int) {
	ctx := b.Context()
	var binders [captureVCCount]queryresource.QueryViewResourceModule
	for i, meta := range f.targets {
		module, err := queryresource.NewReadSchemaModuleBuilder().NewRuntime()
		require.NoError(b, err)
		b.Cleanup(module.Close)
		var view walview.VChannelWALView
		require.NoError(b, f.q.capture(ctx, meta, func(v walview.VChannelWALView) { view = v }))
		require.NoError(b, module.Prepare(ctx, view))
		binders[i] = module.(queryresource.QueryViewResourceModule)
	}
	return func(i int) {
		meta := f.targets[i]
		binding := binders[i].BindView(meta)
		defer binding.Release()
		if err := binding.Prepare(ctx, captureLoadInfo{b: b, meta: meta}); err != io.EOF {
			b.Errorf("binding %s did not stop at load info: %v", meta.Vchannel, err)
		}
	}
}

const (
	captureVCCount = 128
	captureChannel = "by-dev-rootcoord-dml_0"
	captureRoot    = sncatalog.MetaPrefix + "/" + sncatalog.DirectoryWAL + "/" + captureChannel + "/"
	captureVC      = captureRoot + sncatalog.DirectoryVChannel + "/"
	captureSegment = captureRoot + sncatalog.DirectorySegmentAssign + "/"
)

type captureReads struct {
	calls, bytes atomic.Int64
}

func (r *captureReads) record(size int) {
	r.calls.Add(1)
	r.bytes.Add(int64(size))
}

func (r *captureReads) report(b *testing.B, name string) {
	b.ReportMetric(float64(r.calls.Load())/float64(b.N), name+"-reads/op")
	b.ReportMetric(float64(r.bytes.Load())/float64(b.N), name+"-bytes/op")
}

type captureRow struct{ key, value string }

// Only the backing KV is synthetic. The real catalog decodes the returned
// protobufs. Count value bytes before catalog-side filtering.
type captureKV struct {
	kv.MetaKv
	rows                   []captureRow
	full, target, segments captureReads
}

func (k *captureKV) add(b *testing.B, key string, m proto.Message) {
	data, err := proto.Marshal(m)
	require.NoError(b, err)
	k.rows = append(k.rows, captureRow{key, string(data)})
}

func (k *captureKV) LoadWithPrefix(_ context.Context, prefix string) ([]string, []string, error) {
	start := sort.Search(len(k.rows), func(i int) bool { return k.rows[i].key >= prefix })
	end := start
	for end < len(k.rows) && strings.HasPrefix(k.rows[end].key, prefix) {
		end++
	}
	keys, values := make([]string, end-start), make([]string, end-start)
	size := 0
	for i, row := range k.rows[start:end] {
		keys[i], values[i] = strings.Clone(row.key), strings.Clone(row.value)
		size += len(row.value)
	}
	switch prefix {
	case captureVC:
		k.full.record(size)
	case captureSegment:
		k.segments.record(size)
	default:
		if !strings.HasPrefix(prefix, captureVC) {
			return nil, nil, merr.WrapErrServiceInternalMsg("unexpected benchmark prefix %s", prefix)
		}
		k.target.record(size)
	}
	return keys, values, nil
}

type captureChunks struct {
	storage.ChunkManager
	manifest string
	summary  captureReads
}

func (c *captureChunks) Read(ctx context.Context, key string) ([]byte, error) {
	data, err := c.ChunkManager.Read(ctx, key)
	if key == c.manifest && err == nil {
		c.summary.record(len(data))
	}
	return data, err
}

type captureFixture struct {
	*captureKV
	*captureChunks
	q       *ReplicaQueries
	targets []*viewpb.QueryViewMeta
}

func (f *captureFixture) resetReads() {
	for _, r := range []*captureReads{&f.full, &f.target, &f.segments, &f.summary} {
		r.calls.Store(0)
		r.bytes.Store(0)
	}
}

func newCaptureFixture(b *testing.B) *captureFixture {
	const floor = 1000
	f := &captureFixture{captureKV: &captureKV{}, captureChunks: &captureChunks{
		ChunkManager: storage.NewLocalChunkManager(objectstorage.RootPath(b.TempDir())),
	}}
	sections := make(map[string]*walsummary.ChunkSections)
	var tail []message.ImmutableMessage
	for id := int64(1); id <= captureVCCount; id++ {
		name := funcutil.GetVirtualChannel(captureChannel, id, 0)
		// Exercise a prefix collision even though production names usually differ before the shard suffix.
		if id == 1 || id == 10 {
			name = fmt.Sprintf("v%d", id)
		}
		f.addCatalogRows(b, id, name)
		f.targets = append(f.targets, &viewpb.QueryViewMeta{
			CollectionId: id, Vchannel: name, SchemaVersion: 1, LoadInfoVersion: uint64(id),
			Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 2}},
		})
		keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{id}}}}
		sections[name] = &walsummary.ChunkSections{Transform: []*streamingpb.TransformLogEntry{{
			TimeTick: 100 + uint64(id),
			Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
				Blocks: []*streamingpb.TransformDeleteBlock{{PartitionId: id * 10, PrimaryKeys: keys}},
			}},
		}}}
		tick := floor + uint64(id)
		msg := message.NewDeleteMessageBuilderV1().WithVChannel(name).
			WithHeader(&message.DeleteMessageHeader{CollectionId: id, Rows: 1}).
			WithBody(&msgpb.DeleteRequest{
				Base:         &commonpb.MsgBase{MsgType: commonpb.MsgType_Delete},
				CollectionID: id, PartitionID: id * 10, PrimaryKeys: keys, Timestamps: []uint64{tick},
			}).
			MustBuildMutable().WithTimeTick(tick).
			WithLastConfirmed(walimplstest.NewTestMessageID(id)).
			IntoImmutableMessage(walimplstest.NewTestMessageID(id + 1))
		tail = append(tail, msg)
	}

	cm := f.captureChunks
	store := walsummary.NewStore(cm, captureChannel, 1)
	footer, size, err := store.WriteChunk(b.Context(), 0, sections, walsummary.TimeTickRange{Start: 1, End: floor})
	require.NoError(b, err)
	require.Len(b, footer.GetChunks(), captureVCCount)
	require.NoError(b, store.WriteManifest(b.Context(), &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{Term: 1, StartTimeTick: 1, EndTimeTick: floor},
		Chunks:   []*streamingpb.PChannelSummaryChunkIndexEntry{{Term: 1, StartTimeTick: 1, EndTimetick: floor, ObjectSize: size, Vchannels: footer.GetChunks()}},
	}))
	cm.manifest = store.ManifestKey()
	slices.SortFunc(f.rows, func(a, b captureRow) int { return strings.Compare(a.key, b.key) })
	catalog := sncatalog.NewCataLog(f.captureKV)
	if previous := resource.Resource(); previous != nil {
		restoreCatalog, restoreChunks := previous.StreamingNodeCatalog(), previous.ChunkManager()
		resource.Apply(resource.OptStreamingNodeCatalog(catalog), resource.OptChunkManager(cm))
		b.Cleanup(func() {
			resource.Apply(resource.OptStreamingNodeCatalog(restoreCatalog), resource.OptChunkManager(restoreChunks))
		})
	} else {
		resource.Init(resource.OptMixCoordClient(syncutil.NewFuture[types.MixCoordClient]()), resource.OptStreamingNodeCatalog(catalog), resource.OptChunkManager(cm))
		b.Cleanup(func() {
			resource.Release()
			resource.Apply(resource.OptStreamingNodeCatalog(nil), resource.OptChunkManager(nil))
		})
	}
	buffer := replica.NewBuffer(floor)
	buffer.Observe(tail, floor+captureVCCount)
	f.q = NewReplicaQueries(b.Context(), captureChannel, buffer, floor+captureVCCount)
	b.Cleanup(f.q.Close)
	return f
}

func (f *captureFixture) addCatalogRows(b *testing.B, id int64, name string) {
	info := &streamingpb.CollectionInfoOfVChannel{CollectionId: id}
	for i := int64(0); i < 4; i++ {
		partition := id*10 + i
		info.Partitions = append(info.Partitions, &streamingpb.PartitionInfoOfVChannel{
			PartitionId: partition, State: streamingpb.PartitionState_PARTITION_STATE_NORMAL,
		})
		for j := int64(0); j < 2; j++ {
			sid := partition*10 + j
			s := &streamingpb.SegmentAssignmentMeta{
				CollectionId: id, PartitionId: partition, Vchannel: name, SegmentId: sid, SchemaVersion: int32(j),
				State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
				CheckpointTimeTick: 60, StorageVersion: 3,
				Stat: &streamingpb.SegmentAssignmentStat{
					Level: datapb.SegmentLevel_L1, CreateSegmentTimeTick: 15 + uint64(j)*20,
					ModifiedRows: 4096, ModifiedBinarySize: 16 << 20,
				},
				PersistedStorage: &streamingpb.L1SegmentPersistedStorage{
					Storage: &streamingpb.L1SegmentPersistedStorage_V3{
						V3: &streamingpb.L1SegmentPersistedStorageV3{ManifestPath: fmt.Sprintf("segments/%d/%d/%d/manifest", id, partition, sid)},
					},
				},
			}
			if j == 0 {
				s.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED
				s.SealedAtDataVersion = &viewpb.DataVersion{StreamingVersion: 2}
			}
			f.add(b, fmt.Sprintf("%s%d", captureSegment, sid), s)
		}
	}
	f.add(b, captureVC+name, &streamingpb.VChannelMeta{
		Vchannel: name, State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, CheckpointTimeTick: 50, CollectionInfo: info,
	})
	for version := int32(0); version <= 1; version++ {
		schema := &schemapb.CollectionSchema{Name: fmt.Sprintf("collection_%d", id), Version: version, Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "embedding", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "1024"}}},
		}}
		for i := int64(2); i < 15+int64(version); i++ {
			schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
				FieldID: 100 + i, Name: fmt.Sprintf("attribute_%d", i), DataType: schemapb.DataType_VarChar,
				Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "512"}},
			})
		}
		tick := uint64(10 + 10*version)
		f.add(b, fmt.Sprintf("%s%s/%s/%d", captureVC, name, sncatalog.DirectorySchema, tick), &streamingpb.CollectionSchemaOfVChannel{
			Schema: schema, State: streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL, CheckpointTimeTick: tick,
		})
	}
}

// Sample one assignment and the Summary stream per ready runtime, outside
// the timer. With no modules attached this isolates runtime callback retention.
// Collect again after dropping the runtimes as a negative control.
func (f *captureFixture) reportRuntimeRetention(b *testing.B) {
	const samples = 16
	var assignments [samples]weak.Pointer[streamingpb.SegmentAssignmentMeta]
	var streams [samples]weak.Pointer[walsummary.Stream]
	report := func(state string) {
		runtime.GC()
		var liveAssignments, liveStreams int
		for i := range samples {
			if assignments[i].Value() != nil {
				liveAssignments++
			}
			if streams[i].Value() != nil {
				liveStreams++
			}
		}
		b.ReportMetric(float64(liveAssignments)/samples, state+"-assignments/runtime")
		b.ReportMetric(float64(liveStreams)/samples, state+"-streams/runtime")
	}
	func() {
		var runtimes [samples]*queryresource.QueryRuntime
		for i := range runtimes {
			var view walview.VChannelWALView
			require.NoError(b, f.q.capture(b.Context(), f.targets[i], func(v walview.VChannelWALView) { view = v }))
			require.NotEmpty(b, view.SegmentSnapshot.Segments)
			assignments[i] = weak.Make(view.SegmentSnapshot.Segments[0].Assignment)
			streams[i] = weak.Make(view.TransformLogStream.(*walsummary.Stream))
			runtimes[i] = queryresource.NewQueryRuntime()
			defer runtimes[i].Close()
			require.NoError(b, runtimes[i].Initialize(b.Context(), view))
		}
		report("ready")
		runtime.KeepAlive(runtimes)
	}()
	report("released")
}
