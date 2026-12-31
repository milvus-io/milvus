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

//go:build dynamic && test

package packed

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestFooterBundleExploreDoesNotBuild(t *testing.T) {
	SaveFooterBundleConfigForTest(t, true, true)
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	s3Srv := NewTestExternalS3Server(t, "explore-lake")
	s3Srv.Put("src/a.parquet", WriteTestParquetBytes(t, []TestParquetRow{{ID: 1, Text: "a", Val: 1}}))

	baseDir := filepath.Join(root, "__explore_temp__", "job")
	require.NoError(t, os.MkdirAll(baseDir, 0o755))
	source, spec := s3Srv.SourceURI("src"), s3Srv.ExternalSpec(externalspec.FormatParquet)
	files, manifestPath, err := ExploreFilesReturnManifestPath(
		[]string{"id", "text", "val"}, externalspec.FormatParquet, baseDir, source, cfg,
		ExternalSpecContext{CollectionID: 77, Source: source, Spec: spec},
	)
	require.NoError(t, err)
	require.NotEmpty(t, manifestPath)
	require.Len(t, files, 1)
	require.Empty(t, ListFooterBundleFiles(t, baseDir))
}

func TestFooterBundleBuildHitAndGating(t *testing.T) {
	SaveFooterBundleConfigForTest(t, false, true)
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	columns := []string{"id", "text", "val"}

	s3Srv := NewTestExternalS3Server(t, "ext-lake")
	rowsA := []TestParquetRow{{ID: 1, Text: "a0", Val: 1}, {ID: 2, Text: "a1", Val: 2}, {ID: 3, Text: "a2", Val: 3}, {ID: 4, Text: "a3", Val: 4}}
	rowsB := []TestParquetRow{{ID: 10, Text: "b0", Val: 10}}
	bytesA, bytesB := WriteTestParquetBytes(t, rowsA), WriteTestParquetBytes(t, rowsB)
	s3Srv.Put("tbl/a.parquet", bytesA)
	s3Srv.Put("tbl/b.parquet", bytesB)
	uriA, uriB := s3Srv.ObjectURI("tbl/a.parquet"), s3Srv.ObjectURI("tbl/b.parquet")

	structBindings := map[string]string{"201": "items[a]"}
	extCtx := ExternalSpecContext{
		CollectionID: 1001, Source: s3Srv.SourceURI("tbl"),
		Spec: s3Srv.ExternalSpec(externalspec.FormatParquet), StructBindings: structBindings,
	}
	fragments := []Fragment{
		{FragmentID: 0, FilePath: uriB, EndRow: 1, RowCount: 1},
		{FragmentID: 1, FilePath: uriA, StartRow: 0, EndRow: 2, RowCount: 2},
		{FragmentID: 2, FilePath: uriA, StartRow: 2, EndRow: 4, RowCount: 2},
	}
	wantRows := append(append([]TestParquetRow{}, rowsB...), rowsA...)

	// 1) writeEnabled=false -> no bundle.
	offBase := filepath.Join(root, "insert_log", "1001", "10", "5001")
	_, err := CreateSegmentManifestWithBasePathAndExtfs(context.Background(), offBase, externalspec.FormatParquet, columns, fragments, cfg, extCtx)
	require.NoError(t, err)
	require.Empty(t, ListFooterBundleFiles(t, offBase))

	// 2) writeEnabled=true -> builds bundle while preserving repeated fragments & Struct bindings.
	pt := paramtable.Get()
	require.NoError(t, pt.Save(FooterBundleWriteEnabledConfigKey, "true"))
	bundledBase := filepath.Join(root, "insert_log", "1001", "10", "5002")
	bundledManifest, err := CreateSegmentManifestWithBasePathAndExtfs(context.Background(), bundledBase, externalspec.FormatParquet, columns, fragments, cfg, extCtx)
	require.NoError(t, err)
	require.Len(t, ListFooterBundleFiles(t, bundledBase), 1)
	inv, err := ReadManifestFiles(context.Background(), bundledManifest, cfg)
	require.NoError(t, err)
	require.Len(t, inv.FooterBundleFiles, 1)
	gotFrags, err := ReadFragmentsFromManifest(bundledManifest, cfg, nil)
	require.NoError(t, err)
	require.Len(t, gotFrags, len(fragments))
	_, missingBindings, err := ManifestMissingColumnsAndStructBindings(context.Background(), bundledManifest, cfg, columns, structBindings, true)
	require.NoError(t, err)
	require.False(t, missingBindings)

	// 3) Tail-zeroed Parquet proves bundle hit for FFI reader and Go sampling; readEnabled=false bypasses sampling.
	s3Srv.Put("tbl/a.parquet", ScrambleParquetTailBytes(t, bytesA))
	s3Srv.Put("tbl/b.parquet", ScrambleParquetTailBytes(t, bytesB))
	got, err := ReadParquetRowsFromManifest(t, bundledManifest, cfg, extCtx)
	require.NoError(t, err)
	require.Equal(t, wantRows, got)

	schema := &schemapb.CollectionSchema{
		Name: "fb_sample", ExternalSource: extCtx.Source, ExternalSpec: extCtx.Spec,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "id"},
			{
				FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text",
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "1024"}},
			},
			{FieldID: 102, Name: "val", DataType: schemapb.DataType_Float, ExternalField: "val"},
		},
	}
	sizes, err := SampleExternalFieldSizes(bundledManifest, 5, extCtx.CollectionID, extCtx.Source, extCtx.Spec, schema, cfg)
	require.NoError(t, err)
	require.Positive(t, sizes["id"])

	require.NoError(t, pt.Save(FooterBundleReadEnabledConfigKey, "false"))
	_, err = SampleExternalFieldSizes(bundledManifest, 5, extCtx.CollectionID, extCtx.Source, extCtx.Spec, schema, cfg)
	require.ErrorContains(t, err, "Parquet magic bytes not found")

	// 4) Non-Parquet format and internal packed writer never build bundles.
	vortexBase := filepath.Join(root, "insert_log", "2001", "10", "7001")
	_, err = CreateSegmentManifestWithBasePathAndExtfs(
		context.Background(), vortexBase, externalspec.FormatVortex, columns,
		[]Fragment{{FilePath: uriA, EndRow: 1, RowCount: 1}}, cfg,
		ExternalSpecContext{CollectionID: 2001, Source: "s3://lake/v/", Spec: `{"format":"vortex"}`},
	)
	require.NoError(t, err)
	require.Empty(t, ListFooterBundleFiles(t, vortexBase))

	internalBase := filepath.Join(root, "insert_log", "3001", "10", "8001")
	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "100", Type: arrow.PrimitiveTypes.Int64}}, nil)
	writer, err := NewFFIPackedWriter(internalBase, arrowSchema, []storagecommon.ColumnGroup{{Columns: []int{0}}}, cfg, nil)
	require.NoError(t, err)
	defer writer.Destroy()
	b := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer b.Release()
	b.Field(0).(*array.Int64Builder).Append(1)
	rec := b.NewRecord()
	defer rec.Release()
	require.NoError(t, writer.WriteRecordBatch(rec))
	cgs, err := writer.Close()
	require.NoError(t, err)
	defer cgs.Destroy()
	_, err = CommitManifestUpdates(MarshalManifestPath(internalBase, ManifestEarliest), cfg, &ManifestUpdates{NewFiles: cgs})
	require.NoError(t, err)
	require.Empty(t, ListFooterBundleFiles(t, internalBase))
}

func TestFooterBundleErrorsCancelAndSlots(t *testing.T) {
	SaveFooterBundleConfigForTest(t, true, true)
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root, BucketName: root}
	s3Srv := NewTestExternalS3Server(t, "ext-budget")
	goodBytes := WriteTestParquetBytes(t, []TestParquetRow{{ID: 1, Text: "b0", Val: 1}})
	s3Srv.Put("tbl/a.parquet", goodBytes)
	s3Srv.Put("tbl/b.parquet", goodBytes)
	extCtx := ExternalSpecContext{
		CollectionID: 5001, Source: s3Srv.SourceURI("tbl"), Spec: s3Srv.ExternalSpec(externalspec.FormatParquet),
	}
	frags := []Fragment{{FilePath: s3Srv.ObjectURI("tbl/a.parquet"), EndRow: 1, RowCount: 1}}

	// Hard FFI error classifies as permanent ErrStorage and forbids commit.
	cgs, err := createColumnGroups([]string{"id", "text", "val"}, externalspec.FormatParquet, frags)
	require.NoError(t, err)
	defer destroyColumnGroupsForTest(cgs)
	props, err := MakePropertiesFromStorageConfig(cfg, map[string]string{PropertySegmentFooterBundleEnable: "true"})
	require.NoError(t, err)
	defer FreeProperties(props)
	_, err = buildFooterBundle(context.Background(), "", cgs, props)
	require.ErrorIs(t, err, merr.ErrStorage)
	require.ErrorIs(t, err, ErrLoonPermanent)

	t.Run("hard_builder_error_forbids_commit", func(t *testing.T) {
		cause := errors.New("injected build error")
		injected := merr.WrapErrStorage(cause, "build")
		buildPatch := mockey.Mock(buildFooterBundle).Return(nil, injected).Build()
		defer buildPatch.UnPatch()
		commitPatch := mockey.Mock(commitTransactionWithContext).Return("", nil).Build()
		defer commitPatch.UnPatch()
		_, err := CreateSegmentManifestWithBasePathAndExtfs(
			t.Context(), filepath.Join(root, "insert_log", "5001", "10", "9001"),
			externalspec.FormatParquet, []string{"id", "text", "val"}, frags, cfg, extCtx,
		)
		require.ErrorIs(t, err, injected)
		require.ErrorIs(t, err, cause)
		require.Equal(t, 1, buildPatch.Times())
		require.Zero(t, commitPatch.Times())
	})

	// budget=1 must not deadlock across open -> build -> commit.
	prevFFI, prevBuild := manifestFFI, footerBundleBuildSlots
	manifestFFI = &manifestFFILimit{slots: semaphore.NewWeighted(1)}
	footerBundleBuildSlots = semaphore.NewWeighted(1)
	ctx1, cancel1 := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel1()
	_, err = CreateSegmentManifestWithBasePathAndExtfs(ctx1, filepath.Join(root, "insert_log", "5001", "10", "10001"),
		externalspec.FormatParquet, []string{"id", "text", "val"}, frags, cfg, extCtx)
	manifestFFI, footerBundleBuildSlots = prevFFI, prevBuild
	require.NoError(t, err)

	startBlockedBuild := func(t *testing.T, base string) (context.CancelFunc, func(), <-chan error) {
		t.Helper()
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		s3Srv.SetRequestHook(func(_ http.ResponseWriter, r *http.Request) bool {
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/tbl/a.parquet") {
				once.Do(func() { close(entered) })
				<-release
			}
			return false
		})
		ctx, cancel := context.WithCancel(t.Context())
		resume := sync.OnceFunc(func() { close(release) })
		result := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := CreateSegmentManifestWithBasePathAndExtfs(ctx, base, externalspec.FormatParquet, []string{"id", "text", "val"}, frags, cfg, extCtx)
			result <- err
		})
		t.Cleanup(func() {
			cancel()
			resume()
			wg.Wait()
			s3Srv.SetRequestHook(nil)
		})
		select {
		case <-entered:
		case err := <-result:
			t.Fatalf("build returned before the source GET: %v", err)
		case <-time.After(30 * time.Second):
			t.Fatal("timed out waiting for the source GET")
		}
		return cancel, resume, result
	}

	requireCanceled := func(t *testing.T, result <-chan error) {
		t.Helper()
		select {
		case err := <-result:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(10 * time.Second):
			t.Fatal("operation did not return after cancellation")
		}
	}

	t.Run("cancel_queued_and_inflight_builds", func(t *testing.T) {
		ffiLimit, buildLimit := &manifestFFILimit{slots: semaphore.NewWeighted(2)}, semaphore.NewWeighted(1)
		manifestFFI, footerBundleBuildSlots = ffiLimit, buildLimit
		t.Cleanup(func() { manifestFFI, footerBundleBuildSlots = prevFFI, prevBuild })
		baseA := filepath.Join(root, "insert_log", "5001", "10", "10201")
		cancelA, resume, errA := startBlockedBuild(t, baseA)

		ctxB, cancelB := context.WithCancel(t.Context())
		errB := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := CreateSegmentManifestWithBasePathAndExtfs(
				ctxB, filepath.Join(root, "insert_log", "5001", "10", "10202"), externalspec.FormatParquet, []string{"id", "text", "val"},
				[]Fragment{{FilePath: s3Srv.ObjectURI("tbl/b.parquet"), EndRow: 1, RowCount: 1}}, cfg, extCtx,
			)
			errB <- err
		})
		defer func() {
			cancelB()
			cancelA()
			resume()
			wg.Wait()
		}()
		require.Eventually(t, func() bool { return !buildLimit.TryAcquire(0) }, 10*time.Second, time.Millisecond)
		cancelB()
		requireCanceled(t, errB)
		cancelA()
		resume()
		requireCanceled(t, errA)
		_, statA := os.Stat(filepath.Join(baseA, ManifestDir, "manifest-1.avro"))
		require.True(t, os.IsNotExist(statA))
		require.True(t, buildLimit.TryAcquire(1))
		buildLimit.Release(1)
		require.True(t, ffiLimit.slots.TryAcquire(2))
		ffiLimit.slots.Release(2)
	})

	t.Run("cancel_queued_commit", func(t *testing.T) {
		limit := &manifestFFILimit{slots: semaphore.NewWeighted(1)}
		manifestFFI = limit
		t.Cleanup(func() { manifestFFI = prevFFI })
		base := filepath.Join(root, "insert_log", "5001", "10", "10203")
		cancel, resume, result := startBlockedBuild(t, base)

		// Queue a competing operation behind the build so it gets the sole
		// FFI slot before commit. TryAcquire(0) fails only when a waiter exists.
		held := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			if err := limit.acquire(t.Context()); err != nil {
				return
			}
			defer limit.release()
			close(held)
			<-t.Context().Done()
		})
		t.Cleanup(wg.Wait)
		queued := func() bool { return !limit.slots.TryAcquire(0) }
		require.Eventually(t, queued, 10*time.Second, time.Millisecond)
		resume()
		select {
		case <-held:
		case err := <-result:
			t.Fatalf("build returned before commit was queued: %v", err)
		case <-time.After(30 * time.Second):
			t.Fatal("build did not yield the FFI slot")
		}
		require.Eventually(t, queued, 10*time.Second, time.Millisecond)
		cancel()
		requireCanceled(t, result)
		_, statErr := os.Stat(filepath.Join(base, ManifestDir, "manifest-1.avro"))
		require.ErrorIs(t, statErr, os.ErrNotExist)
	})
}
