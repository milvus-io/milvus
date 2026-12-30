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

/*
#cgo pkg-config: milvus_core milvus-storage
#include "milvus-storage/ffi_c.h"
*/
import "C"

import (
	"bytes"
	"encoding/binary"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"github.com/iskorotkov/avro/v2/ocf"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	FooterBundleWriteEnabledConfigKey = "common.storage.footerBundle.writeEnabled"
	FooterBundleReadEnabledConfigKey  = "common.storage.footerBundle.readEnabled"

	testManifestV11AvroSchema = `{"type":"record","name":"Manifest","namespace":"milvus_storage","fields":[` +
		`{"name":"column_groups","type":{"type":"array","items":{"type":"record","name":"ColumnGroup","fields":[` +
		`{"name":"columns","type":{"type":"array","items":"string"}},` +
		`{"name":"files","type":{"type":"array","items":{"type":"record","name":"ColumnGroupFile","fields":[` +
		`{"name":"path","type":"string"},{"name":"start_index","type":"long","default":0},{"name":"end_index","type":"long","default":0},` +
		`{"name":"properties","type":{"type":"map","values":"string"},"default":{}}]}}},` +
		`{"name":"format","type":"string"},` +
		`{"name":"footer_bundles","type":{"type":"array","items":{"type":"record","name":"FooterBundleInfo","fields":[` +
		`{"name":"path","type":"string"},{"name":"file_size","type":"long","default":0},` +
		`{"name":"min_path","type":"string","default":""},{"name":"max_path","type":"string","default":""},` +
		`{"name":"format_version","type":"string","default":""},{"name":"encoding","type":"string","default":""}]}},"default":[]}]}}},` +
		`{"name":"delta_logs","type":{"type":"array","items":{"type":"record","name":"DeltaLog","fields":[{"name":"path","type":"string"},{"name":"type","type":"int"},{"name":"num_entries","type":"long"}]}}},` +
		`{"name":"stats","type":{"type":"map","values":{"type":"record","name":"Statistics","fields":[{"name":"paths","type":{"type":"array","items":"string"}},{"name":"metadata","type":{"type":"map","values":"string"},"default":{}}]}}},` +
		`{"name":"indexes","type":{"type":"array","items":{"type":"record","name":"Index","fields":[{"name":"column_name","type":"string"},{"name":"index_type","type":"string"},{"name":"path","type":"string"},{"name":"properties","type":{"type":"map","values":"string"},"default":{}}]}},"default":[]},` +
		`{"name":"lob_files","type":{"type":"array","items":{"type":"record","name":"LobFileInfo","fields":[{"name":"path","type":"string"},{"name":"field_id","type":"long"},{"name":"total_rows","type":"long"},{"name":"valid_rows","type":"long"},{"name":"file_size_bytes","type":"long"},{"name":"total_bytes","type":"long","default":0},{"name":"properties","type":{"type":"map","values":"string"},"default":{}}]}},"default":[]}]}`
)

func EncodeManifestV11ForTest(t *testing.T, dataPaths, bundlePaths []string) []byte {
	t.Helper()
	files := make([]map[string]any, len(dataPaths))
	for i, p := range dataPaths {
		files[i] = map[string]any{"path": p, "start_index": int64(0), "end_index": int64(1), "properties": map[string]string{}}
	}
	minPath, maxPath := "", ""
	if len(dataPaths) > 0 {
		minPath, maxPath = dataPaths[0], dataPaths[len(dataPaths)-1]
	}
	bundles := make([]map[string]any, len(bundlePaths))
	for i, bp := range bundlePaths {
		bundles[i] = map[string]any{
			"path": bp, "file_size": int64(128), "min_path": minPath, "max_path": maxPath,
			"format_version": "1", "encoding": "raw_tail_v1",
		}
	}
	var buf bytes.Buffer
	enc, err := ocf.NewEncoder(testManifestV11AvroSchema, &buf)
	require.NoError(t, err)
	require.NoError(t, enc.Encode(map[string]any{
		"column_groups": []map[string]any{{"columns": []string{"id"}, "format": "parquet", "files": files, "footer_bundles": bundles}},
		"delta_logs":    []any{}, "stats": map[string]any{}, "indexes": []any{}, "lob_files": []any{},
	}))
	require.NoError(t, enc.Flush())
	return buf.Bytes()
}

func ListFooterBundleFiles(t *testing.T, basePath string) []string {
	t.Helper()
	metaDir := filepath.Join(basePath, ManifestDir)
	entries, err := os.ReadDir(metaDir)
	if os.IsNotExist(err) {
		return nil
	}
	require.NoError(t, err)
	var found []string
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() && strings.HasPrefix(name, "footers-") && strings.HasSuffix(name, ".vortex") {
			found = append(found, filepath.Join(metaDir, name))
		}
	}
	sort.Strings(found)
	return found
}

func SaveFooterBundleConfigForTest(t *testing.T, writeEnabled, readEnabled bool) {
	t.Helper()
	paramtable.Init()
	pt := paramtable.Get()
	origWrite := pt.GetWithDefault(FooterBundleWriteEnabledConfigKey, "")
	origRead := pt.GetWithDefault(FooterBundleReadEnabledConfigKey, "")
	t.Cleanup(func() {
		for k, orig := range map[string]string{FooterBundleWriteEnabledConfigKey: origWrite, FooterBundleReadEnabledConfigKey: origRead} {
			if orig == "" {
				_ = pt.Reset(k)
			} else {
				_ = pt.Save(k, orig)
			}
		}
	})
	require.NoError(t, pt.Save(FooterBundleWriteEnabledConfigKey, strconv.FormatBool(writeEnabled)))
	require.NoError(t, pt.Save(FooterBundleReadEnabledConfigKey, strconv.FormatBool(readEnabled)))
}

type TestParquetRow struct {
	ID   int64
	Text string
	Val  float32
}

var testParquetArrowSchema = arrow.NewSchema([]arrow.Field{
	{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	{Name: "text", Type: arrow.BinaryTypes.String, Nullable: false},
	{Name: "val", Type: arrow.PrimitiveTypes.Float32, Nullable: false},
}, nil)

func WriteTestParquetBytes(t *testing.T, rows []TestParquetRow) []byte {
	t.Helper()
	b := array.NewRecordBuilder(memory.DefaultAllocator, testParquetArrowSchema)
	defer b.Release()
	for _, r := range rows {
		b.Field(0).(*array.Int64Builder).Append(r.ID)
		b.Field(1).(*array.StringBuilder).Append(r.Text)
		b.Field(2).(*array.Float32Builder).Append(r.Val)
	}
	rec := b.NewRecord()
	defer rec.Release()
	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(testParquetArrowSchema, &buf, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func WriteTestParquetFile(t *testing.T, filePath string, rows []TestParquetRow) []byte {
	t.Helper()
	data := WriteTestParquetBytes(t, rows)
	require.NoError(t, os.MkdirAll(filepath.Dir(filePath), 0o755))
	require.NoError(t, os.WriteFile(filePath, data, 0o600))
	return data
}

func ScrambleParquetTailBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	require.GreaterOrEqual(t, len(data), 12)
	require.Equal(t, "PAR1", string(data[len(data)-4:]))
	footerSize := int64(binary.LittleEndian.Uint32(data[len(data)-8:len(data)-4])) + 8
	require.Less(t, footerSize, int64(len(data)-4))
	out := append([]byte(nil), data...)
	clear(out[int64(len(out))-footerSize:])
	return out
}

func ReadParquetRowsFromManifest(t *testing.T, manifestPath string, storageConfig *indexpb.StorageConfig, ext ExternalReaderContext) ([]TestParquetRow, error) {
	t.Helper()
	reader, err := NewFFIPackedReader(manifestPath, testParquetArrowSchema, []string{"id", "text", "val"}, 64*1024*1024, storageConfig, nil, ext)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	var rows []TestParquetRow
	for {
		rec, err := reader.ReadNext()
		if err == io.EOF || (err == nil && rec == nil) {
			return rows, nil
		}
		if err != nil {
			return nil, err
		}
		ids, texts, vals := rec.Column(0).(*array.Int64), rec.Column(1).(*array.String), rec.Column(2).(*array.Float32)
		for i := range int(rec.NumRows()) {
			rows = append(rows, TestParquetRow{ID: ids.Value(i), Text: strings.Clone(texts.Value(i)), Val: vals.Value(i)})
		}
	}
}

type TestExternalS3Server struct {
	server *httptest.Server
	bucket string

	mu       sync.Mutex
	objects  map[string][]byte
	requests int
	hook     func(w http.ResponseWriter, r *http.Request) bool
}

func NewTestExternalS3Server(t *testing.T, bucket string) *TestExternalS3Server {
	t.Helper()
	s := &TestExternalS3Server{bucket: bucket, objects: make(map[string][]byte)}
	s.server = httptest.NewServer(http.HandlerFunc(s.handle))
	t.Cleanup(s.server.Close)
	return s
}

func (s *TestExternalS3Server) SetRequestHook(hook func(w http.ResponseWriter, r *http.Request) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hook = hook
}

func (s *TestExternalS3Server) Put(key string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[strings.TrimPrefix(key, "/")] = append([]byte(nil), data...)
}

func (s *TestExternalS3Server) RequestCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests
}

func (s *TestExternalS3Server) SourceURI(prefix string) string {
	return fmt.Sprintf("s3://%s/%s/", s.bucket, strings.Trim(prefix, "/"))
}

func (s *TestExternalS3Server) ObjectURI(key string) string {
	return fmt.Sprintf("s3://%s/%s/%s", strings.TrimPrefix(s.server.URL, "http://"), s.bucket, strings.TrimPrefix(key, "/"))
}

func (s *TestExternalS3Server) ExternalSpec(format string) string {
	return fmt.Sprintf(
		`{"format":%q,"extfs":{"endpoint_url":%q,"cloud_provider":"minio","region":"us-east-1","access_key_id":"test-ak","access_key_value":"test-sk","use_virtual_host":"false"}}`,
		format, s.server.URL,
	)
}

func (s *TestExternalS3Server) handle(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests++
	hook := s.hook
	s.mu.Unlock()
	if hook != nil && hook(w, r) {
		return
	}
	bucketPrefix := "/" + s.bucket
	if r.URL.Path == bucketPrefix || r.URL.Path == bucketPrefix+"/" {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		prefix := r.URL.Query().Get("prefix")
		s.mu.Lock()
		type listObj struct {
			Key, LastModified, ETag, StorageClass string
			Size                                  int
		}
		res := struct {
			XMLName           xml.Name `xml:"ListBucketResult"`
			Xmlns             string   `xml:"xmlns,attr"`
			Name, Prefix      string
			KeyCount, MaxKeys int
			Contents          []listObj
		}{Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/", Name: s.bucket, Prefix: prefix, MaxKeys: 1000}
		var keys []string
		for k := range s.objects {
			if strings.HasPrefix(k, prefix) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			res.Contents = append(res.Contents, listObj{Key: k, LastModified: "2026-01-01T00:00:00.000Z", ETag: `"0"`, StorageClass: "STANDARD", Size: len(s.objects[k])})
		}
		res.KeyCount = len(keys)
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/xml")
		_ = xml.NewEncoder(w).Encode(res)
		return
	}
	key, ok := strings.CutPrefix(r.URL.Path, bucketPrefix+"/")
	if !ok {
		http.NotFound(w, r)
		return
	}
	s.mu.Lock()
	data, exists := s.objects[key]
	if exists {
		data = append([]byte(nil), data...)
	}
	s.mu.Unlock()
	if !exists {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("ETag", fmt.Sprintf(`"%x"`, len(data)))
	http.ServeContent(w, r, path.Base(key), time.Unix(1700000000, 0), bytes.NewReader(data))
}

func destroyColumnGroupsForTest(cgs *C.LoonColumnGroups) {
	if cgs != nil {
		C.loon_column_groups_destroy(cgs)
	}
}
