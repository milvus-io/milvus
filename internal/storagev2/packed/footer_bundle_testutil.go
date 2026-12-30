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
)

// AvroManifestV11 mirrors the upstream milvus-storage Manifest v11 Avro schema
// so acceptance tests inspect persisted manifest bytes independently.
type AvroManifestV11 struct {
	ColumnGroups []AvroColumnGroupV11   `avro:"column_groups"`
	Stats        map[string]AvroStatV11 `avro:"stats"`
	Indexes      []AvroIndexV11         `avro:"indexes"`
}

type AvroColumnGroupV11 struct {
	Columns       []string                 `avro:"columns"`
	Files         []AvroColumnGroupFileV11 `avro:"files"`
	Format        string                   `avro:"format"`
	FooterBundles []AvroFooterBundleV11    `avro:"footer_bundles"`
}

type AvroColumnGroupFileV11 struct {
	Path       string            `avro:"path"`
	StartIndex int64             `avro:"start_index"`
	EndIndex   int64             `avro:"end_index"`
	Properties map[string]string `avro:"properties"`
}

type AvroFooterBundleV11 struct {
	Path          string `avro:"path"`
	FileSize      int64  `avro:"file_size"`
	MinPath       string `avro:"min_path"`
	MaxPath       string `avro:"max_path"`
	FormatVersion string `avro:"format_version"`
	Encoding      string `avro:"encoding"`
}

type AvroStatV11 struct {
	Paths    []string          `avro:"paths"`
	Metadata map[string]string `avro:"metadata"`
}

type AvroIndexV11 struct {
	ColumnName string            `avro:"column_name"`
	IndexType  string            `avro:"index_type"`
	Path       string            `avro:"path"`
	Properties map[string]string `avro:"properties"`
}

const testManifestV11AvroSchema = `{
	"type": "record", "name": "Manifest", "namespace": "milvus_storage",
	"fields": [
		{"name": "column_groups", "type": {"type": "array", "items": {
			"type": "record", "name": "ColumnGroup", "fields": [
				{"name": "columns", "type": {"type": "array", "items": "string"}},
				{"name": "files", "type": {"type": "array", "items": {
					"type": "record", "name": "ColumnGroupFile", "fields": [
						{"name": "path", "type": "string"},
						{"name": "start_index", "type": "long", "default": 0},
						{"name": "end_index", "type": "long", "default": 0},
						{"name": "properties", "type": {"type": "map", "values": "string"}, "default": {}}
					]
				}}},
				{"name": "format", "type": "string"},
				{"name": "footer_bundles", "type": {"type": "array", "items": {
					"type": "record", "name": "FooterBundleInfo", "fields": [
						{"name": "path", "type": "string"},
						{"name": "file_size", "type": "long", "default": 0},
						{"name": "min_path", "type": "string", "default": ""},
						{"name": "max_path", "type": "string", "default": ""},
						{"name": "format_version", "type": "string", "default": ""},
						{"name": "encoding", "type": "string", "default": ""}
					]
				}}, "default": []}
			]
		}}},
		{"name": "delta_logs", "type": {"type": "array", "items": {
			"type": "record", "name": "DeltaLog", "fields": [
				{"name": "path", "type": "string"}, {"name": "type", "type": "int"}, {"name": "num_entries", "type": "long"}
			]
		}}},
		{"name": "stats", "type": {"type": "map", "values": {
			"type": "record", "name": "Statistics", "fields": [
				{"name": "paths", "type": {"type": "array", "items": "string"}},
				{"name": "metadata", "type": {"type": "map", "values": "string"}, "default": {}}
			]
		}}},
		{"name": "indexes", "type": {"type": "array", "items": {
			"type": "record", "name": "Index", "fields": [
				{"name": "column_name", "type": "string"}, {"name": "index_type", "type": "string"},
				{"name": "path", "type": "string"}, {"name": "properties", "type": {"type": "map", "values": "string"}, "default": {}}
			]
		}}, "default": []},
		{"name": "lob_files", "type": {"type": "array", "items": {
			"type": "record", "name": "LobFileInfo", "fields": [
				{"name": "path", "type": "string"}, {"name": "field_id", "type": "long"},
				{"name": "total_rows", "type": "long"}, {"name": "valid_rows", "type": "long"},
				{"name": "file_size_bytes", "type": "long"}, {"name": "total_bytes", "type": "long", "default": 0},
				{"name": "properties", "type": {"type": "map", "values": "string"}, "default": {}}
			]
		}}, "default": []}
	]
}`

// EncodeManifestV11ForTest encodes a minimal Manifest v11 Avro OCF payload with
// the given external data paths and footer bundle paths.
func EncodeManifestV11ForTest(t *testing.T, dataPaths, bundlePaths []string) []byte {
	t.Helper()
	type fullManifest struct {
		ColumnGroups []AvroColumnGroupV11   `avro:"column_groups"`
		DeltaLogs    []struct{}             `avro:"delta_logs"`
		Stats        map[string]AvroStatV11 `avro:"stats"`
		Indexes      []AvroIndexV11         `avro:"indexes"`
		LobFiles     []struct{}             `avro:"lob_files"`
	}
	files := make([]AvroColumnGroupFileV11, len(dataPaths))
	for i, p := range dataPaths {
		files[i] = AvroColumnGroupFileV11{Path: p, StartIndex: 0, EndIndex: 1}
	}
	minPath, maxPath := "", ""
	if len(dataPaths) > 0 {
		minPath, maxPath = dataPaths[0], dataPaths[len(dataPaths)-1]
	}
	bundles := make([]AvroFooterBundleV11, len(bundlePaths))
	for i, bp := range bundlePaths {
		bundles[i] = AvroFooterBundleV11{
			Path:          bp,
			FileSize:      128,
			MinPath:       minPath,
			MaxPath:       maxPath,
			FormatVersion: "1",
			Encoding:      "raw_tail_v1",
		}
	}
	var buf bytes.Buffer
	enc, err := ocf.NewEncoder(testManifestV11AvroSchema, &buf)
	require.NoError(t, err)
	require.NoError(t, enc.Encode(fullManifest{
		ColumnGroups: []AvroColumnGroupV11{{
			Columns:       []string{"id"},
			Format:        "parquet",
			Files:         files,
			FooterBundles: bundles,
		}},
		DeltaLogs: []struct{}{},
		Stats:     map[string]AvroStatV11{},
		Indexes:   []AvroIndexV11{},
		LobFiles:  []struct{}{},
	}))
	require.NoError(t, enc.Flush())
	return buf.Bytes()
}

// InspectManifestV11AvroBytes decodes raw Manifest v11 Avro OCF bytes.
func InspectManifestV11AvroBytes(t *testing.T, raw []byte) AvroManifestV11 {
	t.Helper()
	dec, err := ocf.NewDecoder(bytes.NewReader(raw))
	require.NoError(t, err)
	var out AvroManifestV11
	require.True(t, dec.HasNext(), "manifest OCF must contain a record")
	require.NoError(t, dec.Decode(&out))
	return out
}

// InspectManifestV11Avro decodes a local committed manifest Avro OCF file.
func InspectManifestV11Avro(t *testing.T, manifestPath string) (AvroManifestV11, string) {
	t.Helper()
	objectPath, err := ManifestFilePath(manifestPath)
	require.NoError(t, err)
	raw, err := os.ReadFile(objectPath)
	require.NoError(t, err)
	return InspectManifestV11AvroBytes(t, raw), objectPath
}

// ListFooterBundleFiles returns sorted full paths of all footers-*.vortex files
// inside <basePath>/_metadata.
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
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, "footers-") && strings.HasSuffix(name, ".vortex") {
			found = append(found, filepath.Join(metaDir, name))
		}
	}
	sort.Strings(found)
	return found
}

// SaveFooterBundleConfigForTest updates Go paramtable switches for Go-side
// builders and samplers without calling InitStorageRuntime mid-process.
// C++ native startup-only switches must be verified in a fresh subprocess.
func SaveFooterBundleConfigForTest(t *testing.T, writeEnabled, readEnabled bool) {
	t.Helper()
	paramtable.Init()
	pt := paramtable.Get()
	origWrite := pt.GetWithDefault(FooterBundleWriteEnabledConfigKey, "")
	origRead := pt.GetWithDefault(FooterBundleReadEnabledConfigKey, "")
	t.Cleanup(func() {
		if origWrite == "" {
			_ = pt.Reset(FooterBundleWriteEnabledConfigKey)
		} else {
			_ = pt.Save(FooterBundleWriteEnabledConfigKey, origWrite)
		}
		if origRead == "" {
			_ = pt.Reset(FooterBundleReadEnabledConfigKey)
		} else {
			_ = pt.Save(FooterBundleReadEnabledConfigKey, origRead)
		}
	})
	require.NoError(t, pt.Save(FooterBundleWriteEnabledConfigKey, strconv.FormatBool(writeEnabled)))
	require.NoError(t, pt.Save(FooterBundleReadEnabledConfigKey, strconv.FormatBool(readEnabled)))
}

// TestParquetRow describes one deterministic row written to a Parquet fixture.
type TestParquetRow struct {
	ID   int64
	Text string
	Val  float32
}

// WriteTestParquetBytes creates a valid Parquet file in memory with columns
// (id: int64, text: utf8, val: float32).
func WriteTestParquetBytes(t *testing.T, rows []TestParquetRow) []byte {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "text", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "val", Type: arrow.PrimitiveTypes.Float32, Nullable: false},
	}, nil)

	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	for _, r := range rows {
		builder.Field(0).(*array.Int64Builder).Append(r.ID)
		builder.Field(1).(*array.StringBuilder).Append(r.Text)
		builder.Field(2).(*array.Float32Builder).Append(r.Val)
	}
	rec := builder.NewRecord()
	defer rec.Release()

	var buf bytes.Buffer
	writer, err := pqarrow.NewFileWriter(schema, &buf, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(rec))
	require.NoError(t, writer.Close())
	return buf.Bytes()
}

func WriteTestParquetFile(t *testing.T, filePath string, rows []TestParquetRow) []byte {
	t.Helper()
	data := WriteTestParquetBytes(t, rows)
	require.NoError(t, os.MkdirAll(filepath.Dir(filePath), 0o755))
	require.NoError(t, os.WriteFile(filePath, data, 0o600))
	return data
}

// ParquetFooterByteRange returns (footerStart, footerSize) for a valid plaintext
// Parquet file whose trailing 8 bytes are [4B LE footer_len]["PAR1"].
func ParquetFooterByteRange(t *testing.T, data []byte) (int64, int64) {
	t.Helper()
	require.GreaterOrEqual(t, len(data), 12, "parquet file too short")
	require.Equal(t, "PAR1", string(data[len(data)-4:]), "expected plaintext PAR1 footer magic")
	footerLen := int64(binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4]))
	footerSize := footerLen + 8
	require.Greater(t, footerLen, int64(0))
	require.Less(t, footerSize, int64(len(data)-4))
	return int64(len(data)) - footerSize, footerSize
}

// ScrambleParquetTailBytes zeroes ONLY the trailing [file_size - footer_size, file_size)
// footer bytes while keeping file size, leading magic, and all data pages intact.
func ScrambleParquetTailBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	footerStart, _ := ParquetFooterByteRange(t, data)
	out := append([]byte(nil), data...)
	for i := footerStart; i < int64(len(out)); i++ {
		out[i] = 0
	}
	return out
}

// ScrambleParquetDataPagesBytes corrupts column-chunk data pages while leaving
// the Parquet footer intact.
func ScrambleParquetDataPagesBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	footerStart, _ := ParquetFooterByteRange(t, data)
	require.Greater(t, footerStart, int64(4))
	out := append([]byte(nil), data...)
	for i := int64(4); i < footerStart; i++ {
		out[i] ^= 0xFF
	}
	return out
}

// MakeEncryptedMagicParquetBytes replaces trailing "PAR1" with "PARE".
func MakeEncryptedMagicParquetBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	require.GreaterOrEqual(t, len(data), 12)
	out := append([]byte(nil), data...)
	copy(out[len(out)-4:], []byte("PARE"))
	return out
}

// ReadParquetRowsFromManifest reads (id, text, val) rows through FFIPackedReader.
// Borrowed records returned by ReadNext are owned by the reader and must not be
// released by the caller; string values are cloned before advancing the reader.
func ReadParquetRowsFromManifest(
	t *testing.T,
	manifestPath string,
	storageConfig *indexpb.StorageConfig,
	ext ExternalReaderContext,
) ([]TestParquetRow, error) {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "text", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "val", Type: arrow.PrimitiveTypes.Float32, Nullable: false},
	}, nil)
	reader, err := NewFFIPackedReader(manifestPath, schema, []string{"id", "text", "val"}, 64*1024*1024, storageConfig, nil, ext)
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	var rows []TestParquetRow
	for {
		rec, err := reader.ReadNext()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if rec == nil {
			break
		}
		ids := rec.Column(0).(*array.Int64)
		texts := rec.Column(1).(*array.String)
		vals := rec.Column(2).(*array.Float32)
		for i := 0; i < int(rec.NumRows()); i++ {
			rows = append(rows, TestParquetRow{
				ID:   ids.Value(i),
				Text: strings.Clone(texts.Value(i)),
				Val:  vals.Value(i),
			})
		}
	}
	return rows, nil
}

// S3HTTPRequest records a single HTTP request issued to TestExternalS3Server.
type S3HTTPRequest struct {
	Method string
	Path   string
	Range  string
}

type s3MultipartUpload struct {
	key   string
	parts map[int][]byte
}

// TestExternalS3Server is a lightweight stdlib HTTP S3-compatible server that
// supports HEAD, ranged GET (206), PUT, multipart upload, DELETE, and ListObjectsV2,
// recording every HTTP request for exact I/O verification.
type TestExternalS3Server struct {
	server *httptest.Server
	bucket string

	mu       sync.Mutex
	objects  map[string][]byte
	uploads  map[string]*s3MultipartUpload
	nextUpID int
	requests []S3HTTPRequest
	hook     func(w http.ResponseWriter, r *http.Request) bool
}

func NewTestExternalS3Server(t *testing.T, bucket string) *TestExternalS3Server {
	t.Helper()
	s := &TestExternalS3Server{
		bucket:  bucket,
		objects: make(map[string][]byte),
		uploads: make(map[string]*s3MultipartUpload),
	}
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

func (s *TestExternalS3Server) Get(key string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.objects[strings.TrimPrefix(key, "/")]
	if !ok {
		return nil, false
	}
	return append([]byte(nil), data...), true
}

func (s *TestExternalS3Server) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.objects, strings.TrimPrefix(key, "/"))
}

func (s *TestExternalS3Server) Keys(prefix string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	trimmed := strings.TrimPrefix(prefix, "/")
	var keys []string
	for k := range s.objects {
		if strings.HasPrefix(k, trimmed) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

func (s *TestExternalS3Server) ResetRequests() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = nil
}

func (s *TestExternalS3Server) Requests() []S3HTTPRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]S3HTTPRequest, len(s.requests))
	copy(out, s.requests)
	return out
}

func (s *TestExternalS3Server) EndpointURL() string { return s.server.URL }
func (s *TestExternalS3Server) HostPort() string    { return strings.TrimPrefix(s.server.URL, "http://") }
func (s *TestExternalS3Server) Bucket() string      { return s.bucket }

func (s *TestExternalS3Server) SourceURI(prefix string) string {
	trimmed := strings.Trim(prefix, "/")
	if trimmed == "" {
		return fmt.Sprintf("s3://%s/", s.bucket)
	}
	return fmt.Sprintf("s3://%s/%s/", s.bucket, trimmed)
}

func (s *TestExternalS3Server) ObjectURI(key string) string {
	return fmt.Sprintf("s3://%s/%s/%s", s.HostPort(), s.bucket, strings.TrimPrefix(key, "/"))
}

func (s *TestExternalS3Server) ExternalSpec(format string) string {
	return fmt.Sprintf(
		`{"format":%q,"extfs":{"endpoint_url":%q,"cloud_provider":"minio","region":"us-east-1","access_key_id":"test-ak","access_key_value":"test-sk","use_virtual_host":"false"}}`,
		format, s.EndpointURL(),
	)
}

// StorageConfig builds a remote StorageConfig pointing primary storage at this server.
func (s *TestExternalS3Server) StorageConfig(rootPath string) *indexpb.StorageConfig {
	return &indexpb.StorageConfig{
		Address:         s.HostPort(),
		AccessKeyID:     "test-ak",
		SecretAccessKey: "test-sk",
		BucketName:      s.bucket,
		RootPath:        rootPath,
		StorageType:     "remote",
		CloudProvider:   "aws",
		Region:          "us-east-1",
		UseSSL:          false,
		UseVirtualHost:  false,
	}
}

type s3ListBucketResult struct {
	XMLName     xml.Name          `xml:"ListBucketResult"`
	Xmlns       string            `xml:"xmlns,attr"`
	Name        string            `xml:"Name"`
	Prefix      string            `xml:"Prefix"`
	KeyCount    int               `xml:"KeyCount"`
	MaxKeys     int               `xml:"MaxKeys"`
	IsTruncated bool              `xml:"IsTruncated"`
	Contents    []s3ListObjDetail `xml:"Contents"`
}

type s3ListObjDetail struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int    `xml:"Size"`
	StorageClass string `xml:"StorageClass"`
}

func (s *TestExternalS3Server) handle(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests = append(s.requests, S3HTTPRequest{
		Method: r.Method,
		Path:   r.URL.Path,
		Range:  r.Header.Get("Range"),
	})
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
		if r.Method == http.MethodGet {
			prefix := r.URL.Query().Get("prefix")
			s.mu.Lock()
			var keys []string
			for k := range s.objects {
				if strings.HasPrefix(k, prefix) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			res := s3ListBucketResult{
				Xmlns:    "http://s3.amazonaws.com/doc/2006-03-01/",
				Name:     s.bucket,
				Prefix:   prefix,
				KeyCount: len(keys),
				MaxKeys:  1000,
			}
			for _, k := range keys {
				res.Contents = append(res.Contents, s3ListObjDetail{
					Key:          k,
					LastModified: "2026-01-01T00:00:00.000Z",
					ETag:         `"00000000000000000000000000000000"`,
					Size:         len(s.objects[k]),
					StorageClass: "STANDARD",
				})
			}
			s.mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_ = xml.NewEncoder(w).Encode(res)
			return
		}
		if r.Method == http.MethodPost && r.URL.Query().Has("delete") {
			// Batch DeleteObjects support.
			var req struct {
				Objects []struct {
					Key string `xml:"Key"`
				} `xml:"Object"`
			}
			_ = xml.NewDecoder(r.Body).Decode(&req)
			s.mu.Lock()
			for _, obj := range req.Objects {
				delete(s.objects, strings.TrimPrefix(obj.Key, "/"))
			}
			s.mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>`))
			return
		}
	}

	if !strings.HasPrefix(r.URL.Path, bucketPrefix+"/") {
		http.NotFound(w, r)
		return
	}
	key := strings.TrimPrefix(r.URL.Path, bucketPrefix+"/")
	q := r.URL.Query()

	switch r.Method {
	case http.MethodPost:
		if q.Has("uploads") {
			s.mu.Lock()
			s.nextUpID++
			upID := fmt.Sprintf("up-%d", s.nextUpID)
			s.uploads[upID] = &s3MultipartUpload{key: key, parts: make(map[int][]byte)}
			s.mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintf(w, `<InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>%s</Bucket><Key>%s</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, s.bucket, key, upID)
			return
		}
		if upID := q.Get("uploadId"); upID != "" {
			s.mu.Lock()
			up, ok := s.uploads[upID]
			if ok {
				partNums := make([]int, 0, len(up.parts))
				for n := range up.parts {
					partNums = append(partNums, n)
				}
				sort.Ints(partNums)
				var merged bytes.Buffer
				for _, n := range partNums {
					merged.Write(up.parts[n])
				}
				s.objects[up.key] = merged.Bytes()
				delete(s.uploads, upID)
			}
			s.mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintf(w, `<CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>%s</Bucket><Key>%s</Key><ETag>"done"</ETag></CompleteMultipartUploadResult>`, s.bucket, key)
			return
		}
	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if upID := q.Get("uploadId"); upID != "" {
			partNum, _ := strconv.Atoi(q.Get("partNumber"))
			s.mu.Lock()
			up, ok := s.uploads[upID]
			if ok {
				up.parts[partNum] = body
			}
			s.mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("ETag", fmt.Sprintf(`"p%d"`, partNum))
			w.WriteHeader(http.StatusOK)
			return
		}
		s.Put(key, body)
		w.Header().Set("ETag", fmt.Sprintf(`"%x"`, len(body)))
		w.WriteHeader(http.StatusOK)
		return
	case http.MethodDelete:
		if upID := q.Get("uploadId"); upID != "" {
			s.mu.Lock()
			delete(s.uploads, upID)
			s.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
			return
		}
		s.Delete(key)
		w.WriteHeader(http.StatusNoContent)
		return
	}

	s.mu.Lock()
	data, ok := s.objects[key]
	if ok {
		data = append([]byte(nil), data...)
	}
	s.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("ETag", fmt.Sprintf(`"%x"`, len(data)))
	http.ServeContent(w, r, path.Base(key), time.Unix(1700000000, 0), bytes.NewReader(data))
}

// CountHeadAndTailGets reports how many HEAD requests and how many GET requests
// overlapped the Parquet footer byte range [footerStart, fileSize) for key.
func (s *TestExternalS3Server) CountHeadAndTailGets(key string, footerStart, fileSize int64) (heads int, tailGets int) {
	targetPath := "/" + s.bucket + "/" + strings.TrimPrefix(key, "/")
	for _, req := range s.Requests() {
		if req.Path != targetPath {
			continue
		}
		switch req.Method {
		case http.MethodHead:
			heads++
		case http.MethodGet:
			if req.Range == "" {
				tailGets++
				continue
			}
			spec := strings.TrimPrefix(req.Range, "bytes=")
			parts := strings.SplitN(spec, "-", 2)
			if len(parts) != 2 || parts[0] == "" {
				tailGets++
				continue
			}
			start, err1 := strconv.ParseInt(parts[0], 10, 64)
			end := fileSize - 1
			if parts[1] != "" {
				if parsedEnd, err2 := strconv.ParseInt(parts[1], 10, 64); err2 == nil {
					end = parsedEnd
				}
			}
			if err1 != nil || end >= footerStart || start >= footerStart {
				tailGets++
			}
		}
	}
	return heads, tailGets
}

// CountPathRequests counts HTTP requests whose path contains substr.
func (s *TestExternalS3Server) CountPathRequests(substr string) int {
	count := 0
	for _, req := range s.Requests() {
		if strings.Contains(req.Path, substr) {
			count++
		}
	}
	return count
}

func destroyColumnGroupsForTest(cgs *C.LoonColumnGroups) {
	if cgs != nil {
		C.loon_column_groups_destroy(cgs)
	}
}

func loonInvalidArgsErrCodeForTest() int32 {
	return int32(C.loon_errcode_invalid_args)
}
