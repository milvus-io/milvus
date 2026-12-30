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

	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	footerBundleWriteEnabledConfigKey = "common.storage.footerBundle.writeEnabled"
	footerBundleReadEnabledConfigKey  = "common.storage.footerBundle.readEnabled"
)

// avroManifestV11 mirrors the upstream milvus-storage Manifest v11 Avro schema
// so acceptance tests verify persisted manifest bytes independently without
// coupling to any internal Go struct or C FFI wrapper names.
type avroManifestV11 struct {
	ColumnGroups []avroColumnGroupV11 `avro:"column_groups"`
}

type avroColumnGroupV11 struct {
	Columns       []string                 `avro:"columns"`
	Files         []avroColumnGroupFileV11 `avro:"files"`
	Format        string                   `avro:"format"`
	FooterBundles []avroFooterBundleV11    `avro:"footer_bundles"`
}

type avroColumnGroupFileV11 struct {
	Path       string            `avro:"path"`
	StartIndex int64             `avro:"start_index"`
	EndIndex   int64             `avro:"end_index"`
	Properties map[string]string `avro:"properties"`
}

type avroFooterBundleV11 struct {
	Path          string `avro:"path"`
	FileSize      int64  `avro:"file_size"`
	MinPath       string `avro:"min_path"`
	MaxPath       string `avro:"max_path"`
	FormatVersion string `avro:"format_version"`
	Encoding      string `avro:"encoding"`
}

// inspectManifestV11Avro decodes the committed manifest Avro OCF file on disk
// independently of milvus-storage C++ or Go helpers.
func inspectManifestV11Avro(t *testing.T, manifestPath string) (avroManifestV11, string) {
	t.Helper()
	objectPath, err := ManifestFilePath(manifestPath)
	require.NoError(t, err)
	raw, err := os.ReadFile(objectPath)
	require.NoError(t, err)

	dec, err := ocf.NewDecoder(bytes.NewReader(raw))
	require.NoError(t, err)
	var out avroManifestV11
	require.True(t, dec.HasNext(), "manifest OCF %s must contain a record", objectPath)
	require.NoError(t, dec.Decode(&out))
	return out, objectPath
}

// listFooterBundleFiles returns sorted full paths of all footers-*.vortex files
// inside <basePath>/_metadata.
func listFooterBundleFiles(t *testing.T, basePath string) []string {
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

// setFooterBundleConfig updates the plain config keys and pushes updates through
// existing public initcore callbacks/entry points so both Go and C++ readers
// observe the new switch values.
func setFooterBundleConfig(t *testing.T, writeEnabled, readEnabled bool) {
	t.Helper()
	paramtable.Init()
	pt := paramtable.Get()
	require.NoError(t, initcore.InitStorageRuntime())
	initcore.SetupCoreConfigChangelCallback()
	initcore.RegisterArrowReaderConfigWatchers(pt, "footer-bundle-acceptance")
	initcore.RegisterLoonReaderConfigWatchers(pt, "footer-bundle-acceptance")

	origWrite := pt.GetWithDefault(footerBundleWriteEnabledConfigKey, "")
	origRead := pt.GetWithDefault(footerBundleReadEnabledConfigKey, "")
	t.Cleanup(func() {
		if origWrite == "" {
			_ = pt.Reset(footerBundleWriteEnabledConfigKey)
		} else {
			_ = pt.Save(footerBundleWriteEnabledConfigKey, origWrite)
		}
		if origRead == "" {
			_ = pt.Reset(footerBundleReadEnabledConfigKey)
		} else {
			_ = pt.Save(footerBundleReadEnabledConfigKey, origRead)
		}
		_ = initcore.InitArrowReaderConfig(pt)
	})

	require.NoError(t, pt.Save(footerBundleWriteEnabledConfigKey, strconv.FormatBool(writeEnabled)))
	require.NoError(t, pt.Save(footerBundleReadEnabledConfigKey, strconv.FormatBool(readEnabled)))
	require.NoError(t, initcore.InitArrowReaderConfig(pt))
}

func updateFooterBundleReadSwitch(t *testing.T, readEnabled bool) {
	t.Helper()
	pt := paramtable.Get()
	require.NoError(t, pt.Save(footerBundleReadEnabledConfigKey, strconv.FormatBool(readEnabled)))
	require.NoError(t, initcore.InitArrowReaderConfig(pt))
}

func updateFooterBundleWriteSwitch(t *testing.T, writeEnabled bool) {
	t.Helper()
	pt := paramtable.Get()
	require.NoError(t, pt.Save(footerBundleWriteEnabledConfigKey, strconv.FormatBool(writeEnabled)))
}

// testParquetRow describes one deterministic row written to a Parquet fixture.
type testParquetRow struct {
	ID   int64
	Text string
	Val  float32
}

// writeTestParquetBytes creates a valid Parquet file in memory with columns
// (id: int64, text: utf8, val: float32).
func writeTestParquetBytes(t *testing.T, rows []testParquetRow) []byte {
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

func writeTestParquetFile(t *testing.T, filePath string, rows []testParquetRow) []byte {
	t.Helper()
	data := writeTestParquetBytes(t, rows)
	require.NoError(t, os.MkdirAll(filepath.Dir(filePath), 0o755))
	require.NoError(t, os.WriteFile(filePath, data, 0o600))
	return data
}

// parquetFooterByteRange returns (footerStart, footerSize) for a valid plaintext
// Parquet file whose trailing 8 bytes are [4B LE footer_len]["PAR1"].
func parquetFooterByteRange(t *testing.T, data []byte) (int64, int64) {
	t.Helper()
	require.GreaterOrEqual(t, len(data), 12, "parquet file too short")
	require.Equal(t, "PAR1", string(data[len(data)-4:]), "expected plaintext PAR1 footer magic")
	footerLen := int64(binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4]))
	footerSize := footerLen + 8
	require.Greater(t, footerLen, int64(0))
	require.Less(t, footerSize, int64(len(data)-4))
	return int64(len(data)) - footerSize, footerSize
}

// scrambleParquetTailBytes returns a copy of data with ONLY the trailing
// [file_size - footer_size, file_size) footer bytes zeroed. The file size,
// leading "PAR1" magic, and every column chunk data page remain untouched.
// A reader that still returns exact row values from this file is physically
// proven to have obtained its Parquet FileMetaData from the footer bundle.
func scrambleParquetTailBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	footerStart, _ := parquetFooterByteRange(t, data)
	out := append([]byte(nil), data...)
	for i := footerStart; i < int64(len(out)); i++ {
		out[i] = 0
	}
	return out
}

// scrambleParquetDataPagesBytes returns a copy of data with column-chunk data
// pages corrupted while keeping the Parquet footer intact, simulating a real
// data-source corruption error even when the footer bundle is healthy.
func scrambleParquetDataPagesBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	footerStart, _ := parquetFooterByteRange(t, data)
	require.Greater(t, footerStart, int64(4))
	out := append([]byte(nil), data...)
	for i := int64(4); i < footerStart; i++ {
		out[i] ^= 0xFF
	}
	return out
}

// makeEncryptedMagicParquetBytes replaces the trailing "PAR1" magic with "PARE"
// (Parquet encrypted footer magic) so FooterBundleBuilder treats it as an
// encrypted/unextractable file and skips it cleanly.
func makeEncryptedMagicParquetBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	require.GreaterOrEqual(t, len(data), 12)
	out := append([]byte(nil), data...)
	copy(out[len(out)-4:], []byte("PARE"))
	return out
}

func scrambleParquetFileTailOnDisk(t *testing.T, filePath string) {
	t.Helper()
	raw, err := os.ReadFile(filePath)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filePath, scrambleParquetTailBytes(t, raw), 0o600))
}

func readAllParquetRowsFromManifest(
	t *testing.T,
	manifestPath string,
	storageConfig *indexpb.StorageConfig,
	ext ExternalReaderContext,
) ([]testParquetRow, error) {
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

	var rows []testParquetRow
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
			rows = append(rows, testParquetRow{
				ID:   ids.Value(i),
				Text: texts.Value(i),
				Val:  vals.Value(i),
			})
		}
		rec.Release()
	}
	return rows, nil
}

// s3HTTPRequest records a single HTTP request issued to testExternalS3Server.
type s3HTTPRequest struct {
	Method string
	Path   string
	Range  string
}

// testExternalS3Server is a lightweight stdlib HTTP S3-compatible server that
// serves external Parquet files over real extfs.* HTTP I/O, supports HEAD,
// ranged GET (206 Partial Content), and ListObjectsV2, and records exact I/O.
type testExternalS3Server struct {
	server *httptest.Server
	bucket string

	mu       sync.Mutex
	objects  map[string][]byte // key -> bytes (bucket-relative, no leading slash)
	requests []s3HTTPRequest
}

func newTestExternalS3Server(t *testing.T, bucket string) *testExternalS3Server {
	t.Helper()
	s := &testExternalS3Server{
		bucket:  bucket,
		objects: make(map[string][]byte),
	}
	s.server = httptest.NewServer(http.HandlerFunc(s.handle))
	t.Cleanup(s.server.Close)
	return s
}

func (s *testExternalS3Server) Put(key string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[strings.TrimPrefix(key, "/")] = append([]byte(nil), data...)
}

func (s *testExternalS3Server) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.objects, strings.TrimPrefix(key, "/"))
}

func (s *testExternalS3Server) ResetRequests() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = nil
}

func (s *testExternalS3Server) Requests() []s3HTTPRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]s3HTTPRequest, len(s.requests))
	copy(out, s.requests)
	return out
}

func (s *testExternalS3Server) EndpointURL() string {
	return s.server.URL
}

func (s *testExternalS3Server) HostPort() string {
	return strings.TrimPrefix(s.server.URL, "http://")
}

// SourceURI returns a standard S3 URI with bucket in host (matching Milvus
// external_source convention when extfs.endpoint_url is set).
func (s *testExternalS3Server) SourceURI(prefix string) string {
	trimmed := strings.Trim(prefix, "/")
	if trimmed == "" {
		return fmt.Sprintf("s3://%s/", s.bucket)
	}
	return fmt.Sprintf("s3://%s/%s/", s.bucket, trimmed)
}

// ObjectURI returns the endpoint-resolved S3 URI for key inside bucket.
func (s *testExternalS3Server) ObjectURI(key string) string {
	return fmt.Sprintf("s3://%s/%s/%s", s.HostPort(), s.bucket, strings.TrimPrefix(key, "/"))
}

// ExternalSpec returns a valid external_spec JSON pointing extfs at this server.
func (s *testExternalS3Server) ExternalSpec(format string) string {
	return fmt.Sprintf(
		`{"format":%q,"extfs":{"endpoint_url":%q,"cloud_provider":"minio","region":"us-east-1","access_key_id":"test-ak","access_key_value":"test-sk","use_virtual_host":"false"}}`,
		format, s.EndpointURL(),
	)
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

func (s *testExternalS3Server) handle(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests = append(s.requests, s3HTTPRequest{
		Method: r.Method,
		Path:   r.URL.Path,
		Range:  r.Header.Get("Range"),
	})
	s.mu.Unlock()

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
	}

	if !strings.HasPrefix(r.URL.Path, bucketPrefix+"/") {
		http.NotFound(w, r)
		return
	}
	key := strings.TrimPrefix(r.URL.Path, bucketPrefix+"/")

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

// countTailReads reports how many HEAD requests and how many GET requests
// overlapped the Parquet footer byte range [footerStart, fileSize) for key.
func (s *testExternalS3Server) countHeadAndTailGets(key string, footerStart, fileSize int64) (heads int, tailGets int) {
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
			// Parse "bytes=start-end" or "bytes=-suffix".
			spec := strings.TrimPrefix(req.Range, "bytes=")
			parts := strings.SplitN(spec, "-", 2)
			if len(parts) != 2 {
				tailGets++
				continue
			}
			if parts[0] == "" {
				// Suffix range always hits the tail.
				tailGets++
				continue
			}
			start, err1 := strconv.ParseInt(parts[0], 10, 64)
			var end int64 = fileSize - 1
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
