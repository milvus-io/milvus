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

package storage

import (
	"context"
	"io"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	l0Unknown = "unknown"
	l0Legacy  = "legacy"
	l0Single  = "legacy_single"
	l0Multi   = "legacy_multi"
	l0Packed  = "packed"
)

// WithDeltalogReadAt supplies the source's range reader, including its access
// checks and retry policy. Buffer-backed callers can supply just WithDownloader.
func WithDeltalogReadAt(readAt func(context.Context, string, int64, int64) ([]byte, error)) RwOption {
	return func(o *rwOptions) { o.deltalogReadAt = readAt }
}

// WithDeltalogEntries supplies the exact number of records in this file.
// A positive count bounds the FFI fragment. EOF cannot detect an undercount.
// Path-only consumers can omit it. Historical explicit L0s use zero for unknown.
func WithDeltalogEntries(entries int64) RwOption {
	return func(o *rwOptions) { o.deltalogEntries = entries }
}

// WithExternalDeltalogSource binds the probe and both decoders to the same
// resolved external source. The destination chunk manager cannot read these
// objects on the source's behalf.
func WithExternalDeltalogSource(cfg *indexpb.StorageConfig, extfs packed.ExternalSpecContext) RwOption {
	return func(o *rwOptions) {
		o.storageConfig = cfg
		o.externalReader = extfs
		o.deltalogReadAt = func(ctx context.Context, path string, off, length int64) ([]byte, error) {
			return packed.ReadFileRangeWithExternalSpec(ctx, cfg, path, extfs, off, length)
		}
		o.downloader = func(ctx context.Context, paths []string) ([][]byte, error) {
			files := make([][]byte, len(paths))
			for i, path := range paths {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				data, err := packed.ReadFileWithExternalSpec(cfg, path, extfs)
				if err != nil {
					return nil, err
				}
				files[i] = data
			}
			return files, nil
		}
	}
}

// NewL0DeltalogReader opens one explicit file. The write settings, segment
// version and adjacent files say nothing about its encoding. Native manifest
// entries already have a packed contract and bypass this function.
func NewL0DeltalogReader(ctx context.Context, pkType schemapb.DataType, path string, opts ...RwOption) (RecordReader, error) {
	o := DefaultReaderOptions()
	for _, opt := range opts {
		opt(o)
	}
	start := time.Now()
	format, blob, err := probeL0Deltalog(ctx, path, o)
	status := metrics.SuccessLabel
	if err != nil {
		status = metrics.FailLabel
	}
	metrics.L0DeltalogProbeLatency.WithLabelValues(status).Observe(time.Since(start).Seconds())

	r := &l0DeltalogReader{ctx: ctx, pkType: pkType, format: format, expected: o.deltalogEntries}
	if err == nil && format == l0Packed {
		r.reader, err = openPackedL0(ctx, pkType, path, o)
	} else if err == nil {
		if blob == nil {
			blob, err = downloadL0Deltalog(ctx, path, o)
		}
		if err == nil {
			err = r.openLegacy(blob)
		}
	}
	if err == nil && ctx.Err() != nil {
		_ = r.reader.Close()
		err = ctx.Err()
	}
	if err != nil {
		metrics.L0DeltalogReadFiles.WithLabelValues(r.format, metrics.FailLabel).Inc()
		return nil, merr.Wrapf(err, "open L0 deltalog %q", path)
	}
	if r.format == l0Single {
		// Keep the single-field fast path in VisitDeltalog. Record consumers
		// see the same typed PK and timestamp columns as the other layouts.
		return &deleteLogToRecordReader{
			reader: NewDeserializeReader(r, deserializeSingleFieldDeletes),
			pkType: pkType,
		}, nil
	}
	return r, nil
}

func openPackedL0(ctx context.Context, pkType schemapb.DataType, path string, o *rwOptions) (RecordReader, error) {
	if o.deltalogEntries == 0 {
		// Path-only sources have no trustworthy upper bound for a fragment.
		o.version = StorageV2
		return newDeltalogReader(ctx, pkType, []string{path}, o, packed.WithDeltalogValidation())
	}

	// Use the same file-local range as NewDeltalogReaderFromBinlogs. Request
	// the stored types so a projected schema cannot hide a corrupt PK or TS.
	columns := []string{"0", "1"}
	fragment := deltalogFragment(path, o.deltalogEntries)
	reader, err := packed.NewFFIPackedReaderWithFragments(columns, "parquet", []packed.Fragment{fragment},
		nil, columns, o.bufferSize, o.storageConfig, o.pluginContext, o.externalReader)
	if err != nil {
		return nil, err
	}
	return &ffiPackedRecordReader{reader: reader, field2Col: map[FieldID]int{0: 0, common.TimeStampField: 1}}, nil
}

func downloadL0Deltalog(ctx context.Context, path string, o *rwOptions) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if o.downloader == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing L0 deltalog downloader")
	}
	blobs, err := o.downloader(ctx, []string{path})
	if err != nil {
		return nil, err
	}
	if len(blobs) != 1 {
		return nil, merr.WrapErrDataIntegrityMsg("expected one L0 deltalog, got %d", len(blobs))
	}
	return blobs[0], ctx.Err()
}

func probeL0Deltalog(ctx context.Context, path string, o *rwOptions) (string, []byte, error) {
	if err := ctx.Err(); err != nil {
		return l0Unknown, nil, err
	}
	if path == "" || o.deltalogEntries < 0 {
		return l0Unknown, nil, merr.WrapErrDataIntegrityMsg("invalid explicit L0 path or entry count")
	}
	const size = 4
	var header, blob []byte
	var err error
	if o.deltalogReadAt != nil {
		header, err = o.deltalogReadAt(ctx, path, 0, size)
	} else {
		blob, err = downloadL0Deltalog(ctx, path, o)
		header = blob
	}
	if err != nil {
		return l0Unknown, nil, err
	}
	if err := ctx.Err(); err != nil {
		return l0Unknown, nil, err
	}
	if len(header) < size {
		return l0Unknown, nil, merr.WrapErrDataIntegrityMsg("short L0 deltalog header")
	}
	if common.Endian.Uint32(header) == uint32(MagicNumber) {
		return l0Legacy, blob, nil
	}
	if string(header[:size]) == "PAR1" {
		return l0Packed, nil, nil
	}
	return l0Unknown, nil, merr.WrapErrDataIntegrityMsg("unknown L0 deltalog magic")
}

// Both historical writers emit one descriptor and one DELETE event per
// object. Do not ignore trailing bytes or let an invalid descriptor select
// the single-field decoder.
func (r *l0DeltalogReader) openLegacy(blob []byte) (err error) {
	// Arrow decodes the in-memory payload here and on Next. Keep malformed
	// file handling separate from downloader and visitor failures.
	defer func() {
		if v := recover(); v != nil {
			err = merr.WrapErrDataIntegrityMsg("invalid legacy deltalog payload: %v", v)
		}
	}()
	br, err := NewBinlogReader(blob)
	if err != nil {
		return err
	}
	defer func() {
		if r.reader == nil {
			br.Close()
		}
	}()
	if layout, ok := br.Extras[version]; ok {
		if layout != MultiField {
			return merr.WrapErrDataIntegrityMsg("invalid L0 deltalog layout")
		}
		r.format = l0Multi
	} else {
		r.format = l0Single
	}
	if br.TypeCode != DescriptorEventType || br.EventLength != br.GetMemoryUsageInBytes() ||
		(r.format == l0Single && br.PayloadDataType != schemapb.DataType_String) ||
		(r.format == l0Multi && br.PayloadDataType != schemapb.DataType_Int64) {
		return merr.WrapErrDataIntegrityMsg("invalid L0 deltalog descriptor")
	}
	event, err := br.NextEventReader()
	if err != nil {
		return err
	}
	if event == nil || event.TypeCode != DeleteEventType || br.buffer.Len() != 0 {
		return merr.WrapErrDataIntegrityMsg("expected one DELETE event in L0 deltalog")
	}
	rows, err := event.GetPayloadLengthFromReader()
	if err != nil {
		return err
	}
	if rows < 0 || (r.expected > 0 && r.expected != int64(rows)) {
		return merr.WrapErrDataIntegrityMsg("invalid L0 row count: catalog %d, payload %d", r.expected, rows)
	}
	r.expected = int64(rows)
	rr, err := event.GetArrowRecordReader()
	if err != nil {
		return merr.WrapErrDataIntegrity(err, "read L0 deltalog payload")
	}
	if r.format == l0Multi {
		fields := rr.Schema().Fields()
		if len(fields) != 2 || fields[0].Name != "pk" || fields[1].Name != "ts" {
			rr.Release()
			return merr.WrapErrDataIntegrityMsg("expected MultiField columns pk, ts")
		}
	}
	r.reader = &simpleArrowRecordReader{rr: rr, closer: func() {
		rr.Release()
		br.Close()
	}}
	return nil
}

type l0DeltalogReader struct {
	ctx      context.Context
	reader   RecordReader
	format   string
	pkType   schemapb.DataType
	expected int64
	rows     int64
	terminal error
}

func (r *l0DeltalogReader) Next() (Record, error) {
	if r.terminal != nil {
		return nil, r.terminal
	}
	if r.reader == nil {
		return nil, io.EOF
	}
	if err := r.ctx.Err(); err != nil {
		r.terminal = err
		return nil, err
	}
	rec, err := r.next()
	if err == nil || err == io.EOF {
		if canceled := r.ctx.Err(); canceled != nil {
			err = canceled
		}
	}
	if err == io.EOF && (r.expected > 0 || r.format != l0Packed) && r.rows != r.expected {
		err = merr.WrapErrDataIntegrityMsg("L0 row count mismatch: expected %d, read %d", r.expected, r.rows)
	}
	if err != nil {
		r.terminal = err
		return nil, err
	}
	if r.expected > 0 && int64(rec.Len()) > r.expected-r.rows {
		r.terminal = merr.WrapErrDataIntegrityMsg("L0 deltalog exceeds %d entries", r.expected)
		return nil, r.terminal
	}
	r.rows += int64(rec.Len())
	return rec, nil
}

func (r *l0DeltalogReader) next() (rec Record, err error) {
	if r.format != l0Packed {
		defer func() {
			if v := recover(); v != nil {
				rec, err = nil, merr.WrapErrDataIntegrityMsg("decode legacy deltalog batch: %v", v)
			}
		}()
	}
	rec, err = r.reader.Next()
	if err == nil {
		err = r.validate(rec)
	}
	return rec, err
}

func (r *l0DeltalogReader) validate(rec Record) error {
	a, ok := rec.(*simpleArrowRecord)
	if !ok || a == nil || a.r == nil {
		return merr.WrapErrDataIntegrityMsg("invalid L0 deltalog record")
	}
	if r.format == l0Single {
		if a.r.NumCols() != 1 {
			return merr.WrapErrDataIntegrityMsg("expected one column in single-field deltalog")
		}
		if col, ok := a.r.Column(0).(*array.String); !ok || col.NullN() != 0 {
			return merr.WrapErrDataIntegrityMsg("invalid single-field deltalog values")
		}
		return nil
	}
	if a.r.NumCols() != 2 {
		return merr.WrapErrDataIntegrityMsg("expected PK and timestamp in L0 deltalog")
	}
	pk := a.r.Column(0)
	_, ints := pk.(*array.Int64)
	_, strs := pk.(*array.String)
	matchesType := (r.pkType == schemapb.DataType_Int64 && ints) || (r.pkType == schemapb.DataType_VarChar && strs)
	if !matchesType || pk.Len() != rec.Len() || pk.NullN() != 0 {
		return merr.WrapErrDataIntegrityMsg("invalid L0 primary key column, expected %s", r.pkType)
	}
	if ts, ok := a.r.Column(1).(*array.Int64); !ok || ts.Len() != rec.Len() || ts.NullN() != 0 {
		return merr.WrapErrDataIntegrityMsg("invalid L0 timestamp column")
	}
	return nil
}

func (r *l0DeltalogReader) Close() error {
	if r.reader == nil {
		return nil
	}
	err := r.reader.Close()
	r.reader = nil
	status := metrics.FailLabel
	if err == nil && r.terminal == io.EOF {
		status = metrics.SuccessLabel
	}
	metrics.L0DeltalogReadFiles.WithLabelValues(r.format, status).Inc()
	return err
}
