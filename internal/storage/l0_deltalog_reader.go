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
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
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

	r := &l0DeltalogReader{ctx: ctx, pkType: pkType, format: format}
	if err == nil {
		if format == l0Packed {
			o.version = StorageV2
			r.reader, err = newDeltalogReader(ctx, pkType, []string{path}, o)
		} else {
			if blob == nil {
				blob, err = downloadL0Deltalog(ctx, path, o)
			}
			if err == nil {
				r.reader, r.format, err = openLegacyL0Deltalog(blob)
			}
		}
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
func openLegacyL0Deltalog(blob []byte) (RecordReader, string, error) {
	br, err := NewBinlogReader(blob)
	if err != nil {
		return nil, l0Legacy, err
	}
	format := l0Single
	if layout, ok := br.Extras[version]; ok {
		if layout != MultiField {
			return nil, l0Legacy, merr.WrapErrDataIntegrityMsg("invalid L0 deltalog layout")
		}
		format = l0Multi
	}
	if br.TypeCode != DescriptorEventType || br.EventLength != br.GetMemoryUsageInBytes() ||
		(format == l0Single && br.PayloadDataType != schemapb.DataType_String) ||
		(format == l0Multi && br.PayloadDataType != schemapb.DataType_Int64) {
		return nil, format, merr.WrapErrDataIntegrityMsg("invalid L0 deltalog descriptor")
	}
	event, err := br.NextEventReader()
	if err != nil {
		return nil, format, err
	}
	if event == nil || event.TypeCode != DeleteEventType || br.buffer.Len() != 0 {
		br.Close()
		return nil, format, merr.WrapErrDataIntegrityMsg("expected one DELETE event in L0 deltalog")
	}
	rr, err := event.GetArrowRecordReader()
	if err != nil {
		br.Close()
		return nil, format, merr.WrapErrDataIntegrity(err, "read L0 deltalog payload")
	}
	return &simpleArrowRecordReader{rr: rr, closer: func() {
		rr.Release()
		br.Close()
	}}, format, nil
}

type l0DeltalogReader struct {
	ctx      context.Context
	reader   RecordReader
	format   string
	pkType   schemapb.DataType
	terminal error
}

func (r *l0DeltalogReader) Next() (Record, error) {
	if r.terminal != nil {
		return nil, r.terminal
	}
	if err := r.ctx.Err(); err != nil {
		r.terminal = err
		return nil, err
	}
	rec, err := r.reader.Next()
	if err == nil || err == io.EOF {
		if canceled := r.ctx.Err(); canceled != nil {
			err = canceled
		}
	}
	if err == nil {
		err = r.validate(rec)
	}
	if err != nil {
		r.terminal = err
		return nil, err
	}
	return rec, nil
}

func (r *l0DeltalogReader) validate(rec Record) error {
	a, ok := rec.(*simpleArrowRecord)
	if !ok {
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
	if !((r.pkType == schemapb.DataType_Int64 && ints) || (r.pkType == schemapb.DataType_VarChar && strs)) ||
		pk.Len() != rec.Len() || pk.NullN() != 0 {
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
