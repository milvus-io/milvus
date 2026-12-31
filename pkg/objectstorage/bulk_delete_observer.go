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

package objectstorage

import (
	"bytes"
	"context"
	"encoding/xml"
	"io"
	"net/http"
	"sync"

	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const defaultMaxBulkDeleteObserveBytes = 8 << 20 // 8 MiB

type bulkDeleteObservationKey struct{}

// BulkDeleteObservation collects per-key errors from HTTP 200 S3 Multi-Delete
// (<DeleteResult>) responses that minio-go/v7's RemoveObjectsWithResult
// silently drops before emitting results (InvalidArgument and NoSuchVersion).
type BulkDeleteObservation struct {
	mu             sync.Mutex
	filteredErrors map[string][]error
	overflow       bool
	readErr        error
}

// WithBulkDeleteObservation attaches a BulkDeleteObservation to ctx so any
// S3 Multi-Delete HTTP 200 response passing through a wrapped RoundTripper
// records SDK-filtered per-key errors without altering the stream seen by minio-go.
func WithBulkDeleteObservation(ctx context.Context) (context.Context, *BulkDeleteObservation) {
	obs := &BulkDeleteObservation{}
	return context.WithValue(ctx, bulkDeleteObservationKey{}, obs), obs
}

func (o *BulkDeleteObservation) addFilteredError(key string, err error) {
	if o == nil || err == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.filteredErrors == nil {
		o.filteredErrors = make(map[string][]error)
	}
	o.filteredErrors[key] = append(o.filteredErrors[key], err)
}

func (o *BulkDeleteObservation) markOverflow() {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.overflow = true
	o.mu.Unlock()
}

func (o *BulkDeleteObservation) addReadError(err error) {
	if o == nil || err == nil {
		return
	}
	o.mu.Lock()
	o.readErr = merr.Combine(o.readErr, err)
	o.mu.Unlock()
}

// Snapshot returns a copy of all SDK-filtered per-key errors observed on this
// request context, whether any inspected HTTP 200 response exceeded the
// observation buffer limit, and any non-EOF response body read error.
func (o *BulkDeleteObservation) Snapshot() (map[string][]error, bool, error) {
	if o == nil {
		return nil, false, nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.filteredErrors) == 0 {
		return nil, o.overflow, o.readErr
	}
	copied := make(map[string][]error, len(o.filteredErrors))
	for k, errs := range o.filteredErrors {
		copied[k] = append([]error(nil), errs...)
	}
	return copied, o.overflow, o.readErr
}

type bulkDeleteObserverTransport struct {
	base     http.RoundTripper
	maxBytes int
}

// WrapBulkDeleteObserverTransport wraps base in a lightweight pass-through
// RoundTripper that inspects HTTP 200 S3 Multi-Delete (<DeleteResult>) bodies
// only when the request carries a BulkDeleteObservation in its context.
// All other requests pass straight through with zero extra allocations.
func WrapBulkDeleteObserverTransport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	if _, ok := base.(*bulkDeleteObserverTransport); ok {
		return base
	}
	return &bulkDeleteObserverTransport{
		base:     base,
		maxBytes: defaultMaxBulkDeleteObserveBytes,
	}
}

func (t *bulkDeleteObserverTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil {
		return t.base.RoundTrip(req)
	}
	obs, _ := req.Context().Value(bulkDeleteObservationKey{}).(*BulkDeleteObservation)
	if obs == nil || req.Method != http.MethodPost || req.URL == nil || !req.URL.Query().Has("delete") {
		return t.base.RoundTrip(req)
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil || resp == nil || resp.StatusCode != http.StatusOK || resp.Body == nil {
		return resp, err
	}
	maxBytes := t.maxBytes
	if maxBytes <= 0 {
		maxBytes = defaultMaxBulkDeleteObserveBytes
	}
	resp.Body = &bulkDeleteObserveBody{
		rc:       resp.Body,
		obs:      obs,
		maxBytes: maxBytes,
	}
	return resp, nil
}

type bulkDeleteResultXML struct {
	XMLName xml.Name                  `xml:"DeleteResult"`
	Errors  []bulkDeleteErrorEntryXML `xml:"Error"`
}

type bulkDeleteErrorEntryXML struct {
	Key     string `xml:"Key"`
	Code    string `xml:"Code"`
	Message string `xml:"Message"`
}

type bulkDeleteObserveBody struct {
	rc       io.ReadCloser
	obs      *BulkDeleteObservation
	maxBytes int

	mu       sync.Mutex
	buf      bytes.Buffer
	overflow bool
	readErr  error
	closed   bool
}

func (b *bulkDeleteObserveBody) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	b.mu.Lock()
	if n > 0 && !b.overflow {
		if b.buf.Len()+n > b.maxBytes {
			b.overflow = true
			b.buf.Reset()
		} else {
			_, _ = b.buf.Write(p[:n])
		}
	}
	if err != nil && !errors.Is(err, io.EOF) && b.readErr == nil {
		b.readErr = err
	}
	b.mu.Unlock()
	return n, err
}

func (b *bulkDeleteObserveBody) Close() error {
	closeErr := b.rc.Close()
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return closeErr
	}
	b.closed = true
	readErr := b.readErr
	overflow := b.overflow
	var data []byte
	if !overflow && b.buf.Len() > 0 {
		data = append([]byte(nil), b.buf.Bytes()...)
	}
	b.buf.Reset()
	b.mu.Unlock()

	if overflow {
		b.obs.markOverflow()
	}
	if readErr != nil {
		b.obs.addReadError(readErr)
	}
	if overflow || len(data) == 0 {
		return closeErr
	}

	var parsed bulkDeleteResultXML
	if err := xml.Unmarshal(data, &parsed); err != nil {
		// When readErr != nil, obs.readErr already forces fail-closed; when
		// readErr == nil, minio-go's xmlDecoder already reports XML syntax /
		// truncation errors via resultCh.
		return closeErr
	}
	for _, entry := range parsed.Errors {
		// Match minio-go/v7 v7.0.73 api-remove.go's filtered error codes.
		switch entry.Code {
		case "InvalidArgument", "NoSuchVersion":
			errResp := minio.ErrorResponse{
				Code:    entry.Code,
				Message: entry.Message,
				Key:     entry.Key,
			}
			mapped := ToMilvusIoError(entry.Key, errResp)
			if mapped == nil || errors.Is(mapped, merr.ErrIoKeyNotFound) {
				mapped = merr.WrapErrIoFailedMsg("bulk remove rejected key %s (%s): %s", entry.Key, entry.Code, entry.Message)
			}
			b.obs.addFilteredError(entry.Key, mapped)
		}
	}
	return closeErr
}
