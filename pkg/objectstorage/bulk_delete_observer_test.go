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
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type nopRoundTripper struct {
	resp *http.Response
}

func (n *nopRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	return n.resp, nil
}

type shortReadCloser struct {
	data []byte
	pos  int
	err  error
}

func (r *shortReadCloser) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, r.err
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	if r.pos >= len(r.data) {
		return n, r.err
	}
	return n, nil
}

func (r *shortReadCloser) Close() error { return nil }

func TestBulkDeleteObserverTransport(t *testing.T) {
	t.Run("non-observed POST with query allocates zero times", func(t *testing.T) {
		stub := &nopRoundTripper{resp: &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}}
		tr := WrapBulkDeleteObserverTransport(stub)
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://example.com/bucket/key?uploads=", nil)
		require.NoError(t, err)

		allocs := testing.AllocsPerRun(100, func() {
			resp, rtErr := tr.RoundTrip(req)
			if rtErr != nil || resp == nil {
				t.Fatalf("unexpected error=%v resp=%v", rtErr, resp)
			}
		})
		assert.Zero(t, allocs, "non-observed POST ?uploads must perform zero query/context allocations")
	})

	t.Run("idempotent wrap and fast path without observation", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "ok")
		}))
		defer server.Close()

		tr := WrapBulkDeleteObserverTransport(server.Client().Transport)
		assert.Same(t, tr, WrapBulkDeleteObserverTransport(tr))

		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, server.URL+"/obj", nil)
		require.NoError(t, err)
		resp, err := tr.RoundTrip(req)
		require.NoError(t, err)
		_, isWrapped := resp.Body.(*bulkDeleteObserveBody)
		assert.False(t, isWrapped, "non-delete request must bypass body wrapping")
		_ = resp.Body.Close()

		postReq, err := http.NewRequestWithContext(context.Background(), http.MethodPost, server.URL+"/?delete=", strings.NewReader("<Delete/>"))
		require.NoError(t, err)
		postResp, err := tr.RoundTrip(postReq)
		require.NoError(t, err)
		_, isWrapped = postResp.Body.(*bulkDeleteObserveBody)
		assert.False(t, isWrapped, "POST ?delete without observation context must bypass body wrapping")
		_ = postResp.Body.Close()
	})

	t.Run("captures InvalidArgument and NoSuchVersion without altering body stream", func(t *testing.T) {
		const payload = `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Deleted><Key>a</Key></Deleted><Error><Key>a</Key><Code>InvalidArgument</Code><Message>bad arg</Message></Error><Error><Key>b</Key><Code>NoSuchVersion</Code><Message>no version</Message></Error><Error><Key>c</Key><Code>AccessDenied</Code><Message>denied</Message></Error></DeleteResult>`
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, payload)
		}))
		defer server.Close()

		tr := WrapBulkDeleteObserverTransport(server.Client().Transport)
		ctx, obs := WithBulkDeleteObservation(context.Background())
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/?delete=", strings.NewReader("<Delete/>"))
		require.NoError(t, err)
		resp, err := tr.RoundTrip(req)
		require.NoError(t, err)

		gotBody, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		assert.Equal(t, payload, string(gotBody))
		require.NoError(t, resp.Body.Close())
		// Closing a second time must be idempotent.
		require.NoError(t, resp.Body.Close())

		filtered, overflow, readErr := obs.Snapshot()
		assert.False(t, overflow)
		assert.NoError(t, readErr)
		require.Len(t, filtered, 2)
		require.Len(t, filtered["a"], 1)
		assert.ErrorIs(t, filtered["a"][0], merr.ErrIoInvalidArgument)
		assert.NotErrorIs(t, filtered["a"][0], merr.ErrIoKeyNotFound)
		require.Len(t, filtered["b"], 1)
		assert.ErrorIs(t, filtered["b"][0], merr.ErrIoFailed)
		assert.NotErrorIs(t, filtered["b"][0], merr.ErrIoKeyNotFound)
		assert.NotContains(t, filtered, "c", "non-filtered errors stay handled by minio-go")
	})

	t.Run("response exceeding observation cap marks overflow cleanly", func(t *testing.T) {
		body := `<DeleteResult><Deleted><Key>` + strings.Repeat("x", 128) + `</Key></Deleted></DeleteResult>`
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, body)
		}))
		defer server.Close()

		tr := &bulkDeleteObserverTransport{
			base:     server.Client().Transport,
			maxBytes: 32,
		}
		ctx, obs := WithBulkDeleteObservation(context.Background())
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/?delete=", strings.NewReader("<Delete/>"))
		require.NoError(t, err)
		resp, err := tr.RoundTrip(req)
		require.NoError(t, err)
		gotBody, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		assert.Equal(t, body, string(gotBody))
		require.NoError(t, resp.Body.Close())

		filtered, overflow, readErr := obs.Snapshot()
		assert.True(t, overflow)
		assert.NoError(t, readErr)
		assert.Empty(t, filtered)
	})

	t.Run("short read after complete DeleteResult preserves readErr and filteredErrors", func(t *testing.T) {
		payload := []byte(`<DeleteResult><Deleted><Key>a</Key></Deleted><Error><Key>a</Key><Code>InvalidArgument</Code><Message>bad</Message></Error></DeleteResult>`)
		stub := &nopRoundTripper{
			resp: &http.Response{
				StatusCode: http.StatusOK,
				Body:       &shortReadCloser{data: payload, err: io.ErrUnexpectedEOF},
			},
		}
		tr := WrapBulkDeleteObserverTransport(stub)
		ctx, obs := WithBulkDeleteObservation(context.Background())
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://example.com/bucket?delete=", nil)
		require.NoError(t, err)

		resp, err := tr.RoundTrip(req)
		require.NoError(t, err)
		_, readErr := io.ReadAll(resp.Body)
		assert.ErrorIs(t, readErr, io.ErrUnexpectedEOF)
		require.NoError(t, resp.Body.Close())

		filtered, overflow, obsReadErr := obs.Snapshot()
		assert.False(t, overflow)
		assert.ErrorIs(t, obsReadErr, io.ErrUnexpectedEOF)
		require.Len(t, filtered["a"], 1)
		assert.ErrorIs(t, filtered["a"][0], merr.ErrIoInvalidArgument)
	})

	t.Run("short read after overflow preserves both overflow and readErr", func(t *testing.T) {
		payload := []byte(`<DeleteResult><Deleted><Key>` + strings.Repeat("y", 64) + `</Key></Deleted></DeleteResult>`)
		stub := &nopRoundTripper{
			resp: &http.Response{
				StatusCode: http.StatusOK,
				Body:       &shortReadCloser{data: payload, err: io.ErrUnexpectedEOF},
			},
		}
		tr := &bulkDeleteObserverTransport{base: stub, maxBytes: 32}
		ctx, obs := WithBulkDeleteObservation(context.Background())
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://example.com/bucket?delete=", nil)
		require.NoError(t, err)

		resp, err := tr.RoundTrip(req)
		require.NoError(t, err)
		_, readErr := io.ReadAll(resp.Body)
		assert.ErrorIs(t, readErr, io.ErrUnexpectedEOF)
		require.NoError(t, resp.Body.Close())

		filtered, overflow, obsReadErr := obs.Snapshot()
		assert.True(t, overflow)
		assert.ErrorIs(t, obsReadErr, io.ErrUnexpectedEOF)
		assert.Empty(t, filtered)
	})
}
