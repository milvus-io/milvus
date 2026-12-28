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

package httpserver

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type dqlStreamKey struct{}

type dqlStreamState struct {
	receivedAt time.Time
	aborted    bool // Owned only by the HTTP handler goroutine, never the worker.
}

// DQLStreamingHTTPHandler must wrap Gin, outside its Recovery middleware.
// It ends an aborted response at the transport after Gin has finished logging the request.
func DQLStreamingHTTPHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		state := &dqlStreamState{receivedAt: time.Now()}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), dqlStreamKey{}, state)))
		if state.aborted {
			panic(http.ErrAbortHandler)
		}
	})
}

// AbortHTTPResponse skips the remaining Gin handlers and asks DQLStreamingHTTPHandler
// to abort the transport after the outer Gin middleware records the request outcome.
func AbortHTTPResponse(c *gin.Context) {
	c.Abort()
	c.Request.Context().Value(dqlStreamKey{}).(*dqlStreamState).aborted = true
}

// The worker owns this writer and has no reference to the real response writer.
// Multi-batch flat results are retained for encoding by the HTTP handler after
// the worker finishes. Single-batch and non-row responses use the recorder.
type dqlResponseWriter struct {
	*timeoutResponseRecorder
	ctx            context.Context
	encodeComplete bool
	result         gin.H // Read by the HTTP handler only after worker completion.
	encoded        []byte
	renderErr      error // Likewise, only read after worker completion.
}

func newDQLResponseWriter(ctx context.Context, buffer *bytes.Buffer) *dqlResponseWriter {
	return &dqlResponseWriter{
		timeoutResponseRecorder: newTimeoutResponseRecorder(buffer),
		ctx:                     ctx,
	}
}

func (w *dqlResponseWriter) renderDQLResult(data any) error {
	if err := w.ctx.Err(); err != nil {
		return err
	}
	if w.encodeComplete {
		w.encoded, w.renderErr = json.Marshal(data)
		return w.renderErr
	}
	if result, ok := data.(gin.H); ok {
		if rows, ok := result[HTTPReturnData].([]map[string]interface{}); ok && len(rows) > dqlJSONBatchRows {
			w.result = result
			return nil
		}
	}
	// A single batch cannot reuse capacity across batches. Keep the pooled
	// buffered path, including its encoding-time timeout and error handling.
	w.renderErr = json.NewEncoder(w.timeoutResponseRecorder).Encode(data)
	return w.renderErr
}

func dqlTimeoutMiddleware(handler gin.HandlerFunc) gin.HandlerFunc {
	respond := newDQLResponseMiddleware(dqlPreparationTimeout)
	return func(c *gin.Context) {
		if timeout, ok := requestTimeout(c); ok {
			respond(c, handler, time.Now().Add(timeout))
		}
	}
}

type dqlTimeoutScope int

const (
	dqlPreparationTimeout dqlTimeoutScope = iota
	dqlExplicitTransportTimeout
)

func newDQLResponseMiddleware(scope dqlTimeoutScope) func(*gin.Context, gin.HandlerFunc, time.Time) {
	bufPool := &BufferPool{}
	return func(c *gin.Context, handler gin.HandlerFunc, deadline time.Time) {
		parentCtx := c.Request.Context()
		ctx := parentCtx
		cancel := func() {}
		if !deadline.IsZero() {
			ctx, cancel = context.WithDeadline(parentCtx, deadline)
		}
		defer cancel()
		c.Request = c.Request.WithContext(ctx)
		buffer := bufPool.Get()
		buffer.Reset()
		writer := newDQLResponseWriter(ctx, buffer)
		writer.encodeComplete = scope == dqlExplicitTransportTimeout
		defer func() {
			writer.Close() // Detach under the recorder lock before reuse by another request.
			bufPool.Put(buffer)
		}()
		fail := func(status int) {
			c.Abort()
			c.Set(HTTPReturnCode, status)
			if status == http.StatusRequestTimeout {
				c.Set(HTTPReturnCode, merr.TimeoutCode)
				c.Set(HTTPReturnMessage, "request timeout")
			}
			if c.Writer.Written() {
				AbortHTTPResponse(c)
				return
			}
			body := gin.H{HTTPReturnCode: status}
			if status == http.StatusRequestTimeout {
				body = gin.H{HTTPReturnCode: merr.TimeoutCode, HTTPReturnMessage: "request timeout"}
			}
			HTTPAbortReturn(c, status, body)
		}
		defer func() {
			if p := recover(); p != nil {
				fail(http.StatusInternalServerError)
				panic(p) // Gin logs the panic; the outer wrapper aborts committed responses.
			}
		}()
		stopRequest := func(err error) {
			if err == context.Canceled {
				c.Set(HTTPReturnCode, merr.CanceledCode)
				c.Set(HTTPReturnMessage, err.Error())
				AbortHTTPResponse(c) // Cancellation is not a timeout; do not send a 408 envelope.
				return
			}
			fail(http.StatusRequestTimeout)
		}
		if err := contextutil.ErrOrDeadlineExceeded(ctx); err != nil {
			stopRequest(err)
			return
		}
		child := c.Copy()
		child.Request, child.Writer = c.Request, writer
		finished := make(chan any, 1)
		go func() {
			defer func() { finished <- recover() }()
			handler(child)
		}()
		select {
		case <-ctx.Done():
			stopRequest(ctx.Err())
			return
		case panicValue := <-finished:
			propagateTimeoutContextKeys(c, child)
			if child.IsAborted() {
				c.Abort()
			}
			if panicValue != nil {
				panic(panicValue)
			}
		}
		// Resolve completion/deadline races before leaving the preparation phase.
		if err := contextutil.ErrOrDeadlineExceeded(ctx); err != nil {
			stopRequest(err)
			return
		}
		if writer.renderErr != nil {
			fail(http.StatusInternalServerError)
			return
		}
		responseCtx := ctx
		if scope == dqlPreparationTimeout {
			// Search and Query stream outside their preparation timeout.
			cancel()
			responseCtx = parentCtx
			c.Request = c.Request.WithContext(parentCtx)
		}
		if scope == dqlPreparationTimeout && writer.result == nil {
			if err := writer.CommitTo(c.Writer); err != nil {
				AbortHTTPResponse(c)
			}
			return
		}
		for key, values := range writer.Header() {
			c.Writer.Header()[key] = values
		}
		c.Writer.WriteHeader(writer.Status())
		var err error
		if scope == dqlExplicitTransportTimeout {
			body := writer.encoded
			if body == nil {
				body = buffer.Bytes() // Responses rendered by Gin's JSON helpers.
			}
			err = writeDQLTransportResponse(responseCtx, c.Writer, body)
		} else {
			err = writeDQLJSON(responseCtx, c.Writer, writer.result, dqlJSONBatchRows)
		}
		if ctxErr := contextutil.ErrOrDeadlineExceeded(responseCtx); ctxErr != nil {
			stopRequest(ctxErr)
		} else if err != nil {
			mlog.Warn(responseCtx, "failed to encode or write DQL response", mlog.Err(err))
			fail(http.StatusInternalServerError)
		}
	}
}

func writeDQLTransportResponse(ctx context.Context, w http.ResponseWriter, body []byte) error {
	if err := contextutil.ErrOrDeadlineExceeded(ctx); err != nil {
		return err
	}
	// Gin's Flush method drops transport errors. Write through Gin to commit
	// its headers, then flush the underlying writer with error reporting.
	transport := w
	if unwrapper, ok := w.(interface{ Unwrap() http.ResponseWriter }); ok {
		transport = unwrapper.Unwrap()
	}
	controller := http.NewResponseController(transport)
	// Keep cancellation active through write, flush, and any compression
	// trailer. Wait for the callback so it cannot outlive the ResponseWriter.
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(interrupted)
		_ = controller.SetWriteDeadline(time.Unix(1, 0))
	})
	defer func() {
		if !stop() {
			<-interrupted
		}
	}()
	n, err := w.Write(body)
	if err != nil {
		return err
	}
	if n != len(body) {
		return io.ErrShortWrite
	}
	// A complete body lets compression apply its minimum size before it
	// closes the encoder and flushes the underlying transport.
	for cur := transport; cur != nil; {
		if finisher, ok := cur.(interface{ FinishResponse() error }); ok {
			return finisher.FinishResponse()
		}
		unwrapper, ok := cur.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			break
		}
		cur = unwrapper.Unwrap()
	}
	return controller.Flush()
}
