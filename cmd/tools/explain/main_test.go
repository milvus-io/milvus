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

package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

const (
	// rawSearch is a search body as /v2/vectordb/entities/search takes it,
	// with whitespace and characters that json.Marshal would rewrite.
	rawSearch = `{
  "dbName": "db1", "collectionName": "books",
  "data": [[0.1, 0.2]], "filter": "id > 10 && id < 9007199254740993", "limit": 3
}
`
	jsonPlan    = `{"code":0,"data":{"version":1,"plan_type":"vector_search","output_fields":[{"id":100,"name":"id"}]}}`
	jsonPlanOut = "{\n  \"version\": 1,\n  \"plan_type\": \"vector_search\",\n  \"output_fields\": [\n    {\n      \"id\": 100,\n      \"name\": \"id\"\n    }\n  ]\n}\n"
	textPlan    = `{"code":0,"data":"plan: vector_search\nfilter:\n  unary_range GreaterThan id 10\n"}`
	textPlanOut = "plan: vector_search\nfilter:\n  unary_range GreaterThan id 10\n"
)

// notOneOperation is the server's message for an envelope that does not hold
// exactly one "search" operation; keys are the operations it found.
func notOneOperation(keys string) string {
	return `explain_dql accepts "format" plus exactly one operation, and only "search" is supported; got operations [` + keys + `]: invalid parameter`
}

// apiError is the server's answer to a request it refuses.
func apiError(code int, message string) string {
	return `{"code":` + strconv.Itoa(code) + `,"message":` + strconv.Quote(message) + `}`
}

// fakeServer records the requests it receives and answers each one with the
// same status and body.
type fakeServer struct {
	url    string
	status int
	answer string

	mu       sync.Mutex
	requests []*http.Request
	bodies   [][]byte
}

func newFakeServer(t *testing.T, status int, answer string) *fakeServer {
	s := &fakeServer{status: status, answer: answer}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.requests = append(s.requests, r)
		s.bodies = append(s.bodies, body)
		s.mu.Unlock()
		w.WriteHeader(s.status)
		io.WriteString(w, s.answer)
	}))
	t.Cleanup(srv.Close)
	s.url = srv.URL
	return s
}

// only returns the single request the server received.
func (s *fakeServer) only(t *testing.T) (*http.Request, string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.requests) != 1 {
		t.Fatalf("server received %d requests, want 1", len(s.requests))
	}
	return s.requests[0], string(s.bodies[0])
}

func (s *fakeServer) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.requests)
}

func writeFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "request.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

type result struct {
	stdout, stderr string
	code           int
}

func runCLI(stdin string, args ...string) result {
	var stdout, stderr bytes.Buffer
	code := run(args, strings.NewReader(stdin), &stdout, &stderr)
	return result{stdout.String(), stderr.String(), code}
}

func expect(t *testing.T, got, want result) {
	t.Helper()
	if got != want {
		t.Fatalf("got exit %d\nstdout: %q\nstderr: %q\nwant exit %d\nstdout: %q\nstderr: %q",
			got.code, got.stdout, got.stderr, want.code, want.stdout, want.stderr)
	}
}

func expectBody(t *testing.T, s *fakeServer, want string) {
	t.Helper()
	if _, got := s.only(t); got != want {
		t.Fatalf("server received body\n%s\nwant\n%s", got, want)
	}
}

func TestRequest(t *testing.T) {
	const envelopeText = `{ "search": {"collectionName":"books","data":[[0.1,0.2]],"limit":9007199254740993},  "format": "text" }`
	const searchMember = `{"collectionName":"books","data":[[0.1,0.2]],"limit":9007199254740993}`

	t.Run("raw search file is wrapped under search", func(t *testing.T) {
		s := newFakeServer(t, http.StatusOK, jsonPlan)
		got := runCLI("", "-address", s.url, "-file", writeFile(t, rawSearch))
		expect(t, got, result{stdout: jsonPlanOut})
		req, body := s.only(t)
		if body != `{"search":`+rawSearch+`}` {
			t.Fatalf("server received body\n%s", body)
		}
		if req.Method != http.MethodPost || req.URL.Path != explainPath {
			t.Fatalf("server received %s %s", req.Method, req.URL.Path)
		}
		if ct := req.Header.Get("Content-Type"); ct != "application/json" {
			t.Fatalf("Content-Type = %q", ct)
		}
	})

	t.Run("raw search from stdin with -format text", func(t *testing.T) {
		s := newFakeServer(t, http.StatusOK, textPlan)
		got := runCLI(rawSearch, "-address", s.url, "-format", "text")
		expect(t, got, result{stdout: textPlanOut})
		expectBody(t, s, `{"format":"text","search":`+rawSearch+`}`)
	})

	t.Run("raw search with explicit empty -format", func(t *testing.T) {
		s := newFakeServer(t, http.StatusOK, jsonPlan)
		got := runCLI(rawSearch, "-address", s.url, "-format", "")
		expect(t, got, result{stdout: jsonPlanOut})
		expectBody(t, s, `{"format":"","search":`+rawSearch+`}`)
	})

	t.Run("envelope is sent byte for byte and its format is honored", func(t *testing.T) {
		s := newFakeServer(t, http.StatusOK, textPlan)
		got := runCLI("", "-address", s.url, "-file", writeFile(t, envelopeText))
		expect(t, got, result{stdout: textPlanOut})
		expectBody(t, s, envelopeText)
	})

	t.Run("-format json overrides the file's format", func(t *testing.T) {
		s := newFakeServer(t, http.StatusOK, jsonPlan)
		got := runCLI(envelopeText, "-address", s.url, "-format", "json")
		expect(t, got, result{stdout: jsonPlanOut})
		expectBody(t, s, `{"format":"json","search":`+searchMember+`}`)
	})

	t.Run("explicit empty -format overrides the file's format", func(t *testing.T) {
		s := newFakeServer(t, http.StatusOK, jsonPlan)
		got := runCLI(envelopeText, "-address", s.url, "-format", "")
		expect(t, got, result{stdout: jsonPlanOut})
		expectBody(t, s, `{"format":"","search":`+searchMember+`}`)
	})

	t.Run("case-variant Format key is forwarded, not interpreted", func(t *testing.T) {
		const envelope = `{"Format":"text","search":` + searchMember + `}`
		message := notOneOperation("Format, search")
		rejected := result{stderr: "explain failed (code 1100): " + message + "\n", code: 1}

		s := newFakeServer(t, http.StatusOK, apiError(1100, message))
		expect(t, runCLI(envelope, "-address", s.url, "-format", "json"), rejected)
		expectBody(t, s, `{"Format":"text","format":"json","search":`+searchMember+`}`)

		s = newFakeServer(t, http.StatusOK, apiError(1100, message))
		expect(t, runCLI(envelope, "-address", s.url), rejected)
		expectBody(t, s, envelope)
	})

	t.Run("-op is not validated by the client", func(t *testing.T) {
		message := notOneOperation("query")
		s := newFakeServer(t, http.StatusOK, apiError(1100, message))
		got := runCLI(rawSearch, "-address", s.url, "-op", "query")
		expect(t, got, result{stderr: "explain failed (code 1100): " + message + "\n", code: 1})
		expectBody(t, s, `{"query":`+rawSearch+`}`)
	})

	t.Run("-token is sent as a bearer token", func(t *testing.T) {
		s := newFakeServer(t, http.StatusOK, jsonPlan)
		expect(t, runCLI(rawSearch, "-address", s.url, "-token", "root:Milvus"), result{stdout: jsonPlanOut})
		if req, _ := s.only(t); req.Header.Get("Authorization") != "Bearer root:Milvus" {
			t.Fatalf("Authorization = %q", req.Header.Get("Authorization"))
		}

		s = newFakeServer(t, http.StatusOK, jsonPlan)
		expect(t, runCLI(rawSearch, "-address", s.url), result{stdout: jsonPlanOut})
		if req, _ := s.only(t); req.Header.Values("Authorization") != nil {
			t.Fatalf("Authorization = %q, want none", req.Header.Values("Authorization"))
		}
	})

	t.Run("trailing slash in -address", func(t *testing.T) {
		s := newFakeServer(t, http.StatusOK, jsonPlan)
		expect(t, runCLI(rawSearch, "-address", s.url+"/"), result{stdout: jsonPlanOut})
		if req, _ := s.only(t); req.URL.Path != explainPath {
			t.Fatalf("path = %q", req.URL.Path)
		}
	})
}

func TestResponseErrors(t *testing.T) {
	cases := []struct {
		name   string
		status int
		answer string
		stderr string
	}{
		{"API error", http.StatusOK, `{"code":1101,"message":"topk is required: missing parameter"}`, "explain failed (code 1101): topk is required: missing parameter\n"},
		{"HTTP 401", http.StatusUnauthorized, `{"code":1800,"message":"user hasn't authenticated"}`, "explain failed (code 1800): user hasn't authenticated\n"},
		{"HTTP 429", http.StatusTooManyRequests, `{"code":4,"message":"too many concurrent requests, queue is full"}`, "explain failed (code 4): too many concurrent requests, queue is full\n"},
		{"non-JSON HTTP 502", http.StatusBadGateway, "<html>bad gateway</html>\n", "unexpected response (HTTP 502): <html>bad gateway</html>\n"},
		{"success without data", http.StatusOK, `{"code":0}`, "unexpected response (HTTP 200): {\"code\":0}\n"},
		// a plan is a JSON string or a JSON object
		{"data is a boolean", http.StatusOK, `{"code":0,"data":false}`, "unexpected response (HTTP 200): {\"code\":0,\"data\":false}\n"},
		{"data is a number", http.StatusOK, `{"code":0,"data":1}`, "unexpected response (HTTP 200): {\"code\":0,\"data\":1}\n"},
		{"data is an array", http.StatusOK, `{"code":0,"data":[1]}`, "unexpected response (HTTP 200): {\"code\":0,\"data\":[1]}\n"},
		{"data is null", http.StatusOK, `{"code":0,"data":null}`, "unexpected response (HTTP 200): {\"code\":0,\"data\":null}\n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := newFakeServer(t, c.status, c.answer)
			expect(t, runCLI(rawSearch, "-address", s.url), result{stderr: c.stderr, code: 1})
		})
	}

	t.Run("connection refused", func(t *testing.T) {
		srv := httptest.NewServer(http.NotFoundHandler())
		srv.Close()
		got := runCLI(rawSearch, "-address", srv.URL)
		if got.code != 1 || got.stdout != "" || !strings.Contains(got.stderr, "connection refused") {
			t.Fatalf("got %+v", got)
		}
	})
}

func TestInputErrors(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.json")
	// stderr is matched by prefix: the rest is the standard library's wording.
	cases := []struct {
		name   string
		args   []string
		stdin  string
		stderr string
	}{
		{"missing file", []string{"-file", missing}, "", "open " + missing + ": "},
		{"invalid JSON", nil, "{", "the request must be a JSON object: "},
		{"null", nil, "null", "the request must be a JSON object, got null\n"},
		{"array", nil, "[1]", "the request must be a JSON object: "},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := newFakeServer(t, http.StatusOK, jsonPlan)
			got := runCLI(c.stdin, append([]string{"-address", s.url}, c.args...)...)
			if got.code != 1 || got.stdout != "" || !strings.HasPrefix(got.stderr, c.stderr) || strings.Count(got.stderr, "\n") != 1 {
				t.Fatalf("got %+v, want exit 1, empty stdout and one stderr line starting %q", got, c.stderr)
			}
			if n := s.count(); n != 0 {
				t.Fatalf("server received %d requests, want 0", n)
			}
		})
	}
}

func TestFlags(t *testing.T) {
	t.Run("-h prints usage", func(t *testing.T) {
		got := runCLI("", "-h")
		if got.code != 0 || got.stdout != "" || !strings.HasPrefix(got.stderr, "Usage: explain [flags]") ||
			!strings.Contains(got.stderr, "-file search.json") || !strings.Contains(got.stderr, `| explain`) {
			t.Fatalf("got %+v", got)
		}
	})
	t.Run("unknown flag", func(t *testing.T) {
		expect(t, runCLI("", "-bogus"), result{stderr: "flag provided but not defined: -bogus\n", code: 1})
	})
	t.Run("positional argument", func(t *testing.T) {
		expect(t, runCLI("", "request.json"),
			result{stderr: "unexpected argument \"request.json\", use -file to read the request from a file\n", code: 1})
	})
}
