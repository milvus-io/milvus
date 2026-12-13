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

// Command explain prints the plan a running Milvus would use for a request,
// using the RESTful explain_dql API. It only uses the standard library, so it
// builds without cgo and without the server's packages.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"
)

const explainPath = "/v2/vectordb/entities/explain_dql"

const usage = `Usage: explain [flags]

Reads one JSON object from -file or stdin and prints the plan that Milvus
would use for it, from POST <address>` + explainPath + `.

The object is either a raw request body for the -op operation, as sent to
/v2/vectordb/entities/search, or a complete explain request that already has
an "<op>" key. A raw body is sent as {"<op>": <body>} and a complete request
as it is. A passed -format sets the "format" member of either, even with an
empty value. Otherwise the request's own format applies, and the server's
default (json) when it has none.

Examples:
  explain -address http://localhost:19530 -token root:Milvus -format text -file search.json
  echo '{"search":{"collectionName":"books","data":[[0.1,0.2]],"limit":3}}' | explain

Flags:
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

// run executes the command and returns the process exit status.
func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("explain", flag.ContinueOnError)
	address := flags.String("address", "http://localhost:19530", "base URL of the Milvus RESTful API")
	token := flags.String("token", "", "token sent as \"Authorization: Bearer <token>\", e.g. root:Milvus")
	// format stays nil unless -format is passed; an explicit -format "" is
	// sent as is and the server treats it as its default.
	var format *string
	flags.Func("format", "output format (json or text); when passed, replaces the request's format", func(value string) error {
		format = &value
		return nil
	})
	op := flags.String("op", "search", "operation to explain")
	file := flags.String("file", "-", "file holding the request, - for stdin")
	// Report parse errors in one line below instead of the flag package's
	// error plus usage.
	flags.SetOutput(io.Discard)
	if err := flags.Parse(args); err != nil {
		if err == flag.ErrHelp {
			flags.SetOutput(stderr)
			fmt.Fprint(stderr, usage)
			flags.PrintDefaults()
			return 0
		}
		fmt.Fprintln(stderr, err)
		return 1
	}
	if flags.NArg() > 0 {
		fmt.Fprintf(stderr, "unexpected argument %q, use -file to read the request from a file\n", flags.Arg(0))
		return 1
	}
	if err := explain(*address, *token, format, *op, *file, stdin, stdout); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func explain(address, token string, format *string, op, file string, stdin io.Reader, stdout io.Writer) error {
	input, err := readInput(file, stdin)
	if err != nil {
		return err
	}
	body, err := requestBody(input, op, format)
	if err != nil {
		return err
	}
	data, err := post(strings.TrimRight(address, "/")+explainPath, token, body)
	if err != nil {
		return err
	}
	// Text plans arrive as a JSON string, JSON plans as an object.
	var text string
	if json.Unmarshal(data, &text) == nil {
		_, err = io.WriteString(stdout, text)
		return err
	}
	var out bytes.Buffer
	if err := json.Indent(&out, data, "", "  "); err != nil {
		return err
	}
	out.WriteByte('\n')
	_, err = out.WriteTo(stdout)
	return err
}

func readInput(file string, stdin io.Reader) ([]byte, error) {
	if file == "-" {
		return io.ReadAll(stdin)
	}
	f, err := os.OpenFile(file, os.O_RDONLY, 0) // #nosec G703 -- Read the request file explicitly selected by the CLI caller.
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}

// requestBody returns the explain request for input. An input with an op key
// is already an explain request; any other object is the op's request body.
// A non-nil format sets the top-level "format" member. The server validates
// op and format, and keys such as "Format" are forwarded rather than
// interpreted, so a complete request sent without -format behaves the same
// here as through curl.
func requestBody(input []byte, op string, format *string) ([]byte, error) {
	var members map[string]json.RawMessage
	if err := json.Unmarshal(input, &members); err != nil {
		return nil, fmt.Errorf("the request must be a JSON object: %w", err)
	}
	if members == nil { // JSON null decodes without an error
		return nil, fmt.Errorf("the request must be a JSON object, got null")
	}
	if _, ok := members[op]; ok {
		if format == nil {
			return input, nil
		}
	} else {
		members = map[string]json.RawMessage{op: input}
	}
	if format != nil {
		members["format"], _ = json.Marshal(*format) // a string always encodes
	}
	return encodeObject(members), nil
}

// encodeObject writes the members in key order with their values as they
// were read. json.Marshal would compact and HTML-escape the values.
func encodeObject(members map[string]json.RawMessage) []byte {
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, key := range slices.Sorted(maps.Keys(members)) {
		if i > 0 {
			buf.WriteByte(',')
		}
		name, _ := json.Marshal(key) // a string always encodes
		buf.Write(name)
		buf.WriteByte(':')
		buf.Write(members[key])
	}
	buf.WriteByte('}')
	return buf.Bytes()
}

// post sends the explain request and returns the data of a successful response.
func post(url, token string, body []byte) (json.RawMessage, error) {
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body)) // #nosec G704 -- The CLI caller selects the Milvus server with -address.
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(req) // #nosec G704 -- Send this CLI request to the user-selected server.
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	// Milvus reports errors in the same JSON shape, also with HTTP 401, 403,
	// 408 and 429.
	var ret struct {
		Code    *int            `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(payload, &ret); err != nil || ret.Code == nil {
		return nil, fmt.Errorf("unexpected response (HTTP %d): %s", resp.StatusCode, bytes.TrimSpace(payload))
	}
	if *ret.Code != 0 {
		return nil, fmt.Errorf("explain failed (code %d): %s", *ret.Code, ret.Message)
	}
	// A plan is a JSON string (text) or a JSON object.
	data := bytes.TrimSpace(ret.Data)
	if resp.StatusCode != http.StatusOK || len(data) == 0 || (data[0] != '"' && data[0] != '{') {
		return nil, fmt.Errorf("unexpected response (HTTP %d): %s", resp.StatusCode, bytes.TrimSpace(payload))
	}
	return data, nil
}
