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

package canalyzer

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVisitTokenTexts(t *testing.T) {
	a, err := NewAnalyzer(`{"tokenizer":"whitespace"}`, "")
	require.NoError(t, err)
	defer a.Destroy()

	for _, tc := range []struct {
		name string
		text string
	}{
		{"no tokens", "  "},
		{"embedded NUL and UTF-8", "one\x00two 合同 🙂 合同"},
		{"full offset table", strings.Repeat("a ", 2048)},
		{"multiple batches", strings.Repeat("a b c ", 2000)},
		{"full byte buffer", strings.Repeat("b", 16*1024) + " end"},
		{"overflow after prefix", "first " + strings.Repeat("x", 16*1024) + " last"},
		{"oversized first token", strings.Repeat("词", 16384) + " tail"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream, err := a.NewTokenStream(tc.text)
			require.NoError(t, err)
			defer stream.Destroy()

			got := make([]string, 0)
			err = stream.(*CTokenStream).VisitTokenTexts(func(token string) {
				got = append(got, strings.Clone(token))
			})
			require.NoError(t, err)
			require.Equal(t, strings.Fields(tc.text), got)
		})
	}
}

// Compare the same native analyzer and input, varying only token retrieval.
func BenchmarkTokenTextIteration(b *testing.B) {
	a, err := NewAnalyzer(`{"tokenizer":"whitespace"}`, "")
	require.NoError(b, err)
	defer a.Destroy()
	text := strings.Repeat("合同 payment ", 1000)

	for _, method := range []string{"per-token", "batch"} {
		b.Run(method, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				stream, err := a.NewTokenStream(text)
				if err != nil {
					b.Fatal(err)
				}
				size := 0
				visit := func(token string) { size += len(token) }
				if method == "batch" {
					err = stream.(*CTokenStream).VisitTokenTexts(visit)
				} else {
					for stream.Advance() {
						visit(stream.Token())
					}
				}
				stream.Destroy()
				if err != nil || size != 1000*len("合同payment") {
					b.Fatalf("read %d token bytes, err=%v", size, err)
				}
			}
		})
	}
}
