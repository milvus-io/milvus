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

package valueset

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// goldenCase is one case of testdata/golden_vectors.json, which all SDKs share.
// The file explains how members are written.
type goldenCase struct {
	Name    string `json:"name"`
	Type    string `json:"type"`
	Members []struct {
		Start  int64   `json:"start,string"`
		Count  int     `json:"count"`
		Step   int64   `json:"step,string"`
		Value  *string `json:"value"`
		Repeat int     `json:"repeat"`
		Prefix string  `json:"prefix"`
		Width  int     `json:"width"`
	} `json:"members"`
	MemberCount int    `json:"member_count"`
	Cardinality uint64 `json:"cardinality"`
	BodyLength  int    `json:"body_length"`
	BlobBase64  string `json:"blob_base64"`
	BlobSHA256  string `json:"blob_sha256"`
}

func TestGoldenVectors(t *testing.T) {
	payload, err := os.ReadFile("testdata/golden_vectors.json")
	require.NoError(t, err)
	var golden struct {
		Cases []goldenCase `json:"cases"`
	}
	require.NoError(t, json.Unmarshal(payload, &golden))
	require.Len(t, golden.Cases, 28)

	for _, tc := range golden.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			var ints []int64
			var strs []string
			for _, m := range tc.Members {
				if m.Value != nil {
					strs = append(strs, strings.Repeat(*m.Value, max(m.Repeat, 1)))
				}
				for i := 0; i < m.Count; i++ {
					value := m.Start + int64(i)*m.Step
					if tc.Type == "int64" {
						ints = append(ints, value)
					} else {
						strs = append(strs, fmt.Sprintf("%s%0*d", m.Prefix, m.Width, value))
					}
				}
			}
			require.Equal(t, tc.MemberCount, len(ints)+len(strs))

			var blob []byte
			if tc.Type == "int64" {
				blob, err = BuildSigned(ints)
			} else {
				blob, err = BuildString(strs)
			}
			require.NoError(t, err)
			require.Equal(t, tc.Cardinality, binary.LittleEndian.Uint64(blob[8:]))
			require.Equal(t, HeaderSize+tc.BodyLength, len(blob))
			sum := sha256.Sum256(blob)
			require.Equal(t, tc.BlobSHA256, hex.EncodeToString(sum[:]))
			if tc.BlobBase64 != "" {
				require.Equal(t, tc.BlobBase64, base64.StdEncoding.EncodeToString(blob))
			}
		})
	}
}

func TestBuildLeavesTheInputAlone(t *testing.T) {
	ints, strs := []int64{3, 1, 3, 2}, []string{"b", "a", "b"}
	intsBefore, strsBefore := slices.Clone(ints), slices.Clone(strs)
	_, err := BuildSigned(ints)
	require.NoError(t, err)
	_, err = BuildString(strs)
	require.NoError(t, err)
	require.Equal(t, intsBefore, ints)
	require.Equal(t, strsBefore, strs)
}

func TestNarrowIntegersKeepTheirSign(t *testing.T) {
	want, err := BuildSigned([]int64{math.MinInt8, -1, math.MaxInt8})
	require.NoError(t, err)
	got, err := BuildSigned([]int8{math.MaxInt8, -1, math.MinInt8})
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestBuildStringRejectsInvalidUTF8(t *testing.T) {
	_, err := BuildString([]string{"secret\xff", "ok"})
	require.ErrorContains(t, err, "member 0")
	require.NotContains(t, err.Error(), "secret")
}

func TestSizeLimit(t *testing.T) {
	// One value with the two offsets around it fills the body exactly. The server
	// has the same limit.
	const most = 128 * 1024 * 1024
	fits := strings.Repeat("x", most-2*4)
	blob, err := BuildString([]string{fits})
	require.NoError(t, err)
	require.Len(t, blob, HeaderSize+most)
	_, err = BuildString([]string{fits + "x"})
	require.ErrorContains(t, err, "more than the maximum")
	_, err = BuildString([]string{"a", fits, "z"})
	require.ErrorContains(t, err, "more than the maximum")
}
