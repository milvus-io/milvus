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

package storagev2

import "testing"

func TestHasCommittedManifestPath(t *testing.T) {
	cases := []struct {
		name       string
		descriptor string
		want       bool
	}{
		{name: "empty", descriptor: "", want: false},
		{name: "malformed plain string", descriptor: "manifest", want: false},
		{name: "malformed json", descriptor: "{", want: false},
		{name: "earliest version 0", descriptor: MarshalManifestPath("files/insert_log/1/2/3", ManifestEarliest), want: false},
		{name: "latest selector -1", descriptor: MarshalManifestPath("files/insert_log/1/2/3", -1), want: false},
		{name: "negative version", descriptor: MarshalManifestPath("files/insert_log/1/2/3", -42), want: false},
		{name: "empty base path", descriptor: MarshalManifestPath("", 1), want: false},
		{name: "whitespace base path", descriptor: MarshalManifestPath("   \t\n ", 1), want: false},
		{name: "valid committed revision 1", descriptor: MarshalManifestPath("files/insert_log/1/2/3", 1), want: true},
		{name: "valid committed revision with size", descriptor: CommittedManifestPath("files/insert_log/1/2/3", 7, 4096, "s3"), want: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := HasCommittedManifestPath(tc.descriptor); got != tc.want {
				t.Fatalf("HasCommittedManifestPath(%q) = %v, want %v", tc.descriptor, got, tc.want)
			}
		})
	}
}

func TestIsManifestOwnedStatsFiles(t *testing.T) {
	const base = "files/insert_log/100/1/42"
	cases := []struct {
		name       string
		basePath   string
		statPrefix string
		fieldID    int64
		files      []string
		want       bool
	}{
		{
			name:       "full manifest-owned text stats path",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{base + "/_stats/text_index.101/meta.json", base + "/_stats/text_index.101/500/1/index.v3"},
			want:       true,
		},
		{
			name:       "full manifest-owned json stats path",
			basePath:   base,
			statPrefix: JSONKeyStatPrefix,
			fieldID:    102,
			files:      []string{base + "/_stats/json_stats.102/shared_key_index/0", base + "/_stats/json_stats.102/shredding_data/0"},
			want:       true,
		},
		{
			name:       "V3 relative json filenames allowed",
			basePath:   base,
			statPrefix: JSONKeyStatPrefix,
			fieldID:    102,
			files:      []string{"meta.json", "shared_key_index/.managed.json_0", "shredding_data/0"},
			want:       true,
		},
		{
			name:       "clean bare text stats filename from upgraded v3.0 KV allowed",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{"index.v3", "index.bin"},
			want:       true,
		},
		{
			name:       "dot bare text stats filenames rejected",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{"."},
			want:       false,
		},
		{
			name:       "parent dot-dot bare text stats filename rejected",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{".."},
			want:       false,
		},
		{
			name:       "bare text stats filename with surrounding whitespace rejected",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{" index.v3"},
			want:       false,
		},
		{
			name:       "bare text stats filename with backslash rejected",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{`dir\index.v3`},
			want:       false,
		},
		{
			name:       "text_log relative external path rejected",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{"text_log/index.bin"},
			want:       false,
		},
		{
			name:       "relative text stats path without manifest prefix rejected",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{"500/1/index.v3"},
			want:       false,
		},
		{
			name:       "absolute local basePath with matching manifest-owned path",
			basePath:   "/tmp/milvus/insert_log/100/1/42",
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{"/tmp/milvus/insert_log/100/1/42/_stats/text_index.101/index.bin"},
			want:       true,
		},
		{
			name:       "legacy external text_log path rejected",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{"files/text_log/500/1/100/1/42/101/index.bin"},
			want:       false,
		},
		{
			name:       "legacy external json_stats path rejected",
			basePath:   base,
			statPrefix: JSONKeyStatPrefix,
			fieldID:    102,
			files:      []string{"files/json_stats/3/500/1/100/1/42/102/meta.json"},
			want:       false,
		},
		{
			name:       "legacy external json_key_index path rejected",
			basePath:   base,
			statPrefix: JSONKeyStatPrefix,
			fieldID:    102,
			files:      []string{"files/json_key_index/500/1/100/1/42/102/key"},
			want:       false,
		},
		{
			name:       "cross-segment _stats path rejected",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{base + "0/_stats/text_index.101/index.bin"},
			want:       false,
		},
		{
			name:       "wrong fieldID _stats path rejected",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{base + "/_stats/text_index.202/index.bin"},
			want:       false,
		},
		{
			name:       "absolute external path outside basePath rejected",
			basePath:   "/tmp/milvus/insert_log/100/1/42",
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{"/tmp/milvus/text_log/500/1/100/1/42/101/index.bin"},
			want:       false,
		},
		{
			name:       "object URI rejected",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{"s3://bucket/text_log/index.bin"},
			want:       false,
		},
		{
			name:       "parent traversal rejected",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{base + "/_stats/text_index.101/../other/index.bin"},
			want:       false,
		},
		{
			name:       "empty file entry rejected",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{""},
			want:       false,
		},
		{
			name:       "mixed manifest-owned and legacy external rejected",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{"meta.json", "files/text_log/index"},
			want:       false,
		},
		{
			name:       "root-prefixed non-manifest path rejected",
			basePath:   base,
			statPrefix: TextIndexStatPrefix,
			fieldID:    101,
			files:      []string{"files/external_stats/index.bin"},
			want:       false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsManifestOwnedStatsFiles(tc.basePath, tc.statPrefix, tc.fieldID, tc.files); got != tc.want {
				t.Fatalf("IsManifestOwnedStatsFiles(%q, %q, %d, %v) = %v, want %v",
					tc.basePath, tc.statPrefix, tc.fieldID, tc.files, got, tc.want)
			}
		})
	}
}
