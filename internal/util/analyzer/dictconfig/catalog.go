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

// Package dictconfig resolves immutable analyzer archive versions for
// FileResource registration and native analyzer construction.
package dictconfig

import (
	"encoding/json"
	"io"
	"math"
	"net/url"
	"regexp"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Metadata is the only part of a configured archive sent to native analyzers.
type Metadata struct {
	Kind   string `json:"kind"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type Archive struct {
	Metadata
	Filename string   `json:"filename"`
	URLs     []string `json:"urls"`
}

// Keep these pins in sync with the native analyzer's archive verification.
var shipped = map[string]Archive{
	"sudachi:20261015": {
		Filename: "sudachidict_core-20261015-py3-none-any.whl",
		Metadata: Metadata{
			Kind: "sudachi", Size: 76_937_301,
			SHA256: "6d7774b518e64c88a0578975d569590b3dae3b3c834f166486aa611879ee9d98",
		},
	},
	"kiwi:0.26.0": {
		Filename: "kiwi_model_v0.26.0_base.tgz",
		Metadata: Metadata{
			Kind: "kiwi", Size: 98_444_456,
			SHA256: "544210d3570ab29d7de1bc9b0f386a7bc1858c795a7ae0db7b0000671aabe198",
		},
	},
	"lindera:ipadic:2.7.0-20070801": {
		Filename: "mecab-ipadic-2.7.0-20070801.tar.gz",
		Metadata: Metadata{
			Kind: "lindera:ipadic", Size: 12_240_922,
			SHA256: "099e46e80d55e7c0d6906783aff713748e1ae90f46c5ef96ec153bbf09bf5550",
		},
	},
	"lindera:ipadic-neologd:0.0.7-20200820": {
		Filename: "mecab-ipadic-neologd-0.0.7-20200820.tar.gz",
		Metadata: Metadata{
			Kind: "lindera:ipadic-neologd", Size: 83_748_006,
			SHA256: "d55c02c204932858b179050554276a33364a9deffe15380ce7ac53edeb6a8ea2",
		},
	},
	"lindera:unidic:2.1.2": {
		Filename: "unidic-mecab-2.1.2.tar.gz",
		Metadata: Metadata{
			Kind: "lindera:unidic", Size: 140_515_741,
			SHA256: "24ac75fe4e44d973b55e65847c35fa4aec2db7a41a07b49ca125146db9fc1189",
		},
	},
	"lindera:ko-dic:2.1.1-20180720": {
		Filename: "mecab-ko-dic-2.1.1-20180720.tar.gz",
		Metadata: Metadata{
			Kind: "lindera:ko-dic", Size: 49_767_335,
			SHA256: "702ced21c6167e9d9aebc674ab5ee54af58d4443975f2940d37d0567c020591a",
		},
	},
	"lindera:cc-cedict:0.1.0-20200409": {
		Filename: "CC-CEDICT-MeCab-0.1.0-20200409.tar.gz",
		Metadata: Metadata{
			Kind: "lindera:cc-cedict", Size: 8_229_477,
			SHA256: "ed3cf9e3ec8a80647f0ec783dc09dad43b8ccad2e994f5eab6ff13a41d0916c8",
		},
	},
}

func Shipped(selector string) (Archive, bool) {
	archive, ok := shipped[selector]
	return archive, ok
}

func LinderaDownloadURLs(cfg *paramtable.ComponentParam) map[string][]string {
	group := &cfg.FunctionCfg.LinderaDownloadUrls
	urls := make(map[string][]string)
	// Older YAML files may omit the dotted keys. Only a full-key lookup
	// can find an environment override for a kind absent from the group.
	for _, archive := range shipped {
		kind, ok := strings.CutPrefix(archive.Kind, "lindera:")
		if !ok {
			continue
		}
		if raw := cfg.GetWithDefault(group.KeyPrefix+kind, ""); raw != "" {
			urls[kind] = paramtable.ParseAsStings(raw)
		}
	}
	// SaveGroup writes dotted overrides, including explicit empty values.
	for key, raw := range group.GetValue() {
		kind := strings.TrimPrefix(key, ".")
		if key == kind || urls[kind] == nil {
			urls[kind] = paramtable.ParseAsStings(raw)
		}
	}
	return urls
}

var (
	versionPattern = regexp.MustCompile(`^[a-z0-9]+([._-][a-z0-9]+)*$`)
	namePattern    = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]*$`)
	digestPattern  = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

func extension(kind string) string {
	switch kind {
	case "sudachi":
		return ".whl"
	case "kiwi":
		return ".tgz"
	case "lindera:ipadic", "lindera:ipadic-neologd", "lindera:ko-dic", "lindera:cc-cedict", "lindera:unidic":
		return ".tar.gz"
	}
	return ""
}

// Parse reads a YAML list of archives, supplied as JSON by the config loader.
// Keeping version strings in values preserves dots and underscores verbatim.
func Parse(value string) (map[string]Archive, error) {
	var entries []struct {
		Archive
		Version string `json:"version"`
	}
	if value != "" {
		decoder := json.NewDecoder(strings.NewReader(value))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&entries); err != nil || entries == nil || decoder.Decode(new(any)) != io.EOF {
			// Decoder errors may contain a mirror URL.
			return nil, merr.WrapErrParameterInvalidMsg("dictionary_versions requires a list of archives")
		}
	}
	versions := make(map[string]Archive, len(entries))
	filenames := make(map[string]bool, len(shipped)+len(entries))
	for _, a := range shipped {
		filenames[strings.ToLower(a.Filename)] = true
	}
	for _, entry := range entries {
		a := entry.Archive
		ext := extension(a.Kind)
		if ext == "" || !versionPattern.MatchString(entry.Version) {
			return nil, merr.WrapErrParameterInvalidMsg("invalid dictionary_versions kind or version")
		}
		selector := a.Kind + ":" + entry.Version
		if _, reserved := shipped[selector]; reserved {
			return nil, merr.WrapErrParameterInvalidMsg("dictionary_versions cannot override %s", selector)
		}
		if _, exists := versions[selector]; exists {
			return nil, merr.WrapErrParameterInvalidMsg("duplicate dictionary_versions entry for %s", selector)
		}
		if !namePattern.MatchString(a.Filename) || len(a.Filename) > 255 || !strings.HasSuffix(a.Filename, ext) || strings.Contains(a.Filename, "..") {
			return nil, merr.WrapErrParameterInvalidMsg("dictionary_versions %s requires a valid %s filename", selector, ext)
		}
		if a.Size <= 0 || a.Size >= math.MaxInt || !digestPattern.MatchString(a.SHA256) {
			return nil, merr.WrapErrParameterInvalidMsg("dictionary_versions %s requires size and lowercase SHA-256", selector)
		}
		name := strings.ToLower(a.Filename)
		if filenames[name] {
			return nil, merr.WrapErrParameterInvalidMsg("dictionary_versions %s requires a unique filename", selector)
		}
		for _, raw := range a.URLs {
			u, err := url.Parse(raw)
			if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
				return nil, merr.WrapErrParameterInvalidMsg("dictionary_versions %s requires HTTP or HTTPS URLs", selector)
			}
		}
		filenames[name] = true
		versions[selector] = a
	}
	return versions, nil
}
