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
	"math"
	"net/url"
	"regexp"
	"strconv"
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
	Filename string
	URLs     []string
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

// Parse reads the flattened ParamGroup. A version can itself contain dots,
// so only the last separator delimits the file property.
func Parse(values map[string]string) (map[string]Archive, error) {
	versions := make(map[string]Archive)
	for key, value := range values {
		last := strings.LastIndexByte(key, '.')
		if last <= 0 {
			return nil, merr.WrapErrParameterInvalidMsg("expected a dictionary_versions entry with a version and property")
		}
		family, version, _ := strings.Cut(key[:last], ".")
		if family == "lindera" {
			var kind string
			kind, version, _ = strings.Cut(version, ".")
			family += ":" + kind
		}
		if extension(family) == "" || !versionPattern.MatchString(version) {
			return nil, merr.WrapErrParameterInvalidMsg("invalid dictionary_versions kind or version")
		}
		selector := family + ":" + version
		if _, reserved := shipped[selector]; reserved {
			return nil, merr.WrapErrParameterInvalidMsg("dictionary_versions cannot override %s", selector)
		}
		a := versions[selector]
		a.Kind = family
		switch key[last+1:] {
		case "filename":
			a.Filename = value
		case "size":
			size, err := strconv.ParseInt(value, 10, 64)
			if err != nil || size <= 0 || size >= math.MaxInt {
				return nil, merr.WrapErrParameterInvalidMsg("dictionary_versions %s requires a positive byte size", selector)
			}
			a.Size = size
		case "sha256":
			a.SHA256 = value
		case "url":
			a.URLs = paramtable.ParseAsStings(value)
			for _, raw := range a.URLs {
				u, err := url.Parse(raw)
				if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
					return nil, merr.WrapErrParameterInvalidMsg("dictionary_versions %s requires HTTP or HTTPS URLs", selector)
				}
			}
		default:
			return nil, merr.WrapErrParameterInvalidMsg("unknown dictionary_versions property for %s", selector)
		}
		versions[selector] = a
	}

	filenames := make(map[string]bool, len(shipped)+len(versions))
	for _, a := range shipped {
		filenames[strings.ToLower(a.Filename)] = true
	}
	for selector, a := range versions {
		if !namePattern.MatchString(a.Filename) || len(a.Filename) > 255 || !strings.HasSuffix(a.Filename, extension(a.Kind)) || strings.Contains(a.Filename, "..") {
			return nil, merr.WrapErrParameterInvalidMsg("dictionary_versions %s requires a valid %s filename", selector, extension(a.Kind))
		}
		if a.Size == 0 || !digestPattern.MatchString(a.SHA256) {
			return nil, merr.WrapErrParameterInvalidMsg("dictionary_versions %s requires size and lowercase SHA-256", selector)
		}
		name := strings.ToLower(a.Filename)
		if filenames[name] {
			return nil, merr.WrapErrParameterInvalidMsg("dictionary_versions %s requires a unique filename", selector)
		}
		filenames[name] = true
	}
	return versions, nil
}
