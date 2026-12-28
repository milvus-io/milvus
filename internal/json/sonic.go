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

package json

import (
	gojson "encoding/json"
	"strconv"
	"strings"

	"github.com/bytedance/sonic"
)

var (
	json = sonic.ConfigStd
	// Marshal is exported from bytedance/sonic package.
	Marshal = json.Marshal
	// Unmarshal is exported from bytedance/sonic package.
	Unmarshal = json.Unmarshal
	// UnmarshalUseNumber decodes one complete document while preserving numeric literals.
	UnmarshalUseNumber = sonic.Config{UseNumber: true, CopyString: true, ValidateString: true}.Froze().Unmarshal
	// UnmarshalFromString decodes JSON text without an intermediate byte slice.
	UnmarshalFromString = json.UnmarshalFromString
	// MarshalIndent is exported from bytedance/sonic package.
	MarshalIndent = json.MarshalIndent
	// NewDecoder is exported from bytedance/sonic package.
	NewDecoder = json.NewDecoder
	// NewEncoder is exported from bytedance/sonic package.
	NewEncoder = json.NewEncoder
	// Valid is exported from bytedance/sonic package.
	Valid = json.Valid
)

type (
	Delim      = gojson.Delim
	Decoder    = gojson.Decoder
	Number     = gojson.Number
	RawMessage = gojson.RawMessage
)

// HasLoneSurrogate detects unpaired JSON surrogate escapes before decoding can replace them with U+FFFD.
func HasLoneSurrogate(raw string) bool {
	if !strings.Contains(raw, `\u`) {
		return false
	}
	for i := 0; i+5 < len(raw); i++ {
		if raw[i] != '\\' || raw[i+1] != 'u' {
			continue
		}
		// A backslash that is itself escaped does not start an escape.
		backslashes := 0
		for j := i - 1; j >= 0 && raw[j] == '\\'; j-- {
			backslashes++
		}
		if backslashes%2 == 1 {
			continue
		}
		code, err := strconv.ParseUint(raw[i+2:i+6], 16, 32)
		if err != nil {
			continue
		}
		if code < 0xD800 || code > 0xDFFF {
			continue
		}
		if code >= 0xDC00 {
			// a low surrogate can never come first
			return true
		}
		// a high surrogate must be followed by a low one
		if i+11 >= len(raw) || raw[i+6] != '\\' || raw[i+7] != 'u' {
			return true
		}
		low, err := strconv.ParseUint(raw[i+8:i+12], 16, 32)
		if err != nil || low < 0xDC00 || low > 0xDFFF {
			return true
		}
		i += 11
	}
	return false
}
