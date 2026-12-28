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

package typeutil

import (
	"strconv"
	"strings"
	"unicode/utf8"
	"unsafe"
)

// AddOne add one to last byte in string, on empty string return empty
// it helps with key iteration upper bound
func AddOne(data string) string {
	if len(data) == 0 {
		return data
	}
	datab := []byte(data)
	if datab[len(datab)-1] != 255 {
		datab[len(datab)-1]++
	} else {
		datab = append(datab, byte(0))
	}
	return string(datab)
}

// After get substring after sub string.
func After(str string, sub string) string {
	pos := strings.LastIndex(str, sub)
	if pos == -1 {
		return ""
	}
	adjustedPos := pos + len(sub)
	if adjustedPos >= len(str) {
		return ""
	}
	return str[adjustedPos:]
}

// AfterN Split slices After(str) into all substrings separated by sep
func AfterN(str string, sub string, sep string) []string {
	return strings.Split(After(str, sub), sep)
}

/* #nosec G103 */
func UnsafeStr2bytes(s string) []byte {
	x := (*[2]uintptr)(unsafe.Pointer(&s))
	b := [3]uintptr{x[0], x[1], x[1]}
	return *(*[]byte)(unsafe.Pointer(&b))
}

/* #nosec G103 */
func UnsafeBytes2str(b []byte) string {
	return *(*string)(unsafe.Pointer(&b))
}

func IsUTF8(s string) bool {
	return utf8.ValidString(s)
}

func IsUTF8Bytes(b []byte) bool {
	return utf8.Valid(b)
}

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
