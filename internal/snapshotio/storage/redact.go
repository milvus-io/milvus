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

package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const redactedPlaceholder = "<redacted>"

// RedactExternalErrorText prepares a storage error for logs and protobuf strings.
func RedactExternalErrorText(text, externalSpec string) string {
	if text == "" {
		return text
	}
	return sanitizeExternalMessage(text, newExternalErrorReplacer(externalSpec))
}

func sanitizeExternalMessage(text string, replacer *strings.Replacer) string {
	if replacer != nil {
		text = replacer.Replace(text)
	}
	// Storage errors must be encodable in protobuf even without a spec.
	return strings.ToValidUTF8(text, "\uFFFD")
}

// RedactExternalError preserves the error classification without retaining a
// secret-bearing cause that could reappear in verbose logs.
func RedactExternalError(err error, externalSpec string) error {
	if err == nil {
		return nil
	}
	replacer := newExternalErrorReplacer(externalSpec)
	rawMsg := err.Error()
	sanitized := sanitizeExternalMessage(rawMsg, replacer)
	if sanitized == rawMsg {
		if replacer == nil {
			return err
		}
		verbose := fmt.Sprintf("%+v", err)
		if replacer.Replace(verbose) == verbose {
			return err
		}
	}
	code := merr.Code(err)
	if code == merr.CanceledCode && errors.Is(err, context.Canceled) {
		return wrapSanitizedContextError(context.Canceled, sanitized)
	}
	if code == merr.TimeoutCode && errors.Is(err, context.DeadlineExceeded) {
		return wrapSanitizedContextError(context.DeadlineExceeded, sanitized)
	}
	status := merr.Status(err)
	status.Reason = sanitized
	status.Detail = sanitized
	return merr.Error(status)
}

func wrapSanitizedContextError(sentinel error, sanitized string) error {
	prefix := strings.TrimSuffix(sanitized, ": "+sentinel.Error())
	if prefix == "" || prefix == sentinel.Error() {
		return sentinel
	}
	return merr.Wrap(sentinel, prefix)
}

func newExternalErrorReplacer(externalSpec string) *strings.Replacer {
	if strings.TrimSpace(externalSpec) == "" {
		return nil
	}
	secrets := make(map[string]struct{})
	secrets[redactedPlaceholder] = struct{}{}
	add := func(value string) {
		if value != "" {
			secrets[value] = struct{}{}
			secrets[url.QueryEscape(value)] = struct{}{}
			quoted := strconv.Quote(value)
			secrets[quoted[1:len(quoted)-1]] = struct{}{}
		}
	}
	add(externalSpec)
	add(strings.TrimSpace(externalSpec))

	var spec struct {
		Extfs map[string]json.RawMessage `json:"extfs"`
	}
	if json.Unmarshal([]byte(externalSpec), &spec) == nil {
		for key, raw := range spec.Extfs {
			var value string
			if !externalspec.IsSecretExtfsKey(key) || json.Unmarshal(raw, &value) != nil {
				continue
			}
			add(value)
			trimmed := strings.TrimSpace(value)
			add(trimmed)
			if strings.EqualFold(key, snapshotExtfsKeySourceSAS) {
				add(strings.TrimPrefix(trimmed, "?"))
			}
		}
	}

	// Preserve existing placeholders and replace overlapping credentials longest
	// first, without rescanning placeholders.
	values := slices.SortedFunc(maps.Keys(secrets), func(a, b string) int { return len(b) - len(a) })
	pairs := make([]string, 0, len(values)*2)
	for _, value := range values {
		pairs = append(pairs, value, redactedPlaceholder)
	}
	return strings.NewReplacer(pairs...)
}
