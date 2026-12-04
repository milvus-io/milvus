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
	"sort"
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func RedactExternalErrorText(text, externalSpec string) string {
	if text == "" {
		return text
	}
	replacer := newExternalErrorReplacer(externalSpec)
	if replacer == nil {
		return text
	}
	return replacer.Replace(text)
}

func SanitizeExternalErrorReason(err error, externalSpec string, maxLen int) string {
	if err == nil {
		return ""
	}
	reason := strings.TrimSpace(RedactExternalErrorText(err.Error(), externalSpec))
	if maxLen > 0 && len(reason) > maxLen {
		reason = reason[:maxLen]
	}
	return reason
}

func RedactExternalError(err error, externalSpec string) error {
	if err == nil {
		return nil
	}
	replacer := newExternalErrorReplacer(externalSpec)
	if replacer == nil {
		return err
	}
	rawMsg := err.Error()
	sanitized := replacer.Replace(rawMsg)
	if sanitized == rawMsg {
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
	secrets := externalSpecSecretValues(externalSpec)
	if len(secrets) == 0 {
		return nil
	}
	pairs := make([]string, 0, len(secrets)*2)
	for _, secret := range secrets {
		pairs = append(pairs, secret, "<redacted>")
	}
	return strings.NewReplacer(pairs...)
}

func externalSpecSecretValues(externalSpec string) []string {
	trimmedSpec := strings.TrimSpace(externalSpec)
	if trimmedSpec == "" {
		return nil
	}
	seen := make(map[string]struct{}, 8)
	values := make([]string, 0, 8)
	add := func(v string) {
		if v == "" {
			return
		}
		if _, ok := seen[v]; ok {
			return
		}
		seen[v] = struct{}{}
		values = append(values, v)
	}
	add(externalSpec)
	add(trimmedSpec)

	var topLevel map[string]json.RawMessage
	if err := json.Unmarshal([]byte(externalSpec), &topLevel); err == nil {
		for topKey, rawExtfs := range topLevel {
			if !strings.EqualFold(topKey, "extfs") {
				continue
			}
			var extfs map[string]json.RawMessage
			if err := json.Unmarshal(rawExtfs, &extfs); err != nil {
				continue
			}
			for key, rawVal := range extfs {
				lowerKey := strings.ToLower(key)
				if !externalspec.IsSecretExtfsKey(lowerKey) {
					continue
				}
				var value string
				if err := json.Unmarshal(rawVal, &value); err != nil {
					continue
				}
				add(value)
				trimmed := strings.TrimSpace(value)
				add(trimmed)
				if lowerKey == snapshotExtfsKeySourceSAS {
					add(strings.TrimPrefix(trimmed, "?"))
				}
			}
		}
	}

	sort.Slice(values, func(i, j int) bool {
		if len(values[i]) != len(values[j]) {
			return len(values[i]) > len(values[j])
		}
		return values[i] < values[j]
	})
	return values
}
