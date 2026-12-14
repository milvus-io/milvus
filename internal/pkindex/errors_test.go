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

package pkindex

import (
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestToMerrNil(t *testing.T) {
	assert.NoError(t, ToMerr(nil))
}

func TestToMerrPassesMerrThrough(t *testing.T) {
	in := merr.WrapErrCollectionNotFound("books")
	assert.Equal(t, in, ToMerr(in))
}

func TestToMerrCategories(t *testing.T) {
	// the context each call site adds must survive the translation, because at
	// a gRPC boundary the message is all the caller gets
	const context = "increment-7/000123.sst"

	for _, tc := range []struct {
		name     string
		category error
		wantCode int32
	}{
		{"corrupted", ErrCorrupted, merr.Code(merr.ErrDataIntegrity)},
		{"io", ErrIO, merr.Code(merr.ErrIoFailed)},
		{"unavailable", ErrUnavailable, merr.Code(merr.ErrServiceUnavailable)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := errors.Mark(errors.Newf("boom at %s", context), tc.category)
			got := ToMerr(in)
			require.Error(t, got)
			assert.Equal(t, tc.wantCode, merr.Code(got))
			assert.Contains(t, got.Error(), context)
		})
	}
}

// A category mark wins over a merr code inside the error.
func TestToMerrCategoryWinsOverInnerMerr(t *testing.T) {
	for _, tc := range []struct {
		name     string
		category error
		wantCode int32
	}{
		{"corrupted", ErrCorrupted, merr.Code(merr.ErrDataIntegrity)},
		{"io", ErrIO, merr.Code(merr.ErrIoFailed)},
		{"unavailable", ErrUnavailable, merr.Code(merr.ErrServiceUnavailable)},
	} {
		for _, inner := range []error{
			merr.WrapErrIoFailedReason("x"),
			merr.WrapErrIoKeyNotFound("k"),
		} {
			t.Run(tc.name, func(t *testing.T) {
				in := errors.Mark(errors.Wrap(inner, "ctx"), tc.category)
				got := ToMerr(in)
				require.Error(t, got)
				assert.Equal(t, tc.wantCode, merr.Code(got))
				assert.Equal(t, tc.category == ErrUnavailable, merr.IsRetryableErr(got))
			})
		}
	}
}

// An unmarked merr passes through with its own code.
func TestToMerrUnmarkedMerrKeepsCode(t *testing.T) {
	in := errors.Wrap(merr.WrapErrIoKeyNotFound("k"), "ctx")
	got := ToMerr(in)
	assert.Equal(t, merr.Code(merr.ErrIoKeyNotFound), merr.Code(got))
	assert.Equal(t, in, got)
}

// An error carrying no category is a pkindex bug rather than a condition the
// caller can act on, so it becomes ServiceInternal.
func TestToMerrUncategorized(t *testing.T) {
	in := errors.Wrapf(errors.New("generation is not frozen"), "generation %d", 7)
	got := ToMerr(in)
	require.Error(t, got)
	assert.Equal(t, merr.Code(merr.ErrServiceInternal), merr.Code(got))
	assert.Contains(t, got.Error(), "generation 7")
	assert.Contains(t, got.Error(), "not frozen")
}

func TestMarkRemoteExemptsPermanentErrors(t *testing.T) {
	permanent := []struct {
		name string
		err  error
		want error
	}{
		{"permission_denied", merr.WrapErrIoPermissionDenied("k", errors.New("denied")), merr.ErrIoPermissionDenied},
		{"bucket_not_found", merr.WrapErrIoBucketNotFound("b", errors.New("missing")), merr.ErrIoBucketNotFound},
		{"invalid_credentials", merr.WrapErrIoInvalidCredentials("k", errors.New("bad creds")), merr.ErrIoInvalidCredentials},
		{"entity_too_large", merr.WrapErrIoEntityTooLarge("k", errors.New("too large")), merr.ErrIoEntityTooLarge},
		{"invalid_argument", merr.WrapErrIoInvalidArgument("k", errors.New("bad arg")), merr.ErrIoInvalidArgument},
		{"invalid_range", merr.WrapErrIoInvalidRange("k", errors.New("bad range")), merr.ErrIoInvalidRange},
		{"parameter_invalid", merr.WrapErrParameterInvalidMsg("unsupported TLS version"), merr.ErrParameterInvalid},
		{"parameter_missing", merr.WrapErrParameterMissingMsg("SPN requires env"), merr.ErrParameterMissing},
	}
	for _, tc := range permanent {
		t.Run(tc.name, func(t *testing.T) {
			got := MarkRemote(tc.err, "op")
			require.False(t, errors.Is(got, ErrUnavailable), "permanent error must not be marked ErrUnavailable")
			require.True(t, errors.Is(got, tc.want))
			assert.Equal(t, merr.Code(tc.want), merr.Code(ToMerr(got)))
		})
	}

	// Transient/generic errors and ErrServiceInternal stay marked ErrUnavailable.
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"plain_error", errors.New("connection reset")},
		{"io_failed", merr.WrapErrIoFailedReason("transient")},
		{"service_internal", merr.WrapErrServiceInternalMsg("internal")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := MarkRemote(tc.err, "op")
			require.True(t, errors.Is(got, ErrUnavailable))
			assert.Equal(t, merr.Code(merr.ErrServiceUnavailable), merr.Code(ToMerr(got)))
		})
	}
}
