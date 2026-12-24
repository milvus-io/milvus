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
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	milvusstorage "github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRedactExternalErrorText(t *testing.T) {
	t.Run("handles mixed case keys and strips leading question mark on SAS token", func(t *testing.T) {
		spec := `{"EXTFS":{"Access_Key_Id":"AK_CASE","Access_Key_Value":"AK_CASE_SECRET","Source_Sas_Token":"?sv=2024-08-04&sig=SAS_SECRET"}}`
		raw := "failed with ak=AK_CASE sk=AK_CASE_SECRET url=https://acct.blob.core.windows.net/c/b?sv=2024-08-04&sig=SAS_SECRET query=sv=2024-08-04&sig=SAS_SECRET"

		redacted := RedactExternalErrorText(raw, spec)
		assert.NotContains(t, redacted, "AK_CASE")
		assert.NotContains(t, redacted, "AK_CASE_SECRET")
		assert.NotContains(t, redacted, "SAS_SECRET")
		assert.NotContains(t, redacted, "_SECRET")
		assert.Contains(t, redacted, "<redacted>")
	})

	t.Run("replaces longer secrets before shorter substrings", func(t *testing.T) {
		spec := `{"extfs":{"access_key_id":"AK","access_key_value":"AK_SUPER_SECRET"}}`
		redacted := RedactExternalErrorText("auth failed: AK_SUPER_SECRET / AK", spec)
		assert.Equal(t, "auth failed: <redacted> / <redacted>", redacted)
	})

	t.Run("single pass and repeated passes do not re-redact placeholder text", func(t *testing.T) {
		spec := `{"extfs":{"access_key_id":"ed","access_key_value":"SUPER_SECRET_TOKEN"}}`
		redacted := RedactExternalErrorText("auth fail: SUPER_SECRET_TOKEN / ed", spec)
		assert.Equal(t, "auth fail: <redacted> / <redacted>", redacted)
		assert.Equal(t, "auth fail: <redacted> / <redacted>", RedactExternalErrorText(redacted, spec))

		first := RedactExternalError(
			merr.WrapErrIoPermissionDenied("s3://bucket/snap", errors.New("auth fail: SUPER_SECRET_TOKEN / ed")),
			spec,
		)
		assert.Equal(t, first, RedactExternalError(first, spec))
		assert.Equal(t, first.Error(), RedactExternalError(first, spec).Error())
		second := RedactExternalError(merr.Wrap(first, "failed to resolve external snapshot storage"), spec)
		assert.Contains(t, second.Error(), "auth fail: <redacted> / <redacted>")
		assert.NotContains(t, second.Error(), "<r<redacted>")

		longerSpec := `{"extfs":{"access_key_id":"ed","access_key_value":"<redacted>SECRET"}}`
		assert.Equal(t, "fail: <redacted> / <redacted> / <redacted>",
			RedactExternalErrorText("fail: <redacted> / <redacted>SECRET / ed", longerSpec))
	})
}

func TestRedactExternalErrorText_StorageMessages(t *testing.T) {
	const spec = `{"extfs":{"access_key_value":" a+b ","region":"east","external_id":42}}`
	require.Equal(t, "east=<redacted>,<redacted>", RedactExternalErrorText("east=a+b,a%2Bb", spec))
	require.Equal(t, "value=[<redacted>]", RedactExternalErrorText("value=[ a+b ]", spec))
	require.Equal(t, "read <redacted>", RedactExternalErrorText("read {", "{"))
	require.Equal(t, "read \uFFFD", RedactExternalErrorText("read \xff", ""))
	require.Empty(t, RedactExternalErrorText("", spec))
	quotedSpec := `{"extfs":{"access_key_id":"acct\"blue","access_key_value":"sk\\quoted"}}`
	require.Equal(t, `account "<redacted>" key "<redacted>"`,
		RedactExternalErrorText(fmt.Sprintf("account %q key %q", `acct"blue`, `sk\quoted`), quotedSpec))
}

func TestRedactExternalError_InvalidUTF8WithoutSpec(t *testing.T) {
	raw := merr.Wrap(merr.ErrIoPermissionDenied, "read metadata/\xff")
	err := RedactExternalError(raw, "")
	require.ErrorIs(t, err, merr.ErrIoPermissionDenied)
	require.ErrorContains(t, err, "metadata/\uFFFD")
	_, marshalErr := proto.Marshal(merr.Status(err))
	require.NoError(t, marshalErr)
}

func TestRedactExternalError_ContextAndEmptyInputs(t *testing.T) {
	const spec = `{"extfs":{"access_key_value":"token123"}}`
	require.NoError(t, RedactExternalError(nil, spec))
	require.ErrorIs(t, RedactExternalError(context.Canceled, ""), context.Canceled)
	verbose := errors.WithSecondaryError(context.Canceled, errors.New("request token123"))
	require.Contains(t, fmt.Sprintf("%+v", verbose), "token123")
	require.Same(t, context.Canceled, RedactExternalError(verbose, spec))
	raw := merr.Wrap(context.DeadlineExceeded, "request token123")
	err := RedactExternalError(raw, spec)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, merr.TimeoutCode, merr.Code(err))
	require.NotContains(t, fmt.Sprintf("%+v", err), "token123")
}

func TestRedactExternalError(t *testing.T) {
	const (
		ak   = "foreign-ak-123"
		sk   = "foreign-sk-456"
		spec = `{"extfs":{"access_key_id":"foreign-ak-123","access_key_value":"foreign-sk-456"}}`
	)

	t.Run("scrubs error chain including verbose zap logging and preserves merr properties", func(t *testing.T) {
		sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "debug"})

		raw := merr.Wrap(
			merr.WrapErrIoTooManyRequests("s3://bucket/path", errors.New("429 ak="+ak+" sk="+sk)),
			"failed to read external snapshot data",
		)
		redacted := RedactExternalError(raw, spec)
		require.Error(t, redacted)

		assert.True(t, errors.Is(redacted, merr.ErrIoTooManyRequests))
		assert.Equal(t, merr.Code(merr.ErrIoTooManyRequests), merr.Code(redacted))
		assert.True(t, merr.IsRetryableErr(redacted))
		assert.False(t, merr.IsNonRetryableErr(redacted))
		assert.Equal(t, merr.SystemError, merr.GetErrorType(redacted))

		wrappedAgain := merr.Wrap(redacted, "ack callback failed")
		mlog.Warn(t.Context(), "callback failed", mlog.Err(wrappedAgain))

		for _, surface := range []string{
			redacted.Error(),
			fmt.Sprintf("%+v", redacted),
			errors.Cause(redacted).Error(),
			wrappedAgain.Error(),
			fmt.Sprintf("%+v", wrappedAgain),
			merr.Status(wrappedAgain).GetReason(),
			merr.Status(wrappedAgain).GetDetail(),
			sink.String(),
		} {
			assert.NotContains(t, surface, ak)
			assert.NotContains(t, surface, sk)
		}
		assert.Contains(t, redacted.Error(), "<redacted>")
	})

	t.Run("preserves InputError classification", func(t *testing.T) {
		raw := merr.WrapErrParameterInvalidMsg("invalid token %s", sk)
		redacted := RedactExternalError(raw, spec)
		require.Error(t, redacted)
		assert.True(t, errors.Is(redacted, merr.ErrParameterInvalid))
		assert.Equal(t, merr.InputError, merr.GetErrorType(redacted))
		assert.NotContains(t, redacted.Error(), sk)
	})

	t.Run("preserves context cancellation identity without retaining raw cause", func(t *testing.T) {
		raw := merr.Wrap(context.Canceled, "aborted request for "+sk)
		redacted := RedactExternalError(raw, spec)
		require.Error(t, redacted)
		assert.True(t, errors.Is(redacted, context.Canceled))
		assert.Equal(t, merr.CanceledCode, merr.Code(redacted))
		assert.NotContains(t, redacted.Error(), sk)
		assert.NotContains(t, fmt.Sprintf("%+v", merr.Wrap(redacted, "outer")), sk)
	})

	t.Run("returns original error unchanged when no secret is present", func(t *testing.T) {
		raw := merr.Wrap(merr.ErrServiceUnavailable, "temporary outage")
		assert.Same(t, raw, RedactExternalError(raw, spec))
	})
}

func TestResolveForeignStorageRedactsClientInitErrors(t *testing.T) {
	const (
		ak   = "resolve-ak-secret"
		sk   = "resolve-sk-secret"
		spec = `{"extfs":{"cloud_provider":"aws","region":"us-west-2","access_key_id":"resolve-ak-secret","access_key_value":"resolve-sk-secret"}}`
	)
	patch := mockey.Mock(milvusstorage.NewRemoteChunkManager).To(
		func(_ context.Context, _ *objectstorage.Config) (*milvusstorage.RemoteChunkManager, error) {
			return nil, merr.WrapErrIoInvalidCredentials("s3://foreign-bucket", errors.New("bad creds ak="+ak+" sk="+sk))
		},
	).Build()
	defer patch.UnPatch()

	_, err := ResolveForeignStorage(
		context.Background(),
		&objectstorage.Config{
			Address:       "s3.us-west-2.amazonaws.com",
			BucketName:    "instance-bucket",
			RootPath:      "by-dev",
			CloudProvider: objectstorage.CloudProviderAWS,
			Region:        "us-west-2",
		},
		DirectionRestore,
		"s3://foreign-bucket/root/snapshots/100/metadata/1.json",
		spec,
	)
	require.Error(t, err)
	assert.True(t, errors.Is(err, merr.ErrIoInvalidCredentials))
	assert.True(t, merr.IsNonRetryableErr(err))
	assert.NotContains(t, err.Error(), ak)
	assert.NotContains(t, err.Error(), sk)
	assert.NotContains(t, fmt.Sprintf("%+v", merr.Wrap(err, "outer")), sk)
	assert.Contains(t, err.Error(), "<redacted>")
}

func TestResolveForeignStorageAzureAccountMismatchDoesNotLeakQuotedAccessKey(t *testing.T) {
	const (
		ak   = `acct"blue`
		sk   = "azure-sk-secret"
		spec = `{"extfs":{"cloud_provider":"azure","access_key_id":"acct\"blue","access_key_value":"azure-sk-secret"}}`
	)

	_, err := ResolveForeignStorage(
		t.Context(),
		&objectstorage.Config{
			Address:       "core.windows.net",
			BucketName:    "instance-container",
			RootPath:      "by-dev",
			CloudProvider: objectstorage.CloudProviderAzure,
			AccessKeyID:   "instanceacct",
			UseSSL:        true,
		},
		DirectionRestore,
		"azure://uriacct.blob.core.windows.net/backup-container/root/snapshots/100/metadata/1.json",
		spec,
	)
	require.Error(t, err)
	assert.True(t, errors.Is(err, merr.ErrParameterInvalid))
	assert.Contains(t, err.Error(), `does not match snapshot URI account "uriacct"`)
	for _, surface := range []string{err.Error(), fmt.Sprintf("%+v", err)} {
		assert.NotContains(t, surface, ak)
		assert.NotContains(t, surface, `acct\"blue`)
		assert.NotContains(t, surface, sk)
	}
}
