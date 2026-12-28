// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package hookutil

import (
	"context"
	"encoding/base64"
	"fmt"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestIsSnapshotEncrypted(t *testing.T) {
	ez := func(value string) *commonpb.KeyValuePair {
		return &commonpb.KeyValuePair{Key: common.EncryptionEzIDKey, Value: value}
	}
	for _, tc := range []struct {
		name               string
		schema, collection []*commonpb.KeyValuePair
		encrypted          bool
		invalid            bool
	}{
		{name: "plaintext", schema: []*commonpb.KeyValuePair{nil, {Key: "other"}}},
		{name: "max ID", schema: []*commonpb.KeyValuePair{ez("9223372036854775807")}, encrypted: true},
		{name: "collection only", collection: []*commonpb.KeyValuePair{ez("17")}, encrypted: true},
		{name: "matching IDs", schema: []*commonpb.KeyValuePair{ez("017")}, collection: []*commonpb.KeyValuePair{ez("17")}, encrypted: true},
		{name: "conflicting IDs", schema: []*commonpb.KeyValuePair{ez("17")}, collection: []*commonpb.KeyValuePair{ez("18")}, invalid: true},
		{name: "repeated ID", collection: []*commonpb.KeyValuePair{ez("17"), ez("17")}, invalid: true},
		{name: "invalid mirror", schema: []*commonpb.KeyValuePair{ez("17")}, collection: []*commonpb.KeyValuePair{ez("0")}, invalid: true},
		{name: "signed ID", schema: []*commonpb.KeyValuePair{ez("+17")}, invalid: true},
		{name: "orphan key", collection: []*commonpb.KeyValuePair{{Key: common.EncryptionRootKeyKey}}, invalid: true},
		{name: "extra marker", schema: []*commonpb.KeyValuePair{ez("17"), {Key: "cipher.unknown"}}, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encrypted, err := IsSnapshotEncrypted(tc.schema, tc.collection)
			if tc.invalid {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.encrypted, encrypted)
		})
	}
}

func TestTargetEzIDPreservesTargetSyntax(t *testing.T) {
	id, found, err := parseTargetEzID([]*commonpb.KeyValuePair{
		{Key: common.EncryptionEzIDKey, Value: "+17"},
		{Key: common.EncryptionEnabledKey, Value: "true"},
	})
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, int64(17), id)
}

type failingInitCipher struct {
	testCipher
}

func (failingInitCipher) Init(map[string]string) error {
	return errors.New("kms unavailable")
}

// TestCreateLocalEZReturnsParameterError pins the plugin-context boundary: a
// failed local KMS init carries a Milvus code instead of being serialized as
// an unclassified status (code 65535) by the worker.
func (s *CipherSuite) TestCreateLocalEZReturnsParameterError() {
	// Consume the one-time plugin init first: it stores nil when encryption is
	// disabled and would otherwise overwrite the fake cipher.
	InitOnceCipher()
	storeCipher(failingInitCipher{})

	err := CreateLocalEZ(1, "key")
	s.ErrorIs(err, merr.ErrParameterInvalid)
}

type importResolverCipher struct {
	testCipher
	resolve func(string) (int64, []byte, error)
}

func (c importResolverCipher) ResolveImportEZ(artifact string) (int64, []byte, error) {
	return c.resolve(artifact)
}

type backupOnlyCipher struct {
	testCipher
	backup func(int64) (string, error)
}

func (c backupOnlyCipher) Backup(ezID int64) (string, error) {
	return c.backup(ezID)
}

type temporaryError struct {
	msg       string
	temporary bool
}

func (e temporaryError) Error() string   { return e.msg }
func (e temporaryError) Temporary() bool { return e.temporary }

func TestBackupSourcePluginContext(t *testing.T) {
	paramtable.Init()
	previous := GetCipher()
	t.Cleanup(func() { storeCipher(previous) })
	denied := errors.New("source KMS denied Decrypt")
	transient := temporaryError{msg: "source KMS throttled", temporary: true}
	nonTransient := temporaryError{msg: "permanent error", temporary: false}
	artifact := base64.StdEncoding.EncodeToString([]byte(`{"ez_id":17}`))
	for _, tc := range []struct {
		name                  string
		cipher                hook.Cipher
		err                   error
		extraErr              error
		notErr                error
		wantRetryable         bool
		wantCanceledOrTimeout bool
	}{
		{name: "missing cipher", err: merr.ErrOperationNotSupported, extraErr: errCipherPluginMissing},
		{name: "cipher without resolver", cipher: testCipher{}, err: merr.ErrServiceUnimplemented},
		{
			name: "empty resolved keyset", err: merr.ErrServiceInternal,
			cipher: importResolverCipher{resolve: func(string) (int64, []byte, error) { return 17, nil, nil }},
		},
		{
			name: "mismatched resolved ezID", err: merr.ErrServiceInternal,
			cipher: importResolverCipher{resolve: func(string) (int64, []byte, error) { return 18, []byte("k"), nil }},
		},
		{
			name: "provider error survives", err: denied,
			cipher: importResolverCipher{resolve: func(string) (int64, []byte, error) { return 0, nil, denied }},
		},
		{
			name: "temporary error maps to service unavailable", err: merr.ErrServiceUnavailable, extraErr: transient, wantRetryable: true,
			cipher: importResolverCipher{resolve: func(string) (int64, []byte, error) { return 0, nil, errors.Wrap(transient, "kms call failed") }},
		},
		{
			name: "joined temporary error maps to service unavailable", err: merr.ErrServiceUnavailable, wantRetryable: true,
			cipher: importResolverCipher{resolve: func(string) (int64, []byte, error) {
				return 0, nil, fmt.Errorf("%w: %w", merr.ErrParameterInvalid, transient)
			}},
		},
		{
			name: "non-temporary error stays non-retryable", err: nonTransient, notErr: merr.ErrServiceUnavailable,
			cipher: importResolverCipher{resolve: func(string) (int64, []byte, error) { return 0, nil, nonTransient }},
		},
		{
			name: "existing retryable merr code preserved", err: merr.ErrServiceTooManyRequests, notErr: merr.ErrServiceUnavailable, wantRetryable: true,
			cipher: importResolverCipher{resolve: func(string) (int64, []byte, error) { return 0, nil, merr.WrapErrTooManyRequests(10) }},
		},
		{
			name: "deadline exceeded maps to service unavailable", err: merr.ErrServiceUnavailable,
			extraErr: context.DeadlineExceeded, wantRetryable: true, wantCanceledOrTimeout: true,
			cipher: importResolverCipher{resolve: func(string) (int64, []byte, error) {
				return 0, nil, fmt.Errorf("rpc call: %w", context.DeadlineExceeded)
			}},
		},
		{
			name: "context canceled passes through", err: context.Canceled,
			notErr: merr.ErrServiceUnavailable, wantCanceledOrTimeout: true,
			cipher: importResolverCipher{resolve: func(string) (int64, []byte, error) { return 0, nil, context.Canceled }},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storeCipher(tc.cipher)
			ctx, err := ResolveImportEZ(artifact)
			require.ErrorIs(t, err, tc.err)
			if tc.extraErr != nil {
				require.ErrorIs(t, err, tc.extraErr)
			}
			if tc.notErr != nil {
				require.NotErrorIs(t, err, tc.notErr)
			}
			require.Equal(t, tc.wantRetryable, merr.IsRetryableErr(err))
			require.Equal(t, tc.wantCanceledOrTimeout, merr.IsCanceledOrTimeout(err))
			require.Nil(t, ctx)
		})
	}

	t.Run("narrow BackupInterface and ImportEZResolver are independent", func(t *testing.T) {
		storeCipher(backupOnlyCipher{backup: func(ezID int64) (string, error) {
			return fmt.Sprintf("backup-%d", ezID), nil
		}})
		exported, err := BackupEZ(17)
		require.NoError(t, err)
		require.Equal(t, "backup-17", exported)
		ctx, err := ResolveImportEZ(artifact)
		require.Nil(t, ctx)
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)

		storeCipher(importResolverCipher{resolve: func(string) (int64, []byte, error) {
			return 17, []byte("key"), nil
		}})
		_, err = BackupEZ(17)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		ctx, err = ResolveImportEZ(artifact)
		require.NoError(t, err)
		require.Len(t, ctx, 1)
	})

	t.Run("rejects malformed artifact before calling resolver", func(t *testing.T) {
		called := false
		storeCipher(importResolverCipher{resolve: func(string) (int64, []byte, error) {
			called = true
			return 17, []byte("k"), nil
		}})
		for _, invalid := range []string{"%%", base64.StdEncoding.EncodeToString([]byte(`not-json`)), base64.StdEncoding.EncodeToString([]byte(`{"ez_id":0}`))} {
			ctx, err := ResolveImportEZ(invalid)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Nil(t, ctx)
		}
		require.False(t, called)
	})

	t.Run("same EZ returns the bytes of each artifact", func(t *testing.T) {
		beforeArtifact := base64.StdEncoding.EncodeToString([]byte(`{"ez_id":17,"v":1}`))
		afterArtifact := base64.StdEncoding.EncodeToString([]byte(`{"ez_id":17,"v":2}`))
		storeCipher(importResolverCipher{resolve: func(a string) (int64, []byte, error) {
			if a == beforeArtifact {
				return 17, []byte{0xff, 0x00}, nil
			}
			return 17, []byte{0x01, 0xff}, nil
		}})
		for _, backup := range []struct{ artifact, wire string }{
			{beforeArtifact, "17:/wA="},
			{afterArtifact, "17:Af8="},
			{beforeArtifact, "17:/wA="},
		} {
			ctx, err := ResolveImportEZ(backup.artifact)
			require.NoError(t, err)
			require.Len(t, ctx, 1)
			require.Equal(t, CipherConfigUnsafeEZK, ctx[0].GetKey())
			require.Equal(t, backup.wire, ctx[0].GetValue())
		}
	})

	t.Run("decodeEZContext does not echo raw context", func(t *testing.T) {
		_, _, err := decodeEZContext("super-secret-value")
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.NotContains(t, err.Error(), "super-secret-value")

		_, _, err = decodeEZContext("not-an-int:super-secret-key")
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.NotContains(t, err.Error(), "super-secret-key")
	})

	t.Run("GetImportStoragePluginContext validates target properties", func(t *testing.T) {
		storeCipher(importResolverCipher{resolve: func(string) (int64, []byte, error) {
			return 17, []byte("src"), nil
		}})
		_, err := GetImportStoragePluginContext(artifact, []*commonpb.KeyValuePair{
			{Key: common.EncryptionEzIDKey, Value: "17"},
			{Key: common.EncryptionEzIDKey, Value: "18"},
		}, 23)
		require.ErrorContains(t, err, "duplicate")

		_, err = GetImportStoragePluginContext(artifact, []*commonpb.KeyValuePair{
			{Key: common.EncryptionEzIDKey, Value: "0"},
		}, 23)
		require.ErrorContains(t, err, "invalid target")
	})

	t.Run("GetImportStoragePluginContext missing cipher preserves source non-retryable and target retryable", func(t *testing.T) {
		storeCipher(nil)
		targetProps := []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "17"}}

		// Encrypted source (with or without encrypted target) fails fast with ErrOperationNotSupported.
		for _, props := range [][]*commonpb.KeyValuePair{nil, targetProps} {
			ctx, err := GetImportStoragePluginContext(artifact, props, 23)
			require.Nil(t, ctx)
			require.ErrorIs(t, err, merr.ErrOperationNotSupported)
			require.ErrorIs(t, err, errCipherPluginMissing)
			require.False(t, merr.IsRetryableErr(err))
		}

		// Plaintext source into encrypted target still uses requiredEZKey and stays retryable.
		ctx, err := GetImportStoragePluginContext("", targetProps, 23)
		require.Nil(t, ctx)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.ErrorIs(t, err, errCipherPluginMissing)
		require.True(t, merr.IsRetryableErr(err))
	})
}
