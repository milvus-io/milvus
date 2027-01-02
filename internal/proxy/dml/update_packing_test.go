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

package dml

import (
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPKUpdateCipherPacking(t *testing.T) {
	// Cipher registration is process-global; isolate this fixture from other tests.
	if os.Getenv("PK_UPDATE_CIPHER_PACKING_CHILD") == "" {
		exe, err := os.Executable()
		require.NoError(t, err)
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestPKUpdateCipherPacking$", "-test.v") // #nosec G204 -- Re-exec the current test binary with a fixed filter.
		cmd.Env = append(os.Environ(), "PK_UPDATE_CIPHER_PACKING_CHILD=1")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		return
	}
	paramtable.Init()
	cipher := &packingTestCipher{}
	message.RegisterCipher(cipher)
	keys := make([]string, 100)
	for i := range keys {
		keys[i] = strings.Repeat("k", 100) + strconv.Itoa(i)
	}
	ids := &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: keys}}}
	assignments := []*messagespb.UpdateAssignment{{FieldId: 101, Literal: updateNull()}}
	msgs, err := buildUpdateMessages(10, 7, -1, []string{"p_10v0"}, ids, assignments, &message.CipherConfig{EzID: 1, CollectionID: 10})
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Zero(t, cipher.calls, "proxy must not invoke cipher when packing UPDATE messages")
	require.False(t, message.HasCipherHeader(msgs[0]))
	require.Equal(t, &message.CipherConfig{EzID: 1, CollectionID: 10}, message.FallbackCipherConfig(msgs[0]))

	// WAL-boundary encryption encrypts each logical message once before chunking.
	pre, err := message.EncryptBodyForWAL(msgs[0], 1, 10)
	require.NoError(t, err)
	encrypted, err := message.AssembleEncryptedWALMessage(msgs[0], pre)
	require.NoError(t, err)
	require.Equal(t, 1, cipher.calls, "encrypt each logical message exactly once at WAL boundary")
	require.True(t, message.HasCipherHeader(encrypted))
	require.Nil(t, message.FallbackCipherConfig(encrypted))
	body := message.MustAsMutableUpdateMessageV2(encrypted).MustBody()
	require.Equal(t, keys, body.GetPrimaryKeys().GetStrId().GetData())
	require.True(t, proto.Equal(assignments[0], body.Assignments[0]))

	// Ciphertext is split and reassembled by the existing WAL layer without
	// re-encrypting the body or losing the cipher properties.
	msg := encrypted.WithTimeTick(200).WithLastConfirmed(walimplstest.NewTestMessageID(1))
	chunks := message.SplitIntoChunks(msg, 512)
	require.Greater(t, len(chunks), 1)
	var assembler message.ChunkAssembler
	var restored message.ImmutableMessage
	for i, chunk := range chunks {
		assembled, handled, err := assembler.Push(chunk.IntoImmutableMessage(walimplstest.NewTestMessageID(int64(i + 2))))
		require.NoError(t, err)
		require.True(t, handled)
		if assembled != nil {
			restored = assembled
		}
	}
	require.NotNil(t, restored)
	restoredBody := message.MustAsImmutableUpdateMessageV2(restored).MustBody()
	require.True(t, proto.Equal(ids, restoredBody.PrimaryKeys))
	require.True(t, proto.Equal(assignments[0], restoredBody.Assignments[0]))
	require.Equal(t, 1, cipher.calls)
}

type packingTestCipher struct{ calls int }

func (*packingTestCipher) Init(map[string]string) error { return nil }
func (c *packingTestCipher) GetEncryptor(int64, int64) (hook.Encryptor, []byte, error) {
	return c, []byte("safe-key"), nil
}

func (c *packingTestCipher) GetDecryptor(int64, int64, []byte) (hook.Decryptor, error) {
	return c, nil
}
func (*packingTestCipher) GetUnsafeKey(int64, int64) []byte { return nil }
func (c *packingTestCipher) Encrypt(input []byte) ([]byte, error) {
	c.calls++
	const padding = 768
	return append(append([]byte(nil), input...), make([]byte, padding)...), nil
}

func (*packingTestCipher) Decrypt(input []byte) ([]byte, error) {
	return input[:len(input)-768], nil
}
