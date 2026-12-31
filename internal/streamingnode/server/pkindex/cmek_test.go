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
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/pkindex/objstore"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// aesGCMCMEKTestCipher implements both pkroot.Cipher and hook.Cipher with real
// AES-256-GCM encryption so ciphertext never leaks plaintext sentinel bytes,
// while supporting per-EZ revocation and call counting for tests.
type aesGCMCMEKTestCipher struct {
	mu           sync.Mutex
	revoked      map[int64]error
	encryptCalls atomic.Int64
	decryptCalls atomic.Int64
	edekSeq      atomic.Int64
}

var (
	_ pkroot.Cipher = (*aesGCMCMEKTestCipher)(nil)
	_ hook.Cipher   = hookCipherWrapper{}
)

func newAESGCMCMEKTestCipher() *aesGCMCMEKTestCipher {
	return &aesGCMCMEKTestCipher{
		revoked: make(map[int64]error),
	}
}

func (c *aesGCMCMEKTestCipher) Init(map[string]string) error { return nil }
func (c *aesGCMCMEKTestCipher) GetUnsafeKey(int64, int64) []byte {
	return []byte("test-unsafe-key")
}

func (c *aesGCMCMEKTestCipher) SetRevoked(ezID int64, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		delete(c.revoked, ezID)
		return
	}
	c.revoked[ezID] = err
}

func (c *aesGCMCMEKTestCipher) revokedErr(ezID int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.revoked[ezID]
}

func (c *aesGCMCMEKTestCipher) deriveAEAD(ezID, collectionID int64, edek []byte) (cipher.AEAD, error) {
	h := sha256.New()
	var buf [16]byte
	binary.BigEndian.PutUint64(buf[0:8], uint64(ezID))
	binary.BigEndian.PutUint64(buf[8:16], uint64(collectionID))
	h.Write(buf[:])
	h.Write(edek)
	block, err := aes.NewCipher(h.Sum(nil))
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

func (c *aesGCMCMEKTestCipher) getEncryptor(ezID, collectionID int64) (*aesGCMEncDec, []byte, error) {
	c.encryptCalls.Add(1)
	if err := c.revokedErr(ezID); err != nil {
		return nil, nil, err
	}
	var edek [16]byte
	binary.BigEndian.PutUint64(edek[0:8], uint64(ezID))
	binary.BigEndian.PutUint64(edek[8:16], uint64(c.edekSeq.Add(1)))
	aead, err := c.deriveAEAD(ezID, collectionID, edek[:])
	if err != nil {
		return nil, nil, err
	}
	return &aesGCMEncDec{aead: aead}, edek[:], nil
}

func (c *aesGCMCMEKTestCipher) getDecryptor(ezID, collectionID int64, safeKey []byte) (*aesGCMEncDec, error) {
	c.decryptCalls.Add(1)
	if err := c.revokedErr(ezID); err != nil {
		return nil, err
	}
	aead, err := c.deriveAEAD(ezID, collectionID, safeKey)
	if err != nil {
		return nil, err
	}
	return &aesGCMEncDec{aead: aead}, nil
}

func (c *aesGCMCMEKTestCipher) GetEncryptor(ezID, collectionID int64) (pkroot.Encryptor, []byte, error) {
	return c.getEncryptor(ezID, collectionID)
}

func (c *aesGCMCMEKTestCipher) GetDecryptor(ezID, collectionID int64, safeKey []byte) (pkroot.Decryptor, error) {
	return c.getDecryptor(ezID, collectionID, safeKey)
}

// hookCipherWrapper adapts aesGCMCMEKTestCipher to hook.Cipher's exact return
// types (hook.Encryptor / hook.Decryptor).
type hookCipherWrapper struct {
	*aesGCMCMEKTestCipher
}

func (w hookCipherWrapper) GetEncryptor(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
	return w.getEncryptor(ezID, collectionID)
}

func (w hookCipherWrapper) GetDecryptor(ezID, collectionID int64, safeKey []byte) (hook.Decryptor, error) {
	return w.getDecryptor(ezID, collectionID, safeKey)
}

type aesGCMEncDec struct {
	aead  cipher.AEAD
	nonce atomic.Uint64
}

func (a *aesGCMEncDec) Encrypt(plainText []byte) ([]byte, error) {
	nonce := make([]byte, a.aead.NonceSize())
	binary.BigEndian.PutUint64(nonce[len(nonce)-8:], a.nonce.Add(1))
	return a.aead.Seal(nonce, nonce, plainText, nil), nil
}

func (a *aesGCMEncDec) Decrypt(cipherText []byte) ([]byte, error) {
	ns := a.aead.NonceSize()
	if len(cipherText) < ns {
		return nil, errors.New("ciphertext shorter than nonce")
	}
	return a.aead.Open(nil, cipherText[:ns], cipherText[ns:], nil)
}

func encryptedTestMeta(vchannel string, collectionID, ezID int64, pk schemapb.DataType) *streamingpb.VChannelMeta {
	meta := testMeta(vchannel, collectionID, pk, false)
	if ezID > 0 {
		schema := meta.GetCollectionInfo().GetSchemas()[0].GetSchema()
		schema.Properties = []*commonpb.KeyValuePair{
			{Key: common.EncryptionEzIDKey, Value: strconv.FormatInt(ezID, 10)},
		}
	}
	return meta
}

func newCMEKTestManager(t *testing.T, root string, cm storage.ChunkManager, provider func() pkroot.Cipher, committer Committer, sched nodescheduler.Scheduler) *Manager {
	t.Helper()
	shared := engine.NewSharedResources(engine.SharedConfig{CacheBytes: 16 << 20})
	t.Cleanup(shared.Release)
	var nextID atomic.Int64
	nextID.Store(5000)
	params := Params{
		ReuploadAfter: time.Hour,
		ActiveBytes:   1,
		TailBytes:     math.MaxUint64,
		SoftWatermark: math.MaxUint64,
		BackoffBase:   time.Millisecond,
		MaxBackoff:    10 * time.Millisecond,
	}
	mgr := NewManager(ManagerConfig{
		Root:            root,
		Shared:          shared,
		AllocID:         func(context.Context) (int64, error) { return nextID.Add(1), nil },
		Store:           objstore.New(cm, objstore.WithCipherProvider(provider)),
		StorageRootPath: fakeStorageRoot,
		Committer:       committer,
		Sched:           sched,
		Params:          func() Params { return params },
	})
	t.Cleanup(mgr.Close)
	return mgr
}

// recordingScheduler captures submitted tasks without running them so tests can
// invoke Execute deterministically and assert exact return values (e.g. ErrDelay).
type recordingScheduler struct {
	mu    sync.Mutex
	tasks []nodescheduler.Task
}

func (s *recordingScheduler) Submit(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
	s.mu.Lock()
	s.tasks = append(s.tasks, task)
	s.mu.Unlock()
	done := make(chan struct{})
	close(done)
	return chanHandle{done: done}
}

func (s *recordingScheduler) installTasksByVChannel() map[string]*installTask {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]*installTask)
	for _, task := range s.tasks {
		if it, ok := task.(*installTask); ok {
			out[it.idx.VChannel()] = it
		}
	}
	return out
}

// tempDirChunkManager wraps LocalChunkManager so relative object keys (such as
// FakeCommitter's "root/...") always resolve under an isolated t.TempDir().
type tempDirChunkManager struct {
	*storage.LocalChunkManager
	dir string
}

func (m *tempDirChunkManager) abs(key string) string {
	if filepath.IsAbs(key) {
		return key
	}
	return filepath.Join(m.dir, key)
}

func (m *tempDirChunkManager) Write(ctx context.Context, filePath string, content []byte) error {
	return m.LocalChunkManager.Write(ctx, m.abs(filePath), content)
}

func (m *tempDirChunkManager) Read(ctx context.Context, filePath string) ([]byte, error) {
	return m.LocalChunkManager.Read(ctx, m.abs(filePath))
}

func (m *tempDirChunkManager) Reader(ctx context.Context, filePath string) (storage.FileReader, error) {
	return m.LocalChunkManager.Reader(ctx, m.abs(filePath))
}

func (m *tempDirChunkManager) Exist(ctx context.Context, filePath string) (bool, error) {
	return m.LocalChunkManager.Exist(ctx, m.abs(filePath))
}

func (m *tempDirChunkManager) Remove(ctx context.Context, filePath string) error {
	return m.LocalChunkManager.Remove(ctx, m.abs(filePath))
}

var _ io.Reader = (storage.FileReader)(nil)

func newLocalCM(t *testing.T) (*tempDirChunkManager, string) {
	t.Helper()
	root := t.TempDir()
	return &tempDirChunkManager{
		LocalChunkManager: storage.NewLocalChunkManager(objectstorage.RootPath(root)),
		dir:               root,
	}, root
}

func varcharInsertRequest(pks ...string) dedup.DecideRequest {
	out := make([]dedup.PK, len(pks))
	for i, v := range pks {
		out[i] = dedup.VarCharPK(v)
	}
	var partIDs []int64
	if len(pks) > 0 {
		partIDs = []int64{0}
	}
	return dedup.DecideRequest{PKs: out, PartitionIDs: partIDs}
}

func listRegularFiles(t *testing.T, root string) []string {
	t.Helper()
	var files []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !d.IsDir() {
			files = append(files, path)
		}
		return nil
	})
	require.NoError(t, err)
	return files
}

func TestCMEKExtractEzIDFromRecoveryAndLiveCreateIndex(t *testing.T) {
	ctx := context.Background()
	cm, _ := newLocalCM(t)
	committer := NewFakeCommitter()
	c := newAESGCMCMEKTestCipher()
	mgr := newCMEKTestManager(t, t.TempDir(), cm, func() pkroot.Cipher { return c }, committer, neverScheduler{})

	// Multi-schema VChannelMeta where latest schema retains immutable cipher.ezID.
	metaEnc := encryptedTestMeta("v-enc-rec", 101, 42, schemapb.DataType_VarChar)
	metaEnc.CollectionInfo.Schemas = append(metaEnc.CollectionInfo.Schemas, &streamingpb.CollectionSchemaOfVChannel{
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_VarChar},
				{FieldID: 101, Name: "extra", DataType: schemapb.DataType_Int64},
			},
			Properties: []*commonpb.KeyValuePair{
				{Key: common.EncryptionEzIDKey, Value: "42"},
			},
		},
	})
	metaPlain := encryptedTestMeta("v-plain-rec", 102, 0, schemapb.DataType_Int64)

	states := map[string]VChannelState{}
	rec, err := Recover(ctx, mgr, RecoveryParam{
		PChannelConfig: PChannelConfig{
			PChannel: types.PChannelInfo{Name: "p-cmek", Term: 1},
			VChannelState: func(vch string) (VChannelState, bool) {
				st, ok := states[vch]
				return st, ok
			},
		},
		Metas: map[string]*streamingpb.VChannelMeta{
			"v-enc-rec":   metaEnc,
			"v-plain-rec": metaPlain,
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { rec.Close(ctx) })

	m := mgr.GetForTest("p-cmek")
	require.NotNil(t, m)
	assert.Equal(t, int64(42), m.get("v-enc-rec").EzID())
	assert.Equal(t, int64(0), m.get("v-plain-rec").EzID())

	// Live CreateIndex via VChannelState for an encrypted collection.
	states["v-enc-live"] = VChannelState{
		EverWritten: streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER,
		PKIndex: &streamingpb.PKIndexOfVChannel{
			IndexId:            testIndexID,
			FieldId:            testPKFieldID,
			CheckpointTimeTick: 20,
		},
		Schema: encryptedTestMeta("v-enc-live", 103, 77, schemapb.DataType_VarChar).GetCollectionInfo().GetSchemas()[0].GetSchema(),
	}
	rec.ObserveMessage(ctx, createIndexMsg("v-enc-live", 103, testIndexID, common.KVIndexType, 20))
	require.NotNil(t, m.get("v-enc-live"))
	assert.Equal(t, int64(77), m.get("v-enc-live").EzID())

	// Live CreateIndex via VChannelState for a plaintext collection.
	states["v-plain-live"] = VChannelState{
		EverWritten: streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER,
		PKIndex: &streamingpb.PKIndexOfVChannel{
			IndexId:            testIndexID,
			FieldId:            testPKFieldID,
			CheckpointTimeTick: 21,
		},
		Schema: encryptedTestMeta("v-plain-live", 104, 0, schemapb.DataType_Int64).GetCollectionInfo().GetSchemas()[0].GetSchema(),
	}
	rec.ObserveMessage(ctx, createIndexMsg("v-plain-live", 104, testIndexID, common.KVIndexType, 21))
	require.NotNil(t, m.get("v-plain-live"))
	assert.Equal(t, int64(0), m.get("v-plain-live").EzID())
}

func TestCMEKHandoverWarmColdRecoveryAndRefreshRoundtrip(t *testing.T) {
	ctx := context.Background()
	localRoot := t.TempDir()
	cm, _ := newLocalCM(t)
	committer := NewFakeCommitter()
	committer.assign(1)
	c := newAESGCMCMEKTestCipher()

	sentinelA := "pkindex-cmek-secret-sentinel-alpha-987654321"
	sentinelB := "pkindex-cmek-secret-sentinel-beta-123456789"
	sentinelPlain := "pkindex-plain-visible-key-555555"

	// Life 1: open encrypted + plaintext collections, insert sentinel PKs, hand over both.
	mgr1 := newCMEKTestManager(t, localRoot, cm, func() pkroot.Cipher { return c }, committer, neverScheduler{})
	ch1 := mgr1.New(PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 1}})
	ch1.start(false)

	encIdx, _, err := ch1.OpenIndex(ctx, IndexSpec{
		VChannel:     "v-enc",
		CollectionID: 1001,
		IndexID:      testIndexID,
		EzID:         55,
		PKDataType:   schemapb.DataType_VarChar,
	})
	require.NoError(t, err)
	plainIdx, _, err := ch1.OpenIndex(ctx, IndexSpec{
		VChannel:     "v-plain",
		CollectionID: 1002,
		IndexID:      testIndexID,
		EzID:         0,
		PKDataType:   schemapb.DataType_VarChar,
	})
	require.NoError(t, err)

	require.NoError(t, ch1.Apply(ctx, "v-enc", Write{
		Puts: []Put{
			{PK: dedup.VarCharPK(sentinelA)},
			{PK: dedup.VarCharPK(sentinelB)},
		},
		TimeTick: 10,
	}))
	require.NoError(t, ch1.Apply(ctx, "v-plain", Write{
		Puts:     []Put{{PK: dedup.VarCharPK(sentinelPlain)}},
		TimeTick: 10,
	}))
	ch1.ObserveTimeTick(20, WALTailSnapshot{})

	// Plaintext handover must NOT invoke the cipher and must NOT write PKSSTENC magic.
	committed, err := plainIdx.Handover(ctx)
	require.NoError(t, err)
	require.True(t, committed)
	assert.Equal(t, int64(0), c.encryptCalls.Load(), "plaintext handover must not touch cipher")
	plainView := committer.manifest("v-plain")
	require.Len(t, plainView.SSTs, 1)
	plainKey := pkroot.SSTKey(plainView.SSTBasePath, int64(plainView.SSTs[0].ID))
	rawPlain, err := cm.Read(ctx, plainKey)
	require.NoError(t, err)
	assert.False(t, bytes.HasPrefix(rawPlain, []byte(pkroot.SSTEnvelopeMagic)))

	// Encrypted handover must encrypt SST with PKSSTENC and hide all sentinel PK bytes.
	committed, err = encIdx.Handover(ctx)
	require.NoError(t, err)
	require.True(t, committed)
	assert.Equal(t, int64(1), c.encryptCalls.Load())
	encView := committer.manifest("v-enc")
	require.Len(t, encView.SSTs, 1)
	encRef := encView.SSTs[0]
	encKey := pkroot.SSTKey(encView.SSTBasePath, int64(encRef.ID))
	rawEnc, err := cm.Read(ctx, encKey)
	require.NoError(t, err)
	assert.True(t, bytes.HasPrefix(rawEnc, []byte(pkroot.SSTEnvelopeMagic)), "encrypted SST must start with PKSSTENC magic")
	assert.False(t, bytes.Contains(rawEnc, []byte(sentinelA)), "encrypted SST must not leak sentinelA plaintext")
	assert.False(t, bytes.Contains(rawEnc, []byte(sentinelB)), "encrypted SST must not leak sentinelB plaintext")

	// Verify SSTRef.Size invariant: Manifest records plaintext size, strictly smaller than ciphertext.
	localSSTStat, err := os.Stat(sstPath(encIdx.sstStore.dir, encRef.ID))
	require.NoError(t, err)
	assert.Equal(t, localSSTStat.Size(), encRef.Size, "Manifest SSTRef.Size must remain plaintext byte size")
	assert.Greater(t, int64(len(rawEnc)), encRef.Size, "ciphertext object includes envelope header + AEAD tag")

	sstDirToWipe := encIdx.sstStore.dir
	ch1.Close()

	// Life 2 (Warm Restart): local plaintext SST still exists; Recover and install make ZERO cipher calls.
	mgr2 := newCMEKTestManager(t, localRoot, cm, func() pkroot.Cipher { return c }, committer, neverScheduler{})
	decBeforeWarm := c.decryptCalls.Load()
	recWarm, err := Recover(ctx, mgr2, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 2}, Seed: 20},
		Metas: map[string]*streamingpb.VChannelMeta{
			"v-enc": encryptedTestMeta("v-enc", 1001, 55, schemapb.DataType_VarChar),
		},
	})
	require.NoError(t, err)
	assert.Equal(t, decBeforeWarm, c.decryptCalls.Load(), "Recover must not touch cipher during plaintext manifest lookup")
	warmIdx := mgr2.GetForTest("p").get("v-enc")
	require.NoError(t, warmIdx.install(ctx))
	assert.Equal(t, decBeforeWarm, c.decryptCalls.Load(), "warm restart reuses local plaintext SST with zero KMS/decrypt calls")
	assert.True(t, warmIdx.Ready())

	g, err := warmIdx.Decider().Decide(ctx, varcharInsertRequest(sentinelA, "unseen-key"))
	require.NoError(t, err)
	assert.Equal(t, []dedup.PK{dedup.VarCharPK(sentinelA)}, g.CompanionDeletePKs())
	g.NotAppended()
	recWarm.Close(ctx)

	// Life 3 (Cold Restart): wipe local sst/ dir; Recover makes ZERO cipher calls, install downloads & decrypts.
	require.NoError(t, os.RemoveAll(sstDirToWipe))
	mgr3 := newCMEKTestManager(t, localRoot, cm, func() pkroot.Cipher { return c }, committer, neverScheduler{})
	encBeforeCold := c.encryptCalls.Load()
	decBeforeCold := c.decryptCalls.Load()
	recCold, err := Recover(ctx, mgr3, RecoveryParam{
		PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p", Term: 3}, Seed: 20},
		Metas: map[string]*streamingpb.VChannelMeta{
			"v-enc": encryptedTestMeta("v-enc", 1001, 55, schemapb.DataType_VarChar),
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { recCold.Close(ctx) })
	assert.Equal(t, encBeforeCold, c.encryptCalls.Load(), "Recover must not call GetEncryptor")
	assert.Equal(t, decBeforeCold, c.decryptCalls.Load(), "Recover must not call GetDecryptor")

	coldIdx := mgr3.GetForTest("p").get("v-enc")
	require.NoError(t, coldIdx.install(ctx))
	assert.Equal(t, decBeforeCold+1, c.decryptCalls.Load(), "cold install decrypts the encrypted SST")
	assert.True(t, coldIdx.Ready())

	g, err = coldIdx.Decider().Decide(ctx, varcharInsertRequest(sentinelA, sentinelB, "fresh-key"))
	require.NoError(t, err)
	assert.ElementsMatch(t, []dedup.PK{dedup.VarCharPK(sentinelA), dedup.VarCharPK(sentinelB)}, g.CompanionDeletePKs())
	g.NotAppended()

	// Verify periodic manifest refresh downloads and decrypts a newer compacted SST cleanly.
	// Simulate compaction by uploading a copy of the decrypted SST under a new SST ID via the scoped store.
	compactedID := sst.ID(99001)
	compactedKey := pkroot.SSTKey(encView.SSTBasePath, int64(compactedID))
	require.NoError(t, coldIdx.sstStore.remote.UploadFile(ctx, compactedKey, sstPath(coldIdx.sstStore.dir, encRef.ID)))
	compactedRef := encRef
	compactedRef.ID = compactedID
	committer.SetManifest("v-enc", &FakeManifest{
		View: ManifestView{
			Version:            encView.Version + 1,
			SSTBasePath:        encView.SSTBasePath,
			CheckpointTimeTick: encView.CheckpointTimeTick,
			SSTs:               []sst.Info{compactedRef},
		},
	})
	decBeforeRefresh := c.decryptCalls.Load()
	mgr3.GetForTest("p").refreshManifests(ctx)
	assert.Equal(t, encView.Version+1, coldIdx.sstStore.version(), "refresh should install compacted encrypted manifest")
	assert.Equal(t, decBeforeRefresh+1, c.decryptCalls.Load(), "refresh should decrypt the new compacted SST")
}

func TestCMEKFailClosedHandoverWhenCipherUnavailable(t *testing.T) {
	cases := []struct {
		name      string
		failSetup func(c *aesGCMCMEKTestCipher, active *atomic.Bool)
		restore   func(c *aesGCMCMEKTestCipher, active *atomic.Bool)
	}{
		{
			name: "nil_cipher_plugin",
			failSetup: func(_ *aesGCMCMEKTestCipher, active *atomic.Bool) {
				active.Store(false)
			},
			restore: func(_ *aesGCMCMEKTestCipher, active *atomic.Bool) {
				active.Store(true)
			},
		},
		{
			name: "kms_key_revoked",
			failSetup: func(c *aesGCMCMEKTestCipher, active *atomic.Bool) {
				active.Store(true)
				c.SetRevoked(88, message.ErrKmsKeyInvalid)
			},
			restore: func(c *aesGCMCMEKTestCipher, _ *atomic.Bool) {
				c.SetRevoked(88, nil)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cm, cmRoot := newLocalCM(t)
			committer := NewFakeCommitter()
			committer.assign(1)
			c := newAESGCMCMEKTestCipher()
			var cipherActive atomic.Bool
			tc.failSetup(c, &cipherActive)

			provider := func() pkroot.Cipher {
				if !cipherActive.Load() {
					return nil
				}
				return c
			}

			var fatalCalled atomic.Bool
			mgr := newCMEKTestManager(t, t.TempDir(), cm, provider, committer, neverScheduler{})
			ch := mgr.New(PChannelConfig{
				PChannel: types.PChannelInfo{Name: "p", Term: 1},
				Seed:     10,
				OnFatal:  func(error) { fatalCalled.Store(true) },
			})
			ch.start(false)

			idx, _, err := ch.OpenIndex(ctx, IndexSpec{
				VChannel:     "v-enc",
				CollectionID: 2001,
				IndexID:      testIndexID,
				EzID:         88,
				PKDataType:   schemapb.DataType_VarChar,
			})
			require.NoError(t, err)
			require.NoError(t, ch.Apply(ctx, "v-enc", Write{
				Puts:     []Put{{PK: dedup.VarCharPK("secret-pk-never-plaintext")}},
				TimeTick: 15,
			}))
			ch.ObserveTimeTick(20, WALTailSnapshot{})
			assert.Equal(t, uint64(0), ch.LastAcked())

			// Direct Handover must fail closed with ErrUnavailable (non-fatal).
			committed, err := idx.Handover(ctx)
			require.Error(t, err)
			assert.False(t, committed)
			assert.True(t, errors.Is(err, pkroot.ErrUnavailable), "expected ErrUnavailable, got %v", err)
			assert.False(t, IsFatal(err), "cipher unavailability must not be fatal to the WAL")
			assert.Equal(t, uint64(0), idx.LastCommittedTimeTick())
			assert.Equal(t, uint64(0), ch.LastAcked(), "LastAcked must not advance on failed handover")
			assert.Empty(t, committer.requestList(), "CommitFlush must not be called when upload failed")

			// Verify ZERO objects were written to Object Store (no plaintext fallback).
			assert.Empty(t, listRegularFiles(t, cmRoot), "no object (and especially no plaintext SST) may be written when cipher is unavailable")

			// Driver runHandover must back off without calling OnFatal.
			ch.runHandover(ctx, idx, flushTriggerSize)
			assert.False(t, fatalCalled.Load(), "runHandover must not trigger OnFatal on ErrUnavailable")
			assert.Equal(t, 1, idx.schedule.failures)
			assert.False(t, idx.schedule.nextAttempt().IsZero(), "handover must enter backoff")

			// Restore cipher/key: next handover succeeds, encrypts SST, and advances LastAcked.
			tc.restore(c, &cipherActive)
			ch.runHandover(ctx, idx, flushTriggerSize)
			assert.False(t, fatalCalled.Load())
			assert.Equal(t, 0, idx.schedule.failures)
			assert.Equal(t, uint64(20), idx.LastCommittedTimeTick())
			assert.Equal(t, uint64(20), ch.LastAcked())

			view := committer.manifest("v-enc")
			require.Len(t, view.SSTs, 1)
			assert.Len(t, listRegularFiles(t, cmRoot), 1, "restored handover must write exactly one encrypted SST object")
			raw, err := cm.Read(ctx, pkroot.SSTKey(view.SSTBasePath, int64(view.SSTs[0].ID)))
			require.NoError(t, err)
			assert.True(t, bytes.HasPrefix(raw, []byte(pkroot.SSTEnvelopeMagic)))
			assert.False(t, bytes.Contains(raw, []byte("secret-pk-never-plaintext")))
		})
	}
}

func TestCMEKMultiTenantPChannelRevokedDBIsolation(t *testing.T) {
	ctx := context.Background()
	localRoot := t.TempDir()
	cm, _ := newLocalCM(t)
	committer := NewFakeCommitter()
	committer.assign(1)
	c := newAESGCMCMEKTestCipher()

	const (
		ezRevoked   = int64(101)
		ezHealthy   = int64(202)
		collRevoked = int64(1001)
		collHealthy = int64(2002)
	)

	// Life 1: both DBs on the same pchannel write and commit encrypted SSTs.
	mgr1 := newCMEKTestManager(t, localRoot, cm, func() pkroot.Cipher { return c }, committer, neverScheduler{})
	ch1 := mgr1.New(PChannelConfig{PChannel: types.PChannelInfo{Name: "p-shared", Term: 1}})
	ch1.start(false)

	idxRevoked1, _, err := ch1.OpenIndex(ctx, IndexSpec{
		VChannel: "v-revoked", CollectionID: collRevoked, IndexID: testIndexID, EzID: ezRevoked, PKDataType: schemapb.DataType_VarChar,
	})
	require.NoError(t, err)
	idxHealthy1, _, err := ch1.OpenIndex(ctx, IndexSpec{
		VChannel: "v-healthy", CollectionID: collHealthy, IndexID: testIndexID, EzID: ezHealthy, PKDataType: schemapb.DataType_VarChar,
	})
	require.NoError(t, err)

	require.NoError(t, ch1.Apply(ctx, "v-revoked", Write{
		Puts:     []Put{{PK: dedup.VarCharPK("revoked-db-pk-1")}},
		TimeTick: 10,
	}))
	require.NoError(t, ch1.Apply(ctx, "v-healthy", Write{
		Puts:     []Put{{PK: dedup.VarCharPK("healthy-db-pk-1")}},
		TimeTick: 10,
	}))
	ch1.ObserveTimeTick(20, WALTailSnapshot{})

	ok, err := idxRevoked1.Handover(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = idxHealthy1.Handover(ctx)
	require.NoError(t, err)
	require.True(t, ok)

	revokedSSTDir := idxRevoked1.sstStore.dir
	healthySSTDir := idxHealthy1.sstStore.dir
	ch1.Close()

	// Wipe both local sst/ directories to force cold start download for both DBs.
	require.NoError(t, os.RemoveAll(revokedSSTDir))
	require.NoError(t, os.RemoveAll(healthySSTDir))

	// Revoke ONLY ezRevoked's KMS key before WAL reopen.
	c.SetRevoked(ezRevoked, message.ErrKmsKeyInvalid)
	committer.assign(2)

	sched := &recordingScheduler{}
	var fatalMu sync.Mutex
	var fatals []error
	mgr2 := newCMEKTestManager(t, localRoot, cm, func() pkroot.Cipher { return c }, committer, neverScheduler{})

	encBefore := c.encryptCalls.Load()
	decBefore := c.decryptCalls.Load()
	rec, err := Recover(ctx, mgr2, RecoveryParam{
		PChannelConfig: PChannelConfig{
			PChannel: types.PChannelInfo{Name: "p-shared", Term: 2},
			Seed:     20,
			OnFatal: func(err error) {
				fatalMu.Lock()
				fatals = append(fatals, err)
				fatalMu.Unlock()
			},
		},
		Metas: map[string]*streamingpb.VChannelMeta{
			"v-revoked": encryptedTestMeta("v-revoked", collRevoked, ezRevoked, schemapb.DataType_VarChar),
			"v-healthy": encryptedTestMeta("v-healthy", collHealthy, ezHealthy, schemapb.DataType_VarChar),
		},
		Sched: sched,
	})
	require.NoError(t, err, "WAL open must succeed with plaintext manifests even when one DB's KMS key is revoked")
	t.Cleanup(func() { rec.Close(ctx) })
	assert.Equal(t, encBefore, c.encryptCalls.Load(), "Recover must touch zero KMS encrypt calls")
	assert.Equal(t, decBefore, c.decryptCalls.Load(), "Recover must touch zero KMS decrypt calls")

	require.NoError(t, rec.Run(ctx))
	tasks := sched.installTasksByVChannel()
	require.Contains(t, tasks, "v-revoked")
	require.Contains(t, tasks, "v-healthy")

	// Cold-start install of revoked DB must return ErrDelay (retryable), NOT trigger OnFatal or markWipe.
	err = tasks["v-revoked"].Execute(ctx)
	assert.True(t, errors.Is(err, nodescheduler.ErrDelay), "revoked DB installTask must return nodescheduler.ErrDelay, got %v", err)
	assert.False(t, tasks["v-revoked"].idx.Ready())
	fatalMu.Lock()
	assert.Empty(t, fatals, "revoked DB must NEVER trigger pchannel OnFatal")
	fatalMu.Unlock()
	rec.mu.Lock()
	assert.Empty(t, rec.wipe, "revoked DB ErrUnavailable must not mark local dir for corruption wipe")
	rec.mu.Unlock()

	// Healthy DB on the same pchannel installs, becomes ready, serves writes, hands over, and advances LastAcked.
	require.NoError(t, tasks["v-healthy"].Execute(ctx))
	healthyIdx := tasks["v-healthy"].idx
	assert.True(t, healthyIdx.Ready())

	g, err := healthyIdx.Decider().Decide(ctx, varcharInsertRequest("healthy-db-pk-1"))
	require.NoError(t, err)
	assert.Equal(t, []dedup.PK{dedup.VarCharPK("healthy-db-pk-1")}, g.CompanionDeletePKs())
	g.NotAppended()

	m := rec.Manager()
	require.NoError(t, m.Apply(ctx, "v-healthy", Write{
		Puts:     []Put{{PK: dedup.VarCharPK("healthy-db-pk-2")}},
		TimeTick: 30,
	}))
	m.ObserveTimeTick(40, WALTailSnapshot{})
	assert.Equal(t, uint64(20), m.LastAcked(), "dirty healthy DB holds LastAcked at its last commit")

	committed, err := healthyIdx.Handover(ctx)
	require.NoError(t, err)
	require.True(t, committed)
	assert.Equal(t, uint64(40), m.LastAcked(), "pchannel LastAcked advances freely while idle revoked DB is still waiting in ErrDelay")

	// Restore revoked DB's KMS key: next retry installs cleanly and serves its committed PKs.
	c.SetRevoked(ezRevoked, nil)
	require.NoError(t, tasks["v-revoked"].Execute(ctx))
	revokedIdx := tasks["v-revoked"].idx
	assert.True(t, revokedIdx.Ready())

	g, err = revokedIdx.Decider().Decide(ctx, varcharInsertRequest("revoked-db-pk-1"))
	require.NoError(t, err)
	assert.Equal(t, []dedup.PK{dedup.VarCharPK("revoked-db-pk-1")}, g.CompanionDeletePKs())
	g.NotAppended()

	fatalMu.Lock()
	assert.Empty(t, fatals)
	fatalMu.Unlock()
}

func TestCMEKOpenWiresHookutilCipherProviderLazily(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	localRoot := t.TempDir()
	params.Save(params.LocalStorageCfg.Path.Key, localRoot)
	defer params.Reset(params.LocalStorageCfg.Path.Key)

	// Start with no cipher plugin configured.
	restore := hookutil.SetTestCipher(nil)
	defer restore()

	ctx := context.Background()
	cm, _ := newLocalCM(t)
	committer := NewFakeCommitter()
	committer.assign(1)
	var nextID atomic.Int64
	nextID.Store(7000)

	// Open receives a bare objstore.New(cm) — just like internal/streamingnode/server/builder.go.
	mgr := Open(ctx, OpenDeps{
		Store:           objstore.New(cm),
		StorageRootPath: fakeStorageRoot,
		AllocID:         func(context.Context) (int64, error) { return nextID.Add(1), nil },
		Committer:       committer,
	})
	t.Cleanup(mgr.Close)

	ch := mgr.New(PChannelConfig{PChannel: types.PChannelInfo{Name: "p-open", Term: 1}})
	ch.start(false)

	// Plaintext collection works with nil cipher plugin.
	plainIdx, _, err := ch.OpenIndex(ctx, IndexSpec{
		VChannel: "v-plain", CollectionID: 3001, IndexID: testIndexID, EzID: 0, PKDataType: schemapb.DataType_Int64,
	})
	require.NoError(t, err)
	require.NoError(t, ch.Apply(ctx, "v-plain", Write{Puts: []Put{{PK: dedup.Int64PK(1)}}, TimeTick: 10}))
	ch.ObserveTimeTick(20, WALTailSnapshot{})
	committed, err := plainIdx.Handover(ctx)
	require.NoError(t, err)
	require.True(t, committed)

	// Encrypted collection fails closed with ErrUnavailable while hookutil.GetCipher() == nil.
	encIdx, _, err := ch.OpenIndex(ctx, IndexSpec{
		VChannel: "v-enc", CollectionID: 3002, IndexID: testIndexID, EzID: 99, PKDataType: schemapb.DataType_VarChar,
	})
	require.NoError(t, err)
	require.NoError(t, ch.Apply(ctx, "v-enc", Write{
		Puts:     []Put{{PK: dedup.VarCharPK("open-secret-sentinel")}},
		TimeTick: 25,
	}))
	ch.ObserveTimeTick(30, WALTailSnapshot{})

	committed, err = encIdx.Handover(ctx)
	require.Error(t, err)
	assert.False(t, committed)
	assert.True(t, errors.Is(err, pkroot.ErrUnavailable))

	// Dynamically install a hook.Cipher after Open: lazy provider picks it up immediately.
	testCipher := newAESGCMCMEKTestCipher()
	restore2 := hookutil.SetTestCipher(hookCipherWrapper{testCipher})
	defer restore2()

	committed, err = encIdx.Handover(ctx)
	require.NoError(t, err)
	require.True(t, committed)
	view := committer.manifest("v-enc")
	require.Len(t, view.SSTs, 1)
	raw, err := cm.Read(ctx, pkroot.SSTKey(view.SSTBasePath, int64(view.SSTs[0].ID)))
	require.NoError(t, err)
	assert.True(t, bytes.HasPrefix(raw, []byte(pkroot.SSTEnvelopeMagic)))
	assert.False(t, bytes.Contains(raw, []byte("open-secret-sentinel")))

	// Verify local sst dir is under localStorage.path/pk_index/_streaming/...
	assert.True(t, strings.HasPrefix(encIdx.sstStore.dir, filepath.Join(localRoot, common.PKIndexPath, "_streaming")))
}

func TestCMEKCorruptedCiphertextTriggersOnFatalAndWipe(t *testing.T) {
	cases := []struct {
		name   string
		tamper func(t *testing.T, raw []byte)
	}{
		{
			name: "ciphertext_payload",
			tamper: func(t *testing.T, raw []byte) {
				require.GreaterOrEqual(t, len(raw), pkroot.SSTEnvelopeFixedHeaderSize+pkroot.SSTEnvelopeSeekFooterSize)
				edekLen := int(binary.BigEndian.Uint16(raw[32:34]))
				cipherPayloadByte := pkroot.SSTEnvelopeFixedHeaderSize + edekLen + 4
				require.Less(t, cipherPayloadByte, len(raw)-pkroot.SSTEnvelopeSeekFooterSize)
				// Flip a byte inside the first ciphertext frame payload to break AEAD authentication.
				raw[cipherPayloadByte] ^= 0xff
			},
		},
		{
			name: "seek_footer_magic",
			tamper: func(t *testing.T, raw []byte) {
				require.NotEmpty(t, raw)
				// Flip a byte in the trailing SeekFooter magic.
				raw[len(raw)-1] ^= 0xff
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			localRoot := t.TempDir()
			cm, _ := newLocalCM(t)
			committer := NewFakeCommitter()
			committer.assign(1)
			c := newAESGCMCMEKTestCipher()

			mgr1 := newCMEKTestManager(t, localRoot, cm, func() pkroot.Cipher { return c }, committer, neverScheduler{})
			ch1 := mgr1.New(PChannelConfig{PChannel: types.PChannelInfo{Name: "p-corrupt", Term: 1}})
			ch1.start(false)
			idx1, _, err := ch1.OpenIndex(ctx, IndexSpec{
				VChannel: "v-enc", CollectionID: 4001, IndexID: testIndexID, EzID: 66, PKDataType: schemapb.DataType_VarChar,
			})
			require.NoError(t, err)
			require.NoError(t, ch1.Apply(ctx, "v-enc", Write{
				Puts:     []Put{{PK: dedup.VarCharPK("tamper-target-pk")}},
				TimeTick: 10,
			}))
			ch1.ObserveTimeTick(20, WALTailSnapshot{})
			committed, err := idx1.Handover(ctx)
			require.NoError(t, err)
			require.True(t, committed)

			view := committer.manifest("v-enc")
			require.Len(t, view.SSTs, 1)
			key := pkroot.SSTKey(view.SSTBasePath, int64(view.SSTs[0].ID))
			raw, err := cm.Read(ctx, key)
			require.NoError(t, err)
			tc.tamper(t, raw)
			require.NoError(t, cm.Write(ctx, key, raw))

			sstDir := idx1.sstStore.dir
			ch1.Close()
			require.NoError(t, os.RemoveAll(sstDir))

			sched := &recordingScheduler{}
			var fatalErr error
			mgr2 := newCMEKTestManager(t, localRoot, cm, func() pkroot.Cipher { return c }, committer, neverScheduler{})
			rec, err := Recover(ctx, mgr2, RecoveryParam{
				PChannelConfig: PChannelConfig{
					PChannel: types.PChannelInfo{Name: "p-corrupt", Term: 2},
					Seed:     20,
					OnFatal:  func(e error) { fatalErr = e },
				},
				Metas: map[string]*streamingpb.VChannelMeta{
					"v-enc": encryptedTestMeta("v-enc", 4001, 66, schemapb.DataType_VarChar),
				},
				Sched: sched,
			})
			require.NoError(t, err)
			t.Cleanup(func() { rec.Close(ctx) })
			require.NoError(t, rec.Run(ctx))

			tasks := sched.installTasksByVChannel()
			require.Contains(t, tasks, "v-enc")
			// Tampered envelope returns ErrCorrupted -> fatal -> triggers OnFatal and markWipe.
			require.NoError(t, tasks["v-enc"].Execute(ctx))
			require.Error(t, fatalErr)
			assert.True(t, errors.Is(fatalErr, pkroot.ErrCorrupted), "expected ErrCorrupted, got %v", fatalErr)
			rec.mu.Lock()
			_, wiped := rec.wipe["v-enc"]
			rec.mu.Unlock()
			assert.True(t, wiped, "tampered envelope must mark vchannel for wipe")
		})
	}
}

func TestCMEKRejectsMalformedOrDuplicateEzID(t *testing.T) {
	cases := []struct {
		name  string
		props []*commonpb.KeyValuePair
	}{
		{
			name:  "malformed_non_numeric",
			props: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "bad"}},
		},
		{
			name:  "malformed_empty",
			props: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: ""}},
		},
		{
			name:  "non_positive_zero",
			props: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "0"}},
		},
		{
			name:  "non_positive_negative",
			props: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "-5"}},
		},
		{
			name: "duplicate_ez_id",
			props: []*commonpb.KeyValuePair{
				{Key: common.EncryptionEzIDKey, Value: "19"},
				{Key: common.EncryptionEzIDKey, Value: "20"},
			},
		},
	}

	for _, tc := range cases {
		t.Run("recover/"+tc.name, func(t *testing.T) {
			ctx := context.Background()
			cm, _ := newLocalCM(t)
			committer := NewFakeCommitter()
			c := newAESGCMCMEKTestCipher()
			mgr := newCMEKTestManager(t, t.TempDir(), cm, func() pkroot.Cipher { return c }, committer, neverScheduler{})

			meta := testMeta("v-bad", 5001, schemapb.DataType_VarChar, false)
			meta.GetCollectionInfo().GetSchemas()[0].GetSchema().Properties = tc.props

			_, err := Recover(ctx, mgr, RecoveryParam{
				PChannelConfig: PChannelConfig{PChannel: types.PChannelInfo{Name: "p-bad", Term: 1}},
				Metas:          map[string]*streamingpb.VChannelMeta{"v-bad": meta},
			})
			require.Error(t, err)
			assert.True(t, errors.Is(err, merr.ErrParameterInvalid), "expected ErrParameterInvalid, got %v", err)
			assert.Nil(t, mgr.GetForTest("p-bad"), "failed recovery must not leave pchannel open")
		})

		t.Run("live_create_index/"+tc.name, func(t *testing.T) {
			ctx := context.Background()
			cm, _ := newLocalCM(t)
			committer := NewFakeCommitter()
			c := newAESGCMCMEKTestCipher()
			mgr := newCMEKTestManager(t, t.TempDir(), cm, func() pkroot.Cipher { return c }, committer, neverScheduler{})

			schema := testMeta("v-bad-live", 5002, schemapb.DataType_VarChar, false).GetCollectionInfo().GetSchemas()[0].GetSchema()
			schema.Properties = tc.props
			states := map[string]VChannelState{
				"v-bad-live": {
					EverWritten: streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER,
					PKIndex: &streamingpb.PKIndexOfVChannel{
						IndexId:            testIndexID,
						FieldId:            testPKFieldID,
						CheckpointTimeTick: 20,
					},
					Schema: schema,
				},
			}
			rec, err := Recover(ctx, mgr, RecoveryParam{
				PChannelConfig: PChannelConfig{
					PChannel: types.PChannelInfo{Name: "p-bad-live", Term: 1},
					VChannelState: func(vch string) (VChannelState, bool) {
						st, ok := states[vch]
						return st, ok
					},
				},
			})
			require.NoError(t, err)
			t.Cleanup(func() { rec.Close(ctx) })

			rec.ObserveMessage(ctx, createIndexMsg("v-bad-live", 5002, testIndexID, common.KVIndexType, 20))
			err = rec.Run(ctx)
			require.Error(t, err)
			assert.True(t, errors.Is(err, merr.ErrParameterInvalid), "expected ErrParameterInvalid, got %v", err)
			assert.Nil(t, mgr.GetForTest("p-bad-live").get("v-bad-live"), "malformed cipher.ezID must never open a plaintext index")
		})
	}
}
