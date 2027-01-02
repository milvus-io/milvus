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

package compaction

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/objstore"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
)

type testCMEKState struct {
	mu           sync.Mutex
	nextEDEK     int
	keysByEDEK   map[string]byte
	encryptorErr error
	decryptorErr error
	allowedEZs   map[int64]bool
}

func newTestCMEKState(ezIDs ...int64) *testCMEKState {
	allowed := make(map[int64]bool, len(ezIDs))
	for _, id := range ezIDs {
		allowed[id] = true
	}
	return &testCMEKState{
		keysByEDEK: make(map[string]byte),
		allowedEZs: allowed,
	}
}

func (c *testCMEKState) GetEncryptor(ezID, collectionID int64) (pkindex.Encryptor, []byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.encryptorErr != nil {
		return nil, nil, c.encryptorErr
	}
	if !c.allowedEZs[ezID] {
		return nil, nil, errors.Newf("ez %d not registered", ezID)
	}
	c.nextEDEK++
	edek := []byte(fmt.Sprintf("edek-%d-%d-%d", ezID, collectionID, c.nextEDEK))
	mask := 0x5a ^ byte(c.nextEDEK)
	if mask == 0 {
		mask = 0x3c
	}
	c.keysByEDEK[string(edek)] = mask
	return xorCrypto{mask: mask}, edek, nil
}

func (c *testCMEKState) GetDecryptor(ezID, _ int64, safeKey []byte) (pkindex.Decryptor, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.decryptorErr != nil {
		return nil, c.decryptorErr
	}
	if !c.allowedEZs[ezID] {
		return nil, errors.Newf("ez %d not registered", ezID)
	}
	mask, ok := c.keysByEDEK[string(safeKey)]
	if !ok {
		return nil, errors.Newf("unknown edek %q", string(safeKey))
	}
	return xorCrypto{mask: mask}, nil
}

type xorCrypto struct {
	mask byte
}

func (x xorCrypto) Encrypt(plain []byte) ([]byte, error) {
	out := make([]byte, len(plain)+4)
	for i, b := range plain {
		out[i] = b ^ x.mask
	}
	copy(out[len(plain):], []byte("TAG!"))
	return out, nil
}

func (x xorCrypto) Decrypt(cipher []byte) ([]byte, error) {
	if len(cipher) < 4 || !bytes.Equal(cipher[len(cipher)-4:], []byte("TAG!")) {
		return nil, errors.New("authentication tag mismatch")
	}
	plain := make([]byte, len(cipher)-4)
	for i, b := range cipher[:len(cipher)-4] {
		plain[i] = b ^ x.mask
	}
	return plain, nil
}

func parseEnvelopeHeader(t *testing.T, raw []byte) (ezID int64, plainSize int64, edek []byte) {
	t.Helper()
	require.GreaterOrEqual(t, len(raw), pkindex.SSTEnvelopeFixedHeaderSize+pkindex.SSTEnvelopeSeekFooterSize)
	require.Equal(t, pkindex.SSTEnvelopeMagic, string(raw[:8]))
	require.Equal(t, pkindex.SSTEnvelopeVersion, binary.BigEndian.Uint16(raw[8:10]))
	require.Equal(t, uint16(0), binary.BigEndian.Uint16(raw[10:12]))
	ezID = int64(binary.BigEndian.Uint64(raw[12:20]))
	plainSize = int64(binary.BigEndian.Uint64(raw[20:28]))
	chunkSize := binary.BigEndian.Uint32(raw[28:32])
	require.Equal(t, uint32(pkindex.SSTEnvelopeChunkSize), chunkSize)
	edekLen := int(binary.BigEndian.Uint16(raw[32:34]))
	require.Greater(t, edekLen, 0)
	headerEnd := pkindex.SSTEnvelopeFixedHeaderSize + edekLen
	require.GreaterOrEqual(t, len(raw), headerEnd+pkindex.SSTEnvelopeSeekFooterSize)
	edek = append([]byte(nil), raw[pkindex.SSTEnvelopeFixedHeaderSize:headerEnd]...)

	footerStart := len(raw) - pkindex.SSTEnvelopeSeekFooterSize
	footer := raw[footerStart:]
	idxOff := binary.BigEndian.Uint64(footer[0:8])
	frameCount := binary.BigEndian.Uint32(footer[8:12])
	require.Equal(t, pkindex.SSTEnvelopeFooterVersion, binary.BigEndian.Uint16(footer[12:14]))
	require.Equal(t, uint16(0), binary.BigEndian.Uint16(footer[14:16]))
	require.Equal(t, pkindex.SSTEnvelopeFooterMagic, string(footer[20:28]))
	require.Equal(t, uint64(footerStart)-uint64(frameCount)*8, idxOff)
	wantCRC := crc32.Checksum(raw[idxOff:len(raw)-12], crc32.MakeTable(crc32.Castagnoli))
	require.Equal(t, wantCRC, binary.BigEndian.Uint32(footer[16:20]))
	if frameCount > 0 {
		require.Equal(t, uint64(headerEnd), binary.BigEndian.Uint64(raw[idxOff:idxOff+8]))
	} else {
		require.Equal(t, uint64(headerEnd), idxOff)
	}
	return ezID, plainSize, edek
}

func uploadScopedInput(t *testing.T, store pkindex.Store, base string, id int64, kv ...string) *pkindexpb.SSTRef {
	t.Helper()
	dir := t.TempDir()
	w, err := sst.NewWriter(dir, sst.ID(id))
	require.NoError(t, err)
	for i := 0; i+1 < len(kv); i += 2 {
		require.NoError(t, w.Add([]byte(kv[i]), []byte(kv[i+1])))
	}
	info, err := w.Close()
	require.NoError(t, err)
	require.NoError(t, store.UploadFile(context.Background(), pkindex.SSTKey(base, id), filepath.Join(dir, sst.FileName(sst.ID(id)))))
	return &pkindexpb.SSTRef{
		Id: id, Size: info.Size, MinKey: info.MinKey, MaxKey: info.MaxKey,
		NumEntries: info.NumEntries, TableFormat: uint32(info.TableFormat),
	}
}

func TestExecutorEncryptedCompactionRoundtrip(t *testing.T) {
	const (
		ezID   int64 = 42
		collID int64 = 1001
	)
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	cipher := newTestCMEKState(ezID)
	baseStore := objstore.New(cm, objstore.WithCipher(cipher))
	scoped := baseStore.ForScope(pkindex.CipherScope{EzID: ezID, CollectionID: collID})

	base := filepath.Join(root, "pk_index", "1001", "sst")
	sentinelA := "secret-pk-sentinel-0001-alpha"
	sentinelB := "secret-pk-sentinel-0002-beta"
	sentinelC := "secret-pk-sentinel-0003-gamma"
	sentinelD := "secret-pk-sentinel-0004-delta"

	// Build two encrypted input SSTs with overlapping keys and large values so
	// target_file_size splits the compacted output into multiple encrypted SSTs.
	valPad := string(bytes.Repeat([]byte("V"), 512))
	newer := uploadScopedInput(t, scoped, base, 2,
		sentinelA, "new-"+valPad,
		sentinelB, "b-"+valPad,
	)
	older := uploadScopedInput(t, scoped, base, 1,
		sentinelA, "old-"+valPad,
		sentinelC, "c-"+valPad,
		sentinelD, "d-"+valPad,
	)

	// Verify encrypted inputs on object storage contain no plaintext sentinel.
	for _, inID := range []int64{1, 2} {
		raw, err := cm.Read(context.Background(), pkindex.SSTKey(base, inID))
		require.NoError(t, err)
		require.True(t, bytes.HasPrefix(raw, []byte(pkindex.SSTEnvelopeMagic)))
		require.NotContains(t, string(raw), "secret-pk-sentinel")
	}

	cfg := Config{
		LocalRoot:       filepath.Join(t.TempDir(), "pkindex_compaction"),
		TerminalTaskTTL: time.Hour,
		TaskSlot:        4,
		Parallelism:     1,
	}
	exec, err := New(context.Background(), cfg, fixedStore(baseStore))
	require.NoError(t, err)
	defer exec.Close()

	req := &pkindexpb.CompactionRequest{
		TaskId:         77,
		CollectionId:   collID,
		Vchannel:       "ch_0v0",
		SstBasePath:    base,
		Inputs:         []*pkindexpb.SSTRef{newer, older},
		SortedRunId:    9,
		OutputIdBegin:  100,
		OutputIdEnd:    120,
		TargetFileSize: 1, // force splitting across multiple output SSTs
		EzId:           ezID,
	}
	require.NoError(t, exec.Create(context.Background(), "test", req, 0, taskcommon.Resource{}))
	result := waitState(t, exec, 77, taskcommon.Finished)
	require.GreaterOrEqual(t, len(result.GetOutputs()), 2, "expected multiple output SSTs to verify distinct EDEKs")

	seenEDEKs := map[string]struct{}{}
	merged := map[string]string{}
	downloadDir := t.TempDir()
	for _, out := range result.GetOutputs() {
		objKey := pkindex.SSTKey(base, out.GetId())
		raw, err := cm.Read(context.Background(), objKey)
		require.NoError(t, err)
		gotEZ, plainSize, edek := parseEnvelopeHeader(t, raw)
		require.Equal(t, ezID, gotEZ)
		require.Equal(t, out.GetSize(), plainSize, "SSTRef.Size must match plaintext SST size")
		require.Greater(t, int64(len(raw)), out.GetSize(), "encrypted SST object must include envelope overhead")
		require.NotContains(t, string(raw), "secret-pk-sentinel")
		seenEDEKs[string(edek)] = struct{}{}

		// Decrypt via scoped store and verify Pebble SST contents and ExpectSize.
		localPath := filepath.Join(downloadDir, sst.FileName(sst.ID(out.GetId())))
		require.NoError(t, scoped.DownloadFile(context.Background(), objKey, localPath))
		r, err := sst.OpenReader(localPath, nil, sst.ExpectSize(out.GetSize()))
		require.NoError(t, err)
		it, err := r.NewIter()
		require.NoError(t, err)
		for ok := it.First(); ok; ok = it.Next() {
			merged[string(it.Key())] = string(it.Value())
		}
		require.NoError(t, it.Error())
		require.NoError(t, it.Close())
		require.NoError(t, r.Close())
	}
	require.Len(t, seenEDEKs, len(result.GetOutputs()), "each encrypted output SST must have a fresh distinct EDEK")
	require.Equal(t, map[string]string{
		sentinelA: "new-" + valPad,
		sentinelB: "b-" + valPad,
		sentinelC: "c-" + valPad,
		sentinelD: "d-" + valPad,
	}, merged)
}

func TestExecutorEncryptedFailClosed(t *testing.T) {
	const (
		ezID   int64 = 42
		collID int64 = 1001
	)

	newExec := func(t *testing.T, store Store) *Executor {
		t.Helper()
		cfg := Config{
			LocalRoot:       filepath.Join(t.TempDir(), "pkindex_compaction"),
			TerminalTaskTTL: time.Hour,
			TaskSlot:        4,
			Parallelism:     1,
		}
		e, err := New(context.Background(), cfg, fixedStore(store))
		require.NoError(t, err)
		t.Cleanup(e.Close)
		return e
	}

	t.Run("nil cipher fails closed as retriable and writes nothing", func(t *testing.T) {
		root := t.TempDir()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
		writerStore := objstore.New(cm, objstore.WithCipher(newTestCMEKState(ezID)))
		base := filepath.Join(root, "sst")
		in := uploadScopedInput(t, writerStore.ForScope(pkindex.CipherScope{EzID: ezID, CollectionID: collID}), base, 1, "k1", "v1")

		nilCipherStore := objstore.New(cm) // cipher == nil
		exec := newExec(t, nilCipherStore)
		req := &pkindexpb.CompactionRequest{
			TaskId: 1, CollectionId: collID, Vchannel: "v", SstBasePath: base,
			Inputs: []*pkindexpb.SSTRef{in}, SortedRunId: 2, OutputIdBegin: 10, OutputIdEnd: 15, TargetFileSize: 1 << 20,
			EzId: ezID,
		}
		require.NoError(t, exec.Create(context.Background(), "test", req, 0, taskcommon.Resource{}))
		res := waitState(t, exec, 1, taskcommon.Failed)
		require.True(t, res.GetRetriable(), "nil cipher must be ErrUnavailable (retriable), not ErrCorrupted")
		_, err := os.Stat(pkindex.SSTKey(base, 10))
		require.True(t, os.IsNotExist(err))
	})

	t.Run("missing key on decrypt fails closed as retriable", func(t *testing.T) {
		root := t.TempDir()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
		writerCipher := newTestCMEKState(ezID)
		base := filepath.Join(root, "sst")
		in := uploadScopedInput(t, objstore.New(cm, objstore.WithCipher(writerCipher)).ForScope(pkindex.CipherScope{EzID: ezID, CollectionID: collID}), base, 1, "k1", "v1")

		// Reader cipher does not have ezID registered.
		missingKeyCipher := newTestCMEKState(999)
		exec := newExec(t, objstore.New(cm, objstore.WithCipher(missingKeyCipher)))
		req := &pkindexpb.CompactionRequest{
			TaskId: 2, CollectionId: collID, Vchannel: "v", SstBasePath: base,
			Inputs: []*pkindexpb.SSTRef{in}, SortedRunId: 2, OutputIdBegin: 10, OutputIdEnd: 15, TargetFileSize: 1 << 20,
			EzId: ezID,
		}
		require.NoError(t, exec.Create(context.Background(), "test", req, 0, taskcommon.Resource{}))
		res := waitState(t, exec, 2, taskcommon.Failed)
		require.True(t, res.GetRetriable())
		_, err := os.Stat(pkindex.SSTKey(base, 10))
		require.True(t, os.IsNotExist(err))
	})

	t.Run("key revoked before output upload fails closed without writing plaintext", func(t *testing.T) {
		root := t.TempDir()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
		cipher := newTestCMEKState(ezID)
		store := objstore.New(cm, objstore.WithCipher(cipher))
		base := filepath.Join(root, "sst")
		in := uploadScopedInput(t, store.ForScope(pkindex.CipherScope{EzID: ezID, CollectionID: collID}), base, 1, "k1", "v1")

		// Simulate key revocation before compaction uploads output.
		cipher.mu.Lock()
		cipher.encryptorErr = errors.New("kms key revoked")
		cipher.mu.Unlock()

		exec := newExec(t, store)
		req := &pkindexpb.CompactionRequest{
			TaskId: 3, CollectionId: collID, Vchannel: "v", SstBasePath: base,
			Inputs: []*pkindexpb.SSTRef{in}, SortedRunId: 2, OutputIdBegin: 10, OutputIdEnd: 15, TargetFileSize: 1 << 20,
			EzId: ezID,
		}
		require.NoError(t, exec.Create(context.Background(), "test", req, 0, taskcommon.Resource{}))
		res := waitState(t, exec, 3, taskcommon.Failed)
		require.True(t, res.GetRetriable())
		_, err := os.Stat(pkindex.SSTKey(base, 10))
		require.True(t, os.IsNotExist(err), "must not upload plaintext or partial output when encryption fails")
	})

	t.Run("non-scoped store fails closed for encrypted request", func(t *testing.T) {
		exec, store := testExecutor(t, time.Hour)
		in := uploadInput(t, store, "sst/1/v", 1, "k1", "v1")
		req := &pkindexpb.CompactionRequest{
			TaskId: 4, CollectionId: collID, Vchannel: "v", SstBasePath: "sst/1/v",
			Inputs: []*pkindexpb.SSTRef{in}, SortedRunId: 2, OutputIdBegin: 10, OutputIdEnd: 15, TargetFileSize: 1 << 20,
			EzId: ezID,
		}
		require.NoError(t, exec.Create(context.Background(), "test", req, 0, taskcommon.Resource{}))
		res := waitState(t, exec, 4, taskcommon.Failed)
		require.True(t, res.GetRetriable())
	})

	t.Run("plaintext input for encrypted request fails as corrupted", func(t *testing.T) {
		root := t.TempDir()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
		store := objstore.New(cm, objstore.WithCipher(newTestCMEKState(ezID)))
		base := filepath.Join(root, "sst")
		// Upload plaintext SST (EzID == 0).
		in := uploadScopedInput(t, store.ForScope(pkindex.CipherScope{}), base, 1, "k1", "v1")

		exec := newExec(t, store)
		req := &pkindexpb.CompactionRequest{
			TaskId: 5, CollectionId: collID, Vchannel: "v", SstBasePath: base,
			Inputs: []*pkindexpb.SSTRef{in}, SortedRunId: 2, OutputIdBegin: 10, OutputIdEnd: 15, TargetFileSize: 1 << 20,
			EzId: ezID,
		}
		require.NoError(t, exec.Create(context.Background(), "test", req, 0, taskcommon.Resource{}))
		res := waitState(t, exec, 5, taskcommon.Failed)
		require.False(t, res.GetRetriable(), "plaintext input for encrypted scope must be ErrCorrupted")
	})

	t.Run("encrypted input for plaintext request fails as corrupted", func(t *testing.T) {
		root := t.TempDir()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
		store := objstore.New(cm, objstore.WithCipher(newTestCMEKState(ezID)))
		base := filepath.Join(root, "sst")
		// Upload encrypted SST (EzID > 0).
		in := uploadScopedInput(t, store.ForScope(pkindex.CipherScope{EzID: ezID, CollectionID: collID}), base, 1, "k1", "v1")

		exec := newExec(t, store)
		req := &pkindexpb.CompactionRequest{
			TaskId: 6, CollectionId: collID, Vchannel: "v", SstBasePath: base,
			Inputs: []*pkindexpb.SSTRef{in}, SortedRunId: 2, OutputIdBegin: 10, OutputIdEnd: 15, TargetFileSize: 1 << 20,
			EzId: 0,
		}
		require.NoError(t, exec.Create(context.Background(), "test", req, 0, taskcommon.Resource{}))
		res := waitState(t, exec, 6, taskcommon.Failed)
		require.False(t, res.GetRetriable(), "encrypted input for plaintext scope must be ErrCorrupted")
	})

	t.Run("negative ez_id is rejected at admission", func(t *testing.T) {
		exec, _ := testExecutor(t, time.Hour)
		req := &pkindexpb.CompactionRequest{
			TaskId: 7, CollectionId: collID, Vchannel: "v", SstBasePath: "b",
			Inputs: []*pkindexpb.SSTRef{{Id: 1, Size: 1}}, SortedRunId: 2, OutputIdBegin: 10, OutputIdEnd: 15, TargetFileSize: 1 << 20,
			EzId: -1,
		}
		err := exec.Create(context.Background(), "test", req, 0, taskcommon.Resource{})
		require.Error(t, err)
		require.ErrorIs(t, err, errInvalidRequest)
	})
}

func TestExecutorEncryptedDiskAdmissionBoundary(t *testing.T) {
	const (
		inputBytes     int64 = 64 << 20 // 64 MiB
		targetFileSize int64 = 32 << 20 // 32 MiB
		diskMargin     int64 = 16 << 20 // 16 MiB
	)
	plainNeed := uint64(inputBytes) * 2
	encPeak := targetFileSize // min(inputBytes, targetFileSize)
	encExtra := uint64(encPeak) + uint64(pkindex.EstimateSSTEnvelopeOverhead(encPeak))
	encNeed := plainNeed + encExtra

	newExecWithFree := func(t *testing.T, free uint64) *Executor {
		t.Helper()
		root := t.TempDir()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
		store := objstore.New(cm, objstore.WithCipher(newTestCMEKState(42)))
		cfg := Config{
			LocalRoot:       filepath.Join(t.TempDir(), "pkindex_compaction"),
			TerminalTaskTTL: time.Hour,
			TaskSlot:        4,
			Parallelism:     1,
			DiskMargin:      diskMargin,
		}
		exec, err := New(context.Background(), cfg, fixedStore(store))
		require.NoError(t, err)
		exec.freeDisk = func(string) (uint64, error) { return free, nil }
		t.Cleanup(exec.Close)
		return exec
	}

	makeReq := func(taskID, ezID int64) *pkindexpb.CompactionRequest {
		return &pkindexpb.CompactionRequest{
			TaskId: taskID, CollectionId: 1001, Vchannel: "v", SstBasePath: "sst",
			Inputs:         []*pkindexpb.SSTRef{{Id: 1, Size: inputBytes}},
			SortedRunId:    2,
			OutputIdBegin:  10,
			OutputIdEnd:    20,
			TargetFileSize: targetFileSize,
			EzId:           ezID,
		}
	}

	// Free space just enough for plaintext (2*inputBytes + margin), NOT enough for encrypted (*.enc.tmp).
	tightFree := plainNeed + uint64(diskMargin)
	execEncTight := newExecWithFree(t, tightFree)
	err := execEncTight.Create(context.Background(), "test", makeReq(1, 42), 0, taskcommon.Resource{})
	require.Error(t, err)
	require.True(t, errors.Is(err, pkindex.ErrUnavailable), "encrypted task must reserve *.enc.tmp peak and reject with ErrUnavailable")

	execPlainTight := newExecWithFree(t, tightFree)
	require.NoError(t, execPlainTight.Create(context.Background(), "test", makeReq(2, 0), 0, taskcommon.Resource{}))

	// One byte below encrypted need still rejects; exact encrypted need + margin admits.
	execEncBelow := newExecWithFree(t, encNeed+uint64(diskMargin)-1)
	err = execEncBelow.Create(context.Background(), "test", makeReq(3, 42), 0, taskcommon.Resource{})
	require.Error(t, err)
	require.True(t, errors.Is(err, pkindex.ErrUnavailable))

	execEncExact := newExecWithFree(t, encNeed+uint64(diskMargin))
	require.NoError(t, execEncExact.Create(context.Background(), "test", makeReq(4, 42), 0, taskcommon.Resource{}))
}
