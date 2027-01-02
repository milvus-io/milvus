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

package objstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"hash/crc32"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// countingChunkManager wraps a ChunkManager to record Size/ReadAt counts and
// inject transport or short-read faults.
type countingChunkManager struct {
	storage.ChunkManager
	sizeCalls   atomic.Int64
	readAtCalls atomic.Int64

	sizeErr   func(key string) error
	readAtFn  func(ctx context.Context, key string, off, length int64) ([]byte, error)
	shortRead bool // if true, trims 1 byte from ReadAt result with err == nil (mimicking RemoteChunkManager EOF)
}

func (cm *countingChunkManager) Size(ctx context.Context, filePath string) (int64, error) {
	cm.sizeCalls.Add(1)
	if cm.sizeErr != nil {
		if err := cm.sizeErr(filePath); err != nil {
			return 0, err
		}
	}
	return cm.ChunkManager.Size(ctx, filePath)
}

func (cm *countingChunkManager) ReadAt(ctx context.Context, filePath string, off, length int64) ([]byte, error) {
	cm.readAtCalls.Add(1)
	if cm.readAtFn != nil {
		return cm.readAtFn(ctx, filePath, off, length)
	}
	data, err := cm.ChunkManager.ReadAt(ctx, filePath, off, length)
	if err == nil && cm.shortRead && len(data) > 0 {
		return data[:len(data)-1], nil
	}
	return data, err
}

// passthroughCipher encrypts/decrypts by XORing with a fixed byte so tests can
// construct arbitrary valid Seekable PKSSTENC V1 envelopes (e.g., 4 KiB chunks
// or > 4 KiB EDEKs) without high CPU cost.
type passthroughCipher struct {
	mask            byte
	edek            []byte
	getDecryptorErr error
	returnNilDec    bool
	wrongPlainLen   bool
}

func (c *passthroughCipher) GetEncryptor(ezID, collectionID int64) (pkindex.Encryptor, []byte, error) {
	edek := c.edek
	if len(edek) == 0 {
		edek = []byte("edek-v1")
	}
	return passthroughCrypto{mask: c.mask}, edek, nil
}

func (c *passthroughCipher) GetDecryptor(ezID, collectionID int64, safeKey []byte) (pkindex.Decryptor, error) {
	if c.getDecryptorErr != nil {
		return nil, c.getDecryptorErr
	}
	if c.returnNilDec {
		return nil, nil
	}
	return passthroughCrypto{mask: c.mask, wrongPlainLen: c.wrongPlainLen}, nil
}

type passthroughCrypto struct {
	mask          byte
	wrongPlainLen bool
}

func (p passthroughCrypto) Encrypt(plain []byte) ([]byte, error) {
	out := make([]byte, len(plain))
	for i, b := range plain {
		out[i] = b ^ p.mask
	}
	return out, nil
}

func (p passthroughCrypto) Decrypt(ct []byte) ([]byte, error) {
	out := make([]byte, len(ct))
	for i, b := range ct {
		out[i] = b ^ p.mask
	}
	if p.wrongPlainLen && len(out) > 0 {
		return out[:len(out)-1], nil
	}
	return out, nil
}

// buildCustomPKSSTENC builds a valid Seekable PKSSTENC V1 object with a custom
// chunkSize and EDEK, allowing tests to cover large EDEKs (> 4 KiB) and split
// FrameIndex (> 64 KiB tail window) without multi-GiB memory allocation.
func buildCustomPKSSTENC(t *testing.T, plain []byte, ezID, chunkSize int64, edek []byte, mask byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	var fixed [pkindex.SSTEnvelopeFixedHeaderSize]byte
	copy(fixed[0:8], pkindex.SSTEnvelopeMagic)
	binary.BigEndian.PutUint16(fixed[8:10], pkindex.SSTEnvelopeVersion)
	binary.BigEndian.PutUint16(fixed[10:12], 0)
	binary.BigEndian.PutUint64(fixed[12:20], uint64(ezID))
	binary.BigEndian.PutUint64(fixed[20:28], uint64(len(plain)))
	binary.BigEndian.PutUint32(fixed[28:32], uint32(chunkSize))
	binary.BigEndian.PutUint16(fixed[32:34], uint16(len(edek)))
	buf.Write(fixed[:])
	buf.Write(edek)

	var offsets []uint64
	var lenBuf [4]byte
	for off := 0; off < len(plain); off += int(chunkSize) {
		end := min(len(plain), off+int(chunkSize))
		offsets = append(offsets, uint64(buf.Len()))
		ct := make([]byte, end-off)
		for i, b := range plain[off:end] {
			ct[i] = b ^ mask
		}
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(ct)))
		buf.Write(lenBuf[:])
		buf.Write(ct)
	}

	frameIndexOffset := uint64(buf.Len())
	crcHash := crc32.New(crc32.MakeTable(crc32.Castagnoli))
	var offBuf [8]byte
	for _, o := range offsets {
		binary.BigEndian.PutUint64(offBuf[:], o)
		crcHash.Write(offBuf[:])
		buf.Write(offBuf[:])
	}
	var footer [pkindex.SSTEnvelopeSeekFooterSize]byte
	binary.BigEndian.PutUint64(footer[0:8], frameIndexOffset)
	binary.BigEndian.PutUint32(footer[8:12], uint32(len(offsets)))
	binary.BigEndian.PutUint16(footer[12:14], pkindex.SSTEnvelopeFooterVersion)
	binary.BigEndian.PutUint16(footer[14:16], 0)
	crcHash.Write(footer[0:16])
	binary.BigEndian.PutUint32(footer[16:20], crcHash.Sum32())
	copy(footer[20:28], pkindex.SSTEnvelopeFooterMagic)
	buf.Write(footer[:])
	return buf.Bytes()
}

func TestOpenReadableRoundTripPlainAndEncrypted(t *testing.T) {
	ctx := context.Background()
	sizes := []int{
		0,
		1,
		7,
		4096,
		128 << 10,
		(1 << 20) + 123, // crosses 1 MiB chunk boundary
		(5 << 20) + 777, // 6 encrypted frames (> 4 MiB read-ahead window)
	}

	for _, encrypted := range []bool{false, true} {
		mode := "plaintext"
		if encrypted {
			mode = "encrypted"
		}
		t.Run(mode, func(t *testing.T) {
			for _, sz := range sizes {
				cm, root := newLocal(t)
				plain := make([]byte, sz)
				if sz > 0 {
					_, err := rand.Read(plain)
					require.NoError(t, err)
					// Ensure plaintext test data does not start with PKSSTENC magic.
					plain[0] = 'X'
				}
				src := filepath.Join(t.TempDir(), "src.sst")
				require.NoError(t, os.WriteFile(src, plain, 0o600))

				var store *Store
				if encrypted {
					store = New(cm, WithCipher(newTestAESGCMCipher(t)), WithScope(pkindex.CipherScope{EzID: 42, CollectionID: 7}))
				} else {
					store = New(cm)
				}
				key := filepath.Join(root, "sst", "obj.sst")
				require.NoError(t, store.UploadFile(ctx, key, src))

				// Open with a handshake context that is canceled immediately after OpenReadable.
				openCtx, cancelOpen := context.WithCancel(ctx)
				rd, err := store.OpenReadable(openCtx, key, int64(sz))
				require.NoError(t, err)
				cancelOpen()
				defer rd.Close()
				assert.Equal(t, int64(sz), rd.Size())

				// Full ReadAt verification (including cross-frame span).
				got := make([]byte, sz)
				require.NoError(t, rd.ReadAt(ctx, got, 0))
				assert.Equal(t, plain, got)

				// Concurrent random ReadAt calls under -race.
				if sz > 16 {
					var wg sync.WaitGroup
					for g := 0; g < 4; g++ {
						wg.Add(1)
						go func(seed int) {
							defer wg.Done()
							off := int64((seed * 997) % (sz - 16))
							buf := make([]byte, 16)
							require.NoError(t, rd.ReadAt(ctx, buf, off))
							assert.Equal(t, plain[off:off+16], buf)
						}(g)
					}
					wg.Wait()
				}

				// Sequential ReadHandle reads in 4 KiB chunks.
				rh := rd.NewReadHandle(ctx)
				var seqOut bytes.Buffer
				buf := make([]byte, 4096)
				for off := int64(0); off < int64(sz); {
					n := min(int64(len(buf)), int64(sz)-off)
					require.NoError(t, rh.ReadAt(ctx, buf[:n], off))
					seqOut.Write(buf[:n])
					off += n
				}
				require.NoError(t, rh.Close())
				if sz == 0 {
					assert.Empty(t, seqOut.Bytes())
				} else {
					assert.Equal(t, plain, seqOut.Bytes())
				}
			}
		})
	}
}

func TestOpenReadableLargeEDEKAndSplitFrameIndex(t *testing.T) {
	ctx := context.Background()
	cm, root := newLocal(t)
	counter := &countingChunkManager{ChunkManager: cm}

	t.Run("edek larger than 4KiB head window", func(t *testing.T) {
		plain := bytes.Repeat([]byte("abcdef0123456789"), 8192) // 128 KiB (> 64 KiB tail window)
		largeEDEK := bytes.Repeat([]byte("K"), 5000)            // > 4 KiB head window
		raw := buildCustomPKSSTENC(t, plain, 9, 16<<10, largeEDEK, 0x5A)
		key := filepath.Join(root, "large_edek.sst")
		require.NoError(t, cm.Write(ctx, key, raw))

		store := New(counter, WithCipher(&passthroughCipher{mask: 0x5A}), WithScope(pkindex.CipherScope{EzID: 9, CollectionID: 1}))
		rd, err := store.OpenReadable(ctx, key, int64(len(plain)))
		require.NoError(t, err)
		defer rd.Close()

		got := make([]byte, len(plain))
		require.NoError(t, rd.ReadAt(ctx, got, 0))
		assert.Equal(t, plain, got)
	})

	t.Run("frame index larger than 64KiB tail window", func(t *testing.T) {
		// 9,000 frames at 4 KiB chunk size -> FrameIndex is 72,000 B (> 64 KiB tail window),
		// exercising the follow-up ReadAt + tail stitch path cleanly in memory.
		const chunkSize = 4 << 10
		const numFrames = 9000
		plain := make([]byte, numFrames*chunkSize)
		for i := 0; i < numFrames; i++ {
			binary.BigEndian.PutUint64(plain[i*chunkSize:], uint64(i))
		}
		raw := buildCustomPKSSTENC(t, plain, 11, chunkSize, []byte("short-edek"), 0x3C)
		key := filepath.Join(root, "split_index.sst")
		require.NoError(t, cm.Write(ctx, key, raw))

		store := New(counter, WithCipher(&passthroughCipher{mask: 0x3C}), WithScope(pkindex.CipherScope{EzID: 11, CollectionID: 2}))
		rd, err := store.OpenReadable(ctx, key, int64(len(plain)))
		require.NoError(t, err)
		defer rd.Close()

		// Spot-check first, middle, and last frames.
		for _, frameIdx := range []int{0, 4500, numFrames - 1} {
			buf := make([]byte, 8)
			require.NoError(t, rd.ReadAt(ctx, buf, int64(frameIdx)*chunkSize))
			assert.Equal(t, uint64(frameIdx), binary.BigEndian.Uint64(buf))
		}
	})
}

func TestOpenReadableSequentialReadAheadWithPebbleSST(t *testing.T) {
	ctx := context.Background()
	const numKeys = 30000 // produces > 100 4 KiB Pebble data blocks (~600 KiB SST)

	dir := t.TempDir()
	w, err := sst.NewWriter(dir, sst.ID(100), sst.WithAnchorCollector(sst.AnchorConfig{Enabled: true}))
	require.NoError(t, err)
	for i := 0; i < numKeys; i++ {
		require.NoError(t, w.Add(
			codec.EncodeInt64PK(int64(i)),
			codec.EncodePKEntry(codec.PKEntry{PartitionID: int64(i % 7)}),
		))
	}
	info, err := w.Close()
	require.NoError(t, err)
	localPath := filepath.Join(dir, sst.FileName(info.ID))
	require.Greater(t, info.Size, int64(200<<10), "fixture should span many 4 KiB data blocks")

	for _, encrypted := range []bool{false, true} {
		name := "plaintext"
		if encrypted {
			name = "encrypted"
		}
		t.Run(name, func(t *testing.T) {
			localCM, root := newLocal(t)
			counter := &countingChunkManager{ChunkManager: localCM}
			var store *Store
			if encrypted {
				store = New(counter, WithCipher(newTestAESGCMCipher(t)), WithScope(pkindex.CipherScope{EzID: 55, CollectionID: 99}))
			} else {
				store = New(counter)
			}
			key := filepath.Join(root, "sst", "100.sst")
			require.NoError(t, store.UploadFile(ctx, key, localPath))

			// Reset counters before OpenReadable + full SST scan.
			counter.readAtCalls.Store(0)
			counter.sizeCalls.Store(0)

			rd, err := store.OpenReadable(ctx, key, info.Size)
			require.NoError(t, err)
			reader, err := sst.OpenReaderFromReadable(key, rd, nil, sst.ExpectSize(info.Size))
			require.NoError(t, err)
			defer reader.Close()

			// Anchors should be readable from UserProperties.
			pts, err := sst.DecodeAnchors(reader.UserProperties()[sst.AnchorPropertyKey])
			require.NoError(t, err)
			require.NotEmpty(t, pts)

			readAtAfterOpen := counter.readAtCalls.Load()

			// Full sequential scan over all entries.
			var seen int
			err = reader.Iter(func(k, v []byte) error {
				pk, err := codec.DecodeInt64PK(k)
				if err != nil {
					return err
				}
				if pk != int64(seen) {
					return errors.Newf("expected pk %d got %d", seen, pk)
				}
				entry, err := codec.DecodePKEntry(v)
				if err != nil {
					return err
				}
				if entry.PartitionID != int64(seen%7) {
					return errors.Newf("expected partition %d got %d", seen%7, entry.PartitionID)
				}
				seen++
				return nil
			})
			require.NoError(t, err)
			assert.Equal(t, numKeys, seen)

			// 4 MiB read-ahead must amortize 100+ 4 KiB data blocks into <= 2 ReadAt calls during scan.
			scanReadAts := counter.readAtCalls.Load() - readAtAfterOpen
			assert.LessOrEqual(t, scanReadAts, int64(2),
				"4 MiB sequential read-ahead should amortize block reads (got %d ReadAt calls during scan)", scanReadAts)
		})
	}
}

func TestOpenReadableFaultInjection(t *testing.T) {
	ctx := context.Background()

	// Build a valid plaintext and encrypted SST fixture once (> 64 KiB so data
	// blocks live outside the open tail window and trigger ReadAt on scan).
	dir := t.TempDir()
	w, err := sst.NewWriter(dir, sst.ID(1))
	require.NoError(t, err)
	for i := 0; i < 20000; i++ {
		require.NoError(t, w.Add(codec.EncodeInt64PK(int64(i)), codec.EncodePKEntry(codec.PKEntry{PartitionID: 1})))
	}
	info, err := w.Close()
	require.NoError(t, err)
	require.Greater(t, info.Size, openTailWindowBytes, "fixture must exceed 64 KiB tail window")
	sstPath := filepath.Join(dir, sst.FileName(info.ID))
	sstBytes, err := os.ReadFile(sstPath)
	require.NoError(t, err)

	t.Run("S3 503 during ReadAt yields ErrUnavailable and survives MarkPebbleErr", func(t *testing.T) {
		cm, root := newLocal(t)
		key := filepath.Join(root, "503.sst")
		require.NoError(t, cm.Write(ctx, key, sstBytes))

		failAfterOpen := atomic.Bool{}
		faultCM := &countingChunkManager{
			ChunkManager: cm,
			readAtFn: func(ctx context.Context, k string, off, length int64) ([]byte, error) {
				if failAfterOpen.Load() {
					return nil, minio.ErrorResponse{StatusCode: http.StatusServiceUnavailable, Code: "SlowDown", Message: "reduce request rate"}
				}
				return cm.ReadAt(ctx, k, off, length)
			},
		}
		store := New(faultCM)
		rd, err := store.OpenReadable(ctx, key, info.Size)
		require.NoError(t, err)
		reader, err := sst.OpenReaderFromReadable(key, rd, nil, sst.ExpectSize(info.Size))
		require.NoError(t, err)
		defer reader.Close()

		// Inject 503 on data block read (outside the 64 KiB tail window).
		failAfterOpen.Store(true)
		err = reader.Iter(func(k, v []byte) error { return nil })
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrUnavailable), "expected ErrUnavailable, got %v", err)
		assert.False(t, errors.Is(err, pkindex.ErrIO), "ErrUnavailable must NOT be downgraded to ErrIO by MarkPebbleErr, got %v", err)
		assert.False(t, errors.Is(err, pkindex.ErrCorrupted), "got %v", err)
	})

	t.Run("S3 503 during Size yields ErrUnavailable", func(t *testing.T) {
		cm, root := newLocal(t)
		faultCM := &countingChunkManager{
			ChunkManager: cm,
			sizeErr: func(string) error {
				return minio.ErrorResponse{StatusCode: http.StatusServiceUnavailable, Code: "ServiceUnavailable"}
			},
		}
		_, err := New(faultCM).OpenReadable(ctx, filepath.Join(root, "k"), -1)
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrUnavailable), "got %v", err)
		assert.False(t, errors.Is(err, pkindex.ErrCorrupted))
	})

	t.Run("short ReadAt with nil error yields ErrCorrupted", func(t *testing.T) {
		cm, root := newLocal(t)
		key := filepath.Join(root, "short.sst")
		require.NoError(t, cm.Write(ctx, key, sstBytes))

		faultCM := &countingChunkManager{ChunkManager: cm, shortRead: true}
		_, err := New(faultCM).OpenReadable(ctx, key, info.Size)
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted), "short ReadAt must be ErrCorrupted, got %v", err)
		assert.False(t, errors.Is(err, pkindex.ErrUnavailable))
	})

	t.Run("genuine io.EOF from ReadAt yields ErrCorrupted", func(t *testing.T) {
		cm, root := newLocal(t)
		key := filepath.Join(root, "eof.sst")
		require.NoError(t, cm.Write(ctx, key, sstBytes))

		faultCM := &countingChunkManager{
			ChunkManager: cm,
			readAtFn: func(context.Context, string, int64, int64) ([]byte, error) {
				return nil, merr.WrapErrIoFailed(key, io.EOF)
			},
		}
		_, err := New(faultCM).OpenReadable(ctx, key, info.Size)
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted), "got %v", err)
	})

	t.Run("missing object yields ErrCorrupted", func(t *testing.T) {
		cm, root := newLocal(t)
		_, err := New(cm).OpenReadable(ctx, filepath.Join(root, "missing.sst"), -1)
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted), "got %v", err)
	})

	t.Run("downgrade guard rejects PKSSTENC on plaintext scope", func(t *testing.T) {
		cm, root := newLocal(t)
		key := filepath.Join(root, "enc.sst")
		encStore := New(cm, WithCipher(newTestAESGCMCipher(t)), WithScope(pkindex.CipherScope{EzID: 7, CollectionID: 1}))
		require.NoError(t, encStore.UploadFile(ctx, key, sstPath))

		_, err := New(cm).OpenReadable(ctx, key, -1)
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted), "got %v", err)
	})

	t.Run("wrong expectedPlainSize yields ErrCorrupted", func(t *testing.T) {
		cm, root := newLocal(t)
		key := filepath.Join(root, "sz.sst")
		encStore := New(cm, WithCipher(newTestAESGCMCipher(t)), WithScope(pkindex.CipherScope{EzID: 7, CollectionID: 1}))
		require.NoError(t, encStore.UploadFile(ctx, key, sstPath))

		_, err := encStore.OpenReadable(ctx, key, info.Size+1)
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted), "got %v", err)
	})

	t.Run("negative EzID yields ErrCorrupted", func(t *testing.T) {
		cm, root := newLocal(t)
		_, err := New(cm, WithScope(pkindex.CipherScope{EzID: -1})).OpenReadable(ctx, filepath.Join(root, "k"), -1)
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted), "got %v", err)
	})

	t.Run("nil cipher and KMS GetDecryptor failure yield ErrUnavailable", func(t *testing.T) {
		cm, root := newLocal(t)
		key := filepath.Join(root, "kms.sst")
		encStore := New(cm, WithCipher(newTestAESGCMCipher(t)), WithScope(pkindex.CipherScope{EzID: 7, CollectionID: 1}))
		require.NoError(t, encStore.UploadFile(ctx, key, sstPath))

		// Nil cipher
		_, err := New(cm, WithScope(pkindex.CipherScope{EzID: 7, CollectionID: 1})).OpenReadable(ctx, key, info.Size)
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrUnavailable), "got %v", err)

		// KMS throttle / error
		kmsErrStore := New(cm, WithCipher(&passthroughCipher{getDecryptorErr: errors.New("kms throttled")}), WithScope(pkindex.CipherScope{EzID: 7, CollectionID: 1}))
		_, err = kmsErrStore.OpenReadable(ctx, key, info.Size)
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrUnavailable), "got %v", err)

		// Nil decryptor
		nilDecStore := New(cm, WithCipher(&passthroughCipher{returnNilDec: true}), WithScope(pkindex.CipherScope{EzID: 7, CollectionID: 1}))
		_, err = nilDecStore.OpenReadable(ctx, key, info.Size)
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrUnavailable), "got %v", err)
	})

	t.Run("flipped IndexCRC32C yields ErrCorrupted", func(t *testing.T) {
		cm, root := newLocal(t)
		key := filepath.Join(root, "badcrc.sst")
		cipher := newTestAESGCMCipher(t)
		encStore := New(cm, WithCipher(cipher), WithScope(pkindex.CipherScope{EzID: 7, CollectionID: 1}))
		require.NoError(t, encStore.UploadFile(ctx, key, sstPath))

		raw, err := cm.Read(ctx, key)
		require.NoError(t, err)
		// Flip IndexCRC32C byte (bytes [len-12 : len-8]).
		raw[len(raw)-10] ^= 0xff
		require.NoError(t, cm.Write(ctx, key, raw))

		_, err = encStore.OpenReadable(ctx, key, info.Size)
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted), "got %v", err)
	})

	t.Run("tampered ciphertext frame yields ErrCorrupted on ReadAt", func(t *testing.T) {
		cm, root := newLocal(t)
		key := filepath.Join(root, "tampered.sst")
		cipher := newTestAESGCMCipher(t)
		encStore := New(cm, WithCipher(cipher), WithScope(pkindex.CipherScope{EzID: 7, CollectionID: 1}))
		require.NoError(t, encStore.UploadFile(ctx, key, sstPath))

		raw, err := cm.Read(ctx, key)
		require.NoError(t, err)
		// Flip a byte inside frame 0 ciphertext (past 34B fixed header + EDEK + 4B cipherLen).
		edekLen := binary.BigEndian.Uint16(raw[32:34])
		raw[pkindex.SSTEnvelopeFixedHeaderSize+int(edekLen)+10] ^= 0xff
		require.NoError(t, cm.Write(ctx, key, raw))

		rd, err := encStore.OpenReadable(ctx, key, info.Size)
		require.NoError(t, err)
		defer rd.Close()

		buf := make([]byte, 32)
		err = rd.ReadAt(ctx, buf, 0)
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted), "got %v", err)
	})

	t.Run("fabricated huge FrameCount anti-OOM guard yields ErrCorrupted", func(t *testing.T) {
		cm, root := newLocal(t)
		key := filepath.Join(root, "oom.sst")
		// Craft an object whose Header declares 100 TiB plainSize (FrameCount > MaxSSTFrameIndexBytes/8)
		// and whose SeekFooter matches that fabricated FrameCount, while actual objSize is tiny.
		var raw bytes.Buffer
		var fixed [pkindex.SSTEnvelopeFixedHeaderSize]byte
		copy(fixed[0:8], pkindex.SSTEnvelopeMagic)
		binary.BigEndian.PutUint16(fixed[8:10], pkindex.SSTEnvelopeVersion)
		binary.BigEndian.PutUint16(fixed[10:12], 0)
		binary.BigEndian.PutUint64(fixed[12:20], 7)
		const fabricatedPlainSize = int64(10_000_000) * pkindex.SSTEnvelopeChunkSize // 10M frames > 8,388,608 cap
		binary.BigEndian.PutUint64(fixed[20:28], uint64(fabricatedPlainSize))
		binary.BigEndian.PutUint32(fixed[28:32], uint32(pkindex.SSTEnvelopeChunkSize))
		binary.BigEndian.PutUint16(fixed[32:34], 4)
		raw.Write(fixed[:])
		raw.Write([]byte("edek"))
		var footer [pkindex.SSTEnvelopeSeekFooterSize]byte
		binary.BigEndian.PutUint64(footer[0:8], 38)
		binary.BigEndian.PutUint32(footer[8:12], 10_000_000)
		binary.BigEndian.PutUint16(footer[12:14], pkindex.SSTEnvelopeFooterVersion)
		binary.BigEndian.PutUint16(footer[14:16], 0)
		copy(footer[20:28], pkindex.SSTEnvelopeFooterMagic)
		raw.Write(footer[:])
		require.NoError(t, cm.Write(ctx, key, raw.Bytes()))

		store := New(cm, WithCipher(&passthroughCipher{mask: 0x11}), WithScope(pkindex.CipherScope{EzID: 7, CollectionID: 1}))
		_, err := store.OpenReadable(ctx, key, -1)
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted), "got %v", err)
	})

	t.Run("decrypted chunk wrong length yields ErrCorrupted", func(t *testing.T) {
		cm, root := newLocal(t)
		key := filepath.Join(root, "badplainlen.sst")
		plain := bytes.Repeat([]byte("A"), 2048)
		raw := buildCustomPKSSTENC(t, plain, 7, 4096, []byte("edek"), 0x22)
		require.NoError(t, cm.Write(ctx, key, raw))

		store := New(cm, WithCipher(&passthroughCipher{mask: 0x22, wrongPlainLen: true}), WithScope(pkindex.CipherScope{EzID: 7, CollectionID: 1}))
		rd, err := store.OpenReadable(ctx, key, int64(len(plain)))
		require.NoError(t, err)
		defer rd.Close()

		buf := make([]byte, 16)
		err = rd.ReadAt(ctx, buf, 0)
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted), "got %v", err)
	})

	t.Run("closed Readable and ReadHandle fail with ErrUnavailable", func(t *testing.T) {
		cm, root := newLocal(t)
		key := filepath.Join(root, "closed.sst")
		require.NoError(t, cm.Write(ctx, key, sstBytes))

		rd, err := New(cm).OpenReadable(ctx, key, info.Size)
		require.NoError(t, err)
		rh := rd.NewReadHandle(ctx)
		require.NoError(t, rh.Close())
		err = rh.ReadAt(ctx, make([]byte, 8), 0)
		assert.True(t, errors.Is(err, pkindex.ErrUnavailable), "got %v", err)

		require.NoError(t, rd.Close())
		err = rd.ReadAt(ctx, make([]byte, 8), 0)
		assert.True(t, errors.Is(err, pkindex.ErrUnavailable), "got %v", err)
	})
}

func newTestAESGCMCipher(t *testing.T) pkindex.Cipher {
	t.Helper()
	return &testAESGCMCipher{}
}
