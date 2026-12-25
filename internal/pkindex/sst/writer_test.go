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

package sst

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
)

// The ID names the file, here and in object storage, which is what lets an
// upload retry under the same ID stay idempotent.
func TestWriterNamesFileByID(t *testing.T) {
	dir := t.TempDir()
	info, path := writeFixtureID(t, dir, ID(987654321), 10)

	assert.Equal(t, ID(987654321), info.ID)
	assert.Equal(t, filepath.Join(dir, "987654321.sst"), path)
	_, err := os.Stat(path)
	require.NoError(t, err)

	// nothing else is left behind, so a crash cannot leave a short file under
	// the name the ID promises
	ents, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Len(t, ents, 1)
}

func TestEmptyWriter(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWriter(dir, fixtureID)
	require.NoError(t, err)
	info, err := w.Close()
	require.NoError(t, err)
	assert.Zero(t, info.NumEntries)
	assert.Nil(t, info.MinKey)
	assert.Nil(t, info.MaxKey)
	assert.Equal(t, fixtureID, info.ID)
}

// A key that is not above the previous one is a caller bug. The error must
// not be classified as a disk failure, or an operator looks for a bad disk
// where there is none.
func TestAddRejectsKeysOutOfOrder(t *testing.T) {
	for name, second := range map[string]int64{"duplicate": 5, "lower": 4} {
		t.Run(name, func(t *testing.T) {
			w, err := NewWriter(t.TempDir(), fixtureID)
			require.NoError(t, err)
			defer w.Abort()
			require.NoError(t, w.Add(codec.EncodeInt64PK(5), codec.EncodePKEntry(codec.PKEntry{PartitionID: 1})))

			err = w.Add(codec.EncodeInt64PK(second), codec.EncodePKEntry(codec.PKEntry{PartitionID: 1}))
			require.Error(t, err)
			assert.True(t, errors.Is(err, errKeyOrder), "got %v", err)
			assert.False(t, errors.Is(err, pkindex.ErrIO), "a caller bug must not look like a disk failure: %v", err)
			assert.False(t, errors.Is(err, pkindex.ErrCorrupted), "got %v", err)
		})
	}
}

func TestAbort(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWriter(dir, fixtureID)
	require.NoError(t, err)
	require.NoError(t, w.Add(codec.EncodeInt64PK(1), codec.EncodePKEntry(codec.PKEntry{PartitionID: 1})))
	w.Abort()

	ents, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Empty(t, ents, "abort must leave nothing behind")
}

func TestWriterEstimatedSizeTracksFileSize(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWriter(dir, 77)
	require.NoError(t, err)
	val := make([]byte, 512)
	var prev uint64
	for i := 0; i < 2000; i++ {
		for j := range val {
			val[j] = byte(i*31 + j*j)
		}
		require.NoError(t, w.Add([]byte(fmt.Sprintf("key%08d", i)), val))
		if i%500 == 499 {
			cur := w.EstimatedSize()
			require.Greater(t, cur, prev)
			prev = cur
		}
	}
	est := w.EstimatedSize()
	info, err := w.Close()
	require.NoError(t, err)
	require.Greater(t, info.Size, int64(0))
	require.InEpsilon(t, float64(info.Size), float64(est), 0.1)
}
