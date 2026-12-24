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

//go:build test
// +build test

package native

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestProjectManifestFilesLobTotalBytesAndProperties(t *testing.T) {
	files, err := projectSyntheticLobManifest([]LobFileInfo{
		{
			Path:          "lobs/101/_data/a.vortex",
			FieldID:       101,
			TotalRows:     10,
			ValidRows:     7,
			FileSizeBytes: 4096,
			TotalBytes:    131072,
			Properties:    map[string]string{"codec": "zstd", "k": "v"},
		},
		{
			Path:          "lobs/101/_data/b.vortex",
			FieldID:       101,
			TotalRows:     2,
			ValidRows:     2,
			FileSizeBytes: 1024,
			TotalBytes:    65536,
		},
		{
			Path:          "lobs/101/_data/nil_prop_arrays.vortex",
			FieldID:       101,
			TotalRows:     1,
			ValidRows:     1,
			FileSizeBytes: 512,
			TotalBytes:    1024,
		},
		{
			Path:          "lobs/101/_data/only_nil_entry.vortex",
			FieldID:       101,
			TotalRows:     1,
			ValidRows:     1,
			FileSizeBytes: 512,
			TotalBytes:    2048,
		},
	}, syntheticNativeLobOptions{
		nilPropArraysAt:    map[int]bool{2: true},
		injectNilPropEntry: map[int]bool{0: true, 3: true},
	})
	require.NoError(t, err)
	require.Equal(t, []LobFileInfo{
		{
			Path:          "lobs/101/_data/a.vortex",
			FieldID:       101,
			TotalRows:     10,
			ValidRows:     7,
			FileSizeBytes: 4096,
			TotalBytes:    131072,
			Properties:    map[string]string{"codec": "zstd", "k": "v"},
		},
		{
			Path:          "lobs/101/_data/b.vortex",
			FieldID:       101,
			TotalRows:     2,
			ValidRows:     2,
			FileSizeBytes: 1024,
			TotalBytes:    65536,
		},
		{
			Path:          "lobs/101/_data/nil_prop_arrays.vortex",
			FieldID:       101,
			TotalRows:     1,
			ValidRows:     1,
			FileSizeBytes: 512,
			TotalBytes:    1024,
		},
		{
			Path:          "lobs/101/_data/only_nil_entry.vortex",
			FieldID:       101,
			TotalRows:     1,
			ValidRows:     1,
			FileSizeBytes: 512,
			TotalBytes:    2048,
		},
	}, files.LobFiles)

	_, err = projectSyntheticLobManifest(nil, syntheticNativeLobOptions{corruptLobArray: true})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	_, err = projectSyntheticLobManifest([]LobFileInfo{{FieldID: 101}}, syntheticNativeLobOptions{nilPathAt: map[int]bool{0: true}})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestHandleResult(t *testing.T) {
	const aws = "IOError: AWS Error UNKNOWN (HTTP status 400) during PutObject operation: Unable to parse ExceptionName: "
	const upload = aws + "IncompleteBody Message: The request body terminated unexpectedly"

	require.NoError(t, handleResult(testLoonSuccess()))
	err := handleResult(testLoonResult(testLoonArrow, upload))
	require.ErrorIs(t, err, objectstorage.ErrLoonTransient)
	require.NotErrorIs(t, err, objectstorage.ErrLoonPermanent)
	require.ErrorContains(t, err, upload)
	require.ErrorIs(t, handleResult(testLoonResult(testLoonArrow, aws+"MalformedXML")), objectstorage.ErrLoonPermanent)
	require.ErrorIs(t, handleResult(testLoonResult(testLoonAccessDenied, upload)), objectstorage.ErrLoonPermanent)
	require.ErrorIs(t, handleResult(testLoonResult(testLoonNetwork, "network failure")), objectstorage.ErrLoonTransient)
}
