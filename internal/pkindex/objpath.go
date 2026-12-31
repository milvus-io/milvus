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
	"fmt"
	"path"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/common"
)

// The functions below build and parse the object keys of the primary key
// index. All keys are complete object keys under the root path of the chunk
// manager (rootPath):
//
//	<rootPath>/pk_index/<collectionID>/<indexID>/<vchannel>/
//	├── sst/                        SSTBasePath
//	│   └── <sstID>.sst             SSTKey, ParseSSTKey
//	└── manifest/                   ManifestDir
//	    └── <version>-<nonce>.pb    ManifestBodyKey, ParseManifestBodyKey
//
//	<rootPath>/pk_index/_staging/<collectionID>/<jobID>/
//	├── <vchannel>/{backfill,dedup}/    StagingSSTBasePath
//	│   └── <sstID>.sst                 SSTKey, ParseSSTKey
//	└── rowid_drop/                     StagingRowIDDropDir
//	    └── <segmentID>-<runID>.binlog  StagingRowIDDropKey
//
// For example: files/pk_index/449/101/by-dev-rootcoord-dml_0_449v0/sst/450123.sst
//
// A streaming node handover and a data node compaction write SSTs. DataCoord
// writes the manifest bodies. The DataCoord GC deletes both.

const (
	StagingSubdir       = "_staging"
	RowIDDropSubdir     = "rowid_drop"
	StagingModeBackfill = "backfill"
	StagingModeDedup    = "dedup"
)

// StagingRootDir returns <rootPath>/pk_index/_staging.
func StagingRootDir(rootPath string) string {
	return path.Join(rootPath, common.PKIndexPath, StagingSubdir)
}

// StagingJobDir returns <rootPath>/pk_index/_staging/<collectionID>/<jobID>.
// Placing collectionID before jobID lets runStagingGC check CollectionPaused(collectionID)
// directly from the key prefix.
func StagingJobDir(rootPath string, collectionID, jobID int64) string {
	return StagingRootDir(rootPath) + "/" + strconv.FormatInt(collectionID, 10) + "/" + strconv.FormatInt(jobID, 10)
}

// StagingSSTBasePath returns <rootPath>/pk_index/_staging/<collectionID>/<jobID>/<vchannel>/<modeDir>.
// Used as SSTBasePath so Coarse-SSTs reuse SSTRef and SSTKey directly.
func StagingSSTBasePath(rootPath string, collectionID, jobID int64, vchannel, modeDir string) string {
	return path.Join(StagingJobDir(rootPath, collectionID, jobID), vchannel, modeDir)
}

// StagingRowIDDropDir returns <rootPath>/pk_index/_staging/<collectionID>/<jobID>/rowid_drop.
func StagingRowIDDropDir(rootPath string, collectionID, jobID int64) string {
	return StagingJobDir(rootPath, collectionID, jobID) + "/" + RowIDDropSubdir
}

// StagingRowIDDropKey returns <rootPath>/pk_index/_staging/<collectionID>/<jobID>/rowid_drop/<segmentID>-<runID>.binlog.
func StagingRowIDDropKey(rootPath string, collectionID, jobID, segmentID, runID int64) string {
	return fmt.Sprintf("%s/%d-%d.binlog", StagingRowIDDropDir(rootPath, collectionID, jobID), segmentID, runID)
}

// ParseStagingObject extracts (collectionID, jobID) from any object key under
// <rootPath>/pk_index/_staging/<collectionID>/<jobID>/... (compatible with both
// remote bucket-relative keys and local absolute paths).
func ParseStagingObject(rootPath, key string) (collectionID, jobID int64, ok bool) {
	prefix := StagingRootDir(rootPath) + "/"
	rest, ok := strings.CutPrefix(key, prefix)
	if !ok {
		return 0, 0, false
	}
	parts := strings.SplitN(rest, "/", 3)
	if len(parts) < 3 || parts[2] == "" {
		return 0, 0, false
	}
	collectionID, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || collectionID <= 0 || strconv.FormatInt(collectionID, 10) != parts[0] {
		return 0, 0, false
	}
	jobID, err = strconv.ParseInt(parts[1], 10, 64)
	if err != nil || jobID <= 0 || strconv.FormatInt(jobID, 10) != parts[1] {
		return 0, 0, false
	}
	return collectionID, jobID, true
}

// CollectionDir returns the complete object key prefix of all objects of a collection.
func CollectionDir(rootPath string, collectionID int64) string {
	return path.Join(rootPath, common.PKIndexPath, strconv.FormatInt(collectionID, 10))
}

// IndexDir returns the complete object key prefix of all objects of indexID of
// collectionID.
func IndexDir(rootPath string, collectionID, indexID int64) string {
	return CollectionDir(rootPath, collectionID) + "/" + strconv.FormatInt(indexID, 10)
}

// ParseIndexDir returns the collection ID and the index ID of an index
// directory key under rootPath, with or without the trailing "/".
func ParseIndexDir(rootPath, dir string) (collectionID, indexID int64, ok bool) {
	prefix := path.Join(rootPath, common.PKIndexPath) + "/"
	rest, ok := strings.CutPrefix(strings.TrimSuffix(dir, "/"), prefix)
	if !ok {
		return 0, 0, false
	}
	collStr, idxStr, ok := strings.Cut(rest, "/")
	if !ok || strings.Contains(idxStr, "/") {
		return 0, 0, false
	}
	collectionID, err := strconv.ParseInt(collStr, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	indexID, err = strconv.ParseInt(idxStr, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return collectionID, indexID, true
}

// vchannelDir returns the complete object key prefix of all objects of one
// primary key index on a vchannel.
func vchannelDir(rootPath string, collectionID, indexID int64, vchannel string) string {
	return path.Join(IndexDir(rootPath, collectionID, indexID), vchannel)
}

// SSTBasePath returns the complete object key prefix of the SSTs of one primary
// key index on a vchannel.
func SSTBasePath(rootPath string, collectionID, indexID int64, vchannel string) string {
	return vchannelDir(rootPath, collectionID, indexID, vchannel) + "/sst"
}

// SSTKey returns the object key of an SST from the SST base path of a manifest.
func SSTKey(basePath string, id int64) string {
	return basePath + "/" + strconv.FormatInt(id, 10) + ".sst"
}

// ParseSSTKey returns the SST ID of an object key directly under basePath.
func ParseSSTKey(basePath, key string) (int64, bool) {
	name, ok := strings.CutPrefix(key, basePath+"/")
	if !ok || strings.Contains(name, "/") {
		return 0, false
	}
	idStr, ok := strings.CutSuffix(name, ".sst")
	if !ok {
		return 0, false
	}
	id, err := strconv.ParseInt(idStr, 10, 64)
	return id, err == nil
}

// ManifestDir returns the complete object key prefix of the manifest bodies of
// one primary key index on a vchannel.
func ManifestDir(rootPath string, collectionID, indexID int64, vchannel string) string {
	return vchannelDir(rootPath, collectionID, indexID, vchannel) + "/manifest"
}

// ManifestBodyKey returns the object key of one manifest body under dir. The
// nonce makes each body key unique.
func ManifestBodyKey(dir string, version int64, nonce string) string {
	return fmt.Sprintf("%s/%d-%s.pb", dir, version, nonce)
}

// ParseManifestBodyKey returns the version of a manifest body key directly under dir.
func ParseManifestBodyKey(dir, key string) (int64, bool) {
	name, ok := strings.CutPrefix(key, dir+"/")
	if !ok || strings.Contains(name, "/") {
		return 0, false
	}
	stem, ok := strings.CutSuffix(name, ".pb")
	if !ok {
		return 0, false
	}
	versionStr, nonce, ok := strings.Cut(stem, "-")
	if !ok || nonce == "" {
		return 0, false
	}
	v, err := strconv.ParseInt(versionStr, 10, 64)
	return v, err == nil
}
