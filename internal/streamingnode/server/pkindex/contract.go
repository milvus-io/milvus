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
	"context"

	"github.com/cockroachdb/errors"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
)

// The errors of a Committer that a retry cannot fix. Every other error of a
// Committer is retryable.
var (
	// ErrFenced reports that the pchannel is assigned to a higher term. The
	// WAL instance of the old term must stop.
	ErrFenced = errors.New("primary key index manifest is fenced by a newer term")
	// ErrRejected reports that the manifest service rejected the request
	// for good: a bug of the caller, an invalid request, or a corrupted
	// stored manifest. The same request fails the same way again.
	ErrRejected = errors.New("primary key index manifest rejected the request")
	// ErrSSTReclaimed reports that the flush did not take effect because it
	// adds a table whose ID is not above the reclaimed SST ID of the
	// manifest: garbage collection may have deleted that table. The same
	// request fails again; a retry must send the tables under new IDs. It is
	// not fatal.
	ErrSSTReclaimed = errors.New("primary key index manifest may have reclaimed a table of the flush")
)

// IsFatal reports whether err ends the WAL instance: the term is fenced by a
// newer owner, the manifest service rejected a request that a retry cannot
// fix, or stored data is corrupted.
func IsFatal(err error) bool {
	return errors.Is(err, ErrFenced) || errors.Is(err, ErrRejected) || errors.Is(err, pkroot.ErrCorrupted)
}

// DroppedPartition records a DropPartition message observed by a vchannel's
// primary key index at DropTimeTick.
type DroppedPartition struct {
	PartitionID  int64
	DropTimeTick uint64
}

// ManifestView is the part of a vchannel manifest that the handover uses.
type ManifestView struct {
	// Version goes up by one with each change of the manifest. The first
	// flush of a vchannel creates the manifest at version 1.
	Version int64
	// SSTBasePath is the object key prefix of the SSTs. See pkindex.SSTKey.
	SSTBasePath string
	// CheckpointTimeTick is the time tick that the SSTs cover.
	CheckpointTimeTick uint64
	// CodecVersion is the key/value encoding format version of the SSTs
	// (Manifest.codec_version). 0 means unspecified/legacy (treated as v1);
	// newly created and flushed manifests record codec.CurrentVersion (1).
	CodecVersion uint32
	// SSTs is the complete committed SST set.
	SSTs []sst.Info
	// DroppedPartitions lists active DropPartition markers in this manifest.
	DroppedPartitions []DroppedPartition
}

// FlushArgs adds SSTs to the manifest of a vchannel and moves its checkpoint
// to CheckpointTimeTick. The first flush of a vchannel creates its manifest.
type FlushArgs struct {
	CollectionID       int64
	IndexID            int64
	VChannel           string
	PChannelTerm       int64
	AddSSTs            []sst.Info
	CheckpointTimeTick uint64
	// ResetTimeTick, when non-zero, is the time tick of the latest truncate
	// reset covered by this flush: the manifest replaces its previous table
	// set with AddSSTs (which may be empty).
	ResetTimeTick uint64
	// AddDroppedPartitions records DropPartition markers observed at
	// drop_time_tick <= CheckpointTimeTick.
	AddDroppedPartitions []DroppedPartition
}

// MaxRecoveryManifests is the largest number of refs in one
// GetRecoveryManifests call.
const MaxRecoveryManifests = 1000

// VChannelRef names an indexed vchannel for GetRecoveryManifests.
type VChannelRef struct {
	CollectionID int64
	IndexID      int64
	VChannel     string
}

// RecoveryManifest is one item of a GetRecoveryManifests answer.
type RecoveryManifest struct {
	Found   bool
	Version int64
	// BodyKey is the object key of the manifest body at Version, empty when
	// Found is false.
	BodyKey string
	// Err is the per-vchannel error, nil when the lookup of this item succeeded.
	Err error
}

// ManifestReader reads the manifest pointers and bodies of a pchannel at the
// WAL open. A lookup carries no term and is not fenced: the manifest service
// fences a flush through the pchannel meta of the streaming coordinator.
type ManifestReader interface {
	// GetRecoveryManifests returns the manifest pointer of every vchannel in
	// refs, in the same order as refs, reading strongly from the meta store.
	// An item that fails has its own Err. The caller sends at most
	// MaxRecoveryManifests refs in one call.
	GetRecoveryManifests(ctx context.Context, refs []VChannelRef) ([]RecoveryManifest, error)
	// GetCachedManifests returns the manifest pointer of every vchannel in
	// refs, allowing the coordinator to serve from its in-memory pointer cache.
	// Periodic manifest refresh uses it to avoid steady-state etcd read load.
	// The caller sends at most MaxRecoveryManifests refs in one call.
	GetCachedManifests(ctx context.Context, refs []VChannelRef) ([]RecoveryManifest, error)
	// ReadManifest reads the manifest body at bodyKey, the BodyKey of a
	// RecoveryManifest. A body that does not exist or does not decode returns
	// an error marked pkroot.ErrCorrupted.
	ReadManifest(ctx context.Context, bodyKey string) (ManifestView, error)
}

// Committer talks to the manifest service for the primary key indexes of a
// node: it reads manifests at WAL open and commits flushes.
//
// CommitFlush returns an error that matches ErrFenced when the pchannel is
// assigned to a higher term, ErrSSTReclaimed when the tables need new IDs, and
// ErrRejected when a retry cannot fix the error.
type Committer interface {
	ManifestReader
	// CommitFlush applies a flush and returns the complete manifest after
	// it. A retry with the same arguments after a lost response returns the
	// manifest that the first call committed.
	CommitFlush(ctx context.Context, args FlushArgs) (ManifestView, error)
}
