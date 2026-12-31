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
	"github.com/cockroachdb/pebble/sstable"
	"google.golang.org/protobuf/proto"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ManifestService is the part of the manifest service client that the
// streaming node uses. The client of internal/datacoord/pkindex/client
// implements it. Its methods return merr errors, and a context cancel or
// deadline error unchanged.
type ManifestService interface {
	CommitFlush(ctx context.Context, req *pkindexpb.CommitFlushRequest) (*pkindexpb.Manifest, error)
	GetRecoveryManifests(ctx context.Context, req *pkindexpb.GetRecoveryManifestsRequest) ([]*pkindexpb.ManifestPointerEntry, error)
}

// ObjectReader reads a whole object from object storage. A missing object
// returns an error marked pkroot.ErrCorrupted, any other failure one marked
// pkroot.ErrUnavailable. internal/pkindex/objstore.Store implements it.
type ObjectReader interface {
	ReadObject(ctx context.Context, key string) ([]byte, error)
}

// manifestServiceCommitter is the Committer over the manifest service: it
// translates the index types to the manifest proto and the merr codes of the
// service to the sentinels of the Committer contract.
type manifestServiceCommitter struct {
	svc    ManifestService
	reader ObjectReader
}

var _ Committer = (*manifestServiceCommitter)(nil)

// NewManifestServiceCommitter returns the Committer over svc, which reads
// manifest bodies with reader. It panics when either is nil: a Manager
// without a working Committer must not start (see NewManager).
func NewManifestServiceCommitter(svc ManifestService, reader ObjectReader) Committer {
	if svc == nil {
		panic("the primary key index manifest committer needs a manifest service")
	}
	if reader == nil {
		panic("the primary key index manifest committer needs an object reader")
	}
	return &manifestServiceCommitter{svc: svc, reader: reader}
}

// CommitFlush implements Committer.
func (c *manifestServiceCommitter) CommitFlush(ctx context.Context, args FlushArgs) (ManifestView, error) {
	req := &pkindexpb.CommitFlushRequest{
		CollectionId:         args.CollectionID,
		IndexId:              args.IndexID,
		Vchannel:             args.VChannel,
		PchannelTerm:         args.PChannelTerm,
		AddSsts:              sstRefsOf(args.AddSSTs),
		CheckpointTimeTick:   args.CheckpointTimeTick,
		ResetTimeTick:        args.ResetTimeTick,
		AddDroppedPartitions: droppedPartitionsProtoOf(args.AddDroppedPartitions),
	}
	m, err := c.svc.CommitFlush(ctx, req)
	if err != nil {
		return ManifestView{}, fromServiceErr(err)
	}
	if m == nil {
		// A retry gets the same answer: the service broke its contract.
		return ManifestView{}, errors.Wrapf(ErrRejected, "vchannel %s: the commit returned no manifest", args.VChannel)
	}
	return viewOf(m), nil
}

// GetRecoveryManifests implements ManifestReader.
func (c *manifestServiceCommitter) GetRecoveryManifests(ctx context.Context, refs []VChannelRef) ([]RecoveryManifest, error) {
	return c.getManifests(ctx, refs, false)
}

// GetCachedManifests implements ManifestReader.
func (c *manifestServiceCommitter) GetCachedManifests(ctx context.Context, refs []VChannelRef) ([]RecoveryManifest, error) {
	return c.getManifests(ctx, refs, true)
}

func (c *manifestServiceCommitter) getManifests(ctx context.Context, refs []VChannelRef, allowCache bool) ([]RecoveryManifest, error) {
	targets := make([]*pkindexpb.ManifestTarget, len(refs))
	for i, ref := range refs {
		targets[i] = &pkindexpb.ManifestTarget{
			CollectionId: ref.CollectionID,
			IndexId:      ref.IndexID,
			Vchannel:     ref.VChannel,
		}
	}
	entries, err := c.svc.GetRecoveryManifests(ctx, &pkindexpb.GetRecoveryManifestsRequest{
		Targets:    targets,
		AllowCache: allowCache,
	})
	if err != nil {
		return nil, fromServiceErr(err)
	}
	if len(entries) != len(refs) {
		return nil, errors.Wrapf(ErrRejected, "the manifest service returned %d entries for %d refs", len(entries), len(refs))
	}
	out := make([]RecoveryManifest, len(entries))
	for i, e := range entries {
		if err := merr.Error(e.GetStatus()); err != nil {
			out[i].Err = fromServiceErr(err)
			continue
		}
		if !e.GetFound() {
			continue
		}
		p := e.GetPointer()
		if p.GetVersion() <= 0 || p.GetBodyKey() == "" {
			out[i].Err = errors.Wrapf(ErrRejected, "vchannel %s: a found manifest with version %d and body key %q",
				refs[i].VChannel, p.GetVersion(), p.GetBodyKey())
			continue
		}
		out[i] = RecoveryManifest{Found: true, Version: p.GetVersion(), BodyKey: p.GetBodyKey()}
	}
	return out, nil
}

// ReadManifest implements ManifestReader.
func (c *manifestServiceCommitter) ReadManifest(ctx context.Context, bodyKey string) (ManifestView, error) {
	body, err := c.reader.ReadObject(ctx, bodyKey)
	if err != nil {
		return ManifestView{}, errors.Wrapf(err, "read manifest body %s", bodyKey)
	}
	var m pkindexpb.Manifest
	if err := proto.Unmarshal(body, &m); err != nil {
		return ManifestView{}, errors.Mark(errors.Wrapf(err, "decode manifest body %s", bodyKey), pkroot.ErrCorrupted)
	}
	return viewOf(&m), nil
}

// fromServiceErr translates an error of the manifest service into the errors
// of the Committer contract. A fenced term becomes ErrFenced, a reclaimed SST
// ID becomes ErrSSTReclaimed (non-fatal, triggers SST ID reallocation), and
// any other non-retryable merr code becomes ErrRejected. Retryable merr codes,
// context cancel/deadline, and other errors stay retryable.
func fromServiceErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, merr.ErrChannelNotAvailable):
		return errors.Mark(err, ErrFenced)
	case errors.Is(err, merr.ErrChannelPKIndexSSTReclaimed):
		return errors.Mark(err, ErrSSTReclaimed)
	case merr.IsCanceledOrTimeout(err):
		return err
	case merr.IsMilvusError(err) && !merr.IsRetryableErr(err):
		return errors.Mark(err, ErrRejected)
	default:
		return err
	}
}

// viewOf converts a manifest to ManifestView, keeping table order newest first.
func viewOf(m *pkindexpb.Manifest) ManifestView {
	ssts := make([]sst.Info, len(m.GetSsts()))
	for i, ref := range m.GetSsts() {
		ssts[i] = sst.Info{
			ID:          sst.ID(ref.GetId()),
			MinKey:      ref.GetMinKey(),
			MaxKey:      ref.GetMaxKey(),
			NumEntries:  ref.GetNumEntries(),
			Size:        ref.GetSize(),
			TableFormat: sstable.TableFormat(ref.GetTableFormat()),
		}
	}
	var dropped []DroppedPartition
	if dps := m.GetDroppedPartitions(); len(dps) > 0 {
		dropped = make([]DroppedPartition, len(dps))
		for i, dp := range dps {
			dropped[i] = DroppedPartition{
				PartitionID:  dp.GetPartitionId(),
				DropTimeTick: dp.GetDropTimeTick(),
			}
		}
	}
	return ManifestView{
		Version:            m.GetVersion(),
		SSTBasePath:        m.GetSstBasePath(),
		CheckpointTimeTick: m.GetCheckpointTimeTick(),
		CodecVersion:       m.GetCodecVersion(),
		SSTs:               ssts,
		DroppedPartitions:  dropped,
	}
}

func droppedPartitionsProtoOf(dps []DroppedPartition) []*pkindexpb.DroppedPartition {
	if len(dps) == 0 {
		return nil
	}
	out := make([]*pkindexpb.DroppedPartition, len(dps))
	for i, dp := range dps {
		out[i] = &pkindexpb.DroppedPartition{
			PartitionId:  dp.PartitionID,
			DropTimeTick: dp.DropTimeTick,
		}
	}
	return out
}

// sstRefsOf converts the SSTs of a flush to the proto, preserving order.
func sstRefsOf(ssts []sst.Info) []*pkindexpb.SSTRef {
	refs := make([]*pkindexpb.SSTRef, len(ssts))
	for i, t := range ssts {
		refs[i] = &pkindexpb.SSTRef{
			Id:          int64(t.ID),
			TableFormat: uint32(t.TableFormat),
			Size:        t.Size,
			MinKey:      t.MinKey,
			MaxKey:      t.MaxKey,
			NumEntries:  t.NumEntries,
		}
	}
	return refs
}
