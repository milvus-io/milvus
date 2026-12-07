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

package datacoord

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
	"golang.org/x/exp/maps"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/kv/txn"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segmentutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type Catalog struct {
	MetaKv kv.MetaKv

	paginationSize       int
	ChunkManagerRootPath string
	metaRootpath         string
}

func NewCatalog(MetaKv kv.MetaKv, chunkManagerRootPath string, metaRootpath string) *Catalog {
	return &Catalog{
		MetaKv:               MetaKv,
		paginationSize:       paramtable.Get().MetaStoreCfg.PaginationSize.GetAsInt(),
		ChunkManagerRootPath: chunkManagerRootPath,
		metaRootpath:         metaRootpath,
	}
}

func (kc *Catalog) ListSegments(ctx context.Context, collectionID int64) ([]*datapb.SegmentInfo, error) {
	group, _ := errgroup.WithContext(ctx)
	segments := make([]*datapb.SegmentInfo, 0)
	insertLogs := make(map[typeutil.UniqueID][]*datapb.FieldBinlog, 1)
	deltaLogs := make(map[typeutil.UniqueID][]*datapb.FieldBinlog, 1)
	statsLogs := make(map[typeutil.UniqueID][]*datapb.FieldBinlog, 1)
	bm25Logs := make(map[typeutil.UniqueID][]*datapb.FieldBinlog, 1)

	executeFn := func(binlogType storage.BinlogType, result map[typeutil.UniqueID][]*datapb.FieldBinlog) {
		group.Go(func() error {
			ret, err := kc.listBinlogs(ctx, binlogType, collectionID)
			if err != nil {
				return err
			}

			maps.Copy(result, ret)
			return nil
		})
	}

	// execute list segment meta
	executeFn(storage.InsertBinlog, insertLogs)
	executeFn(storage.DeleteBinlog, deltaLogs)
	executeFn(storage.StatsBinlog, statsLogs)
	executeFn(storage.BM25Binlog, bm25Logs)
	group.Go(func() error {
		ret, err := kc.listSegments(ctx, collectionID)
		if err != nil {
			return err
		}
		segments = append(segments, ret...)
		return nil
	})

	err := group.Wait()
	if err != nil {
		return nil, err
	}

	err = kc.applyBinlogInfo(segments, insertLogs, deltaLogs, statsLogs, bm25Logs)
	if err != nil {
		return nil, err
	}
	return segments, nil
}

func (kc *Catalog) listSegments(ctx context.Context, collectionID int64) ([]*datapb.SegmentInfo, error) {
	segments := make([]*datapb.SegmentInfo, 0)

	applyFn := func(key []byte, value []byte) error {
		// due to SegmentStatslogPathPrefix has the same prefix with SegmentPrefix, so skip it.
		if strings.Contains(string(key), SegmentStatslogPathPrefix) {
			return nil
		}

		// due to StatsTaskPrefix has the same prefix with SegmentPrefix, so skip it.
		// when the WalkWithPrefix is refactored, this patch can be removed.
		if strings.Contains(string(key), StatsTaskPrefix) {
			return nil
		}

		segmentInfo := &datapb.SegmentInfo{}
		err := proto.Unmarshal(value, segmentInfo)
		if err != nil {
			return err
		}

		// Restore full paths for text index logs (compatible with old version).
		// JsonKeyStats.Files intentionally remain relative in SegmentInfo; callers
		// that need full paths should rebuild them with the segment's V2/V3 basePath.
		metautil.BuildTextLogPaths(
			kc.ChunkManagerRootPath,
			segmentInfo.GetCollectionID(),
			segmentInfo.GetPartitionID(),
			segmentInfo.GetID(),
			segmentInfo.GetTextStatsLogs(),
		)
		metautil.ExtractJSONKeyStatsRelativePaths(segmentInfo.GetJsonKeyStats())

		segments = append(segments, segmentInfo)
		return nil
	}

	err := kc.MetaKv.WalkWithPrefix(ctx, buildCollectionPrefix(collectionID), kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}

	return segments, nil
}

func (kc *Catalog) parseBinlogKey(key string) (int64, error) {
	// by-dev/meta/datacoord-meta/binlog/454086059555817418/454086059555817543/454329387504816753/1
	// ---------------------------------|collectionID      |partitionID       |segmentID         |fieldID
	keyWordGroup := strings.Split(key, "/")
	if len(keyWordGroup) < 3 {
		// A malformed key read back from the metastore during recovery is corrupt
		// stored data, not a caller's bad parameter (cf. the unmarshal sibling
		// below) — classify it as DataIntegrity.
		return 0, merr.WrapErrDataIntegrityMsg("parse binlog key failed, key:%s", key)
	}
	segmentID, err := strconv.ParseInt(keyWordGroup[len(keyWordGroup)-2], 10, 64)
	if err != nil {
		return 0, merr.WrapErrDataIntegrity(err, "parse binlog key failed, key:%s", key)
	}
	return segmentID, nil
}

func (kc *Catalog) listBinlogs(ctx context.Context, binlogType storage.BinlogType, collectionID int64) (map[typeutil.UniqueID][]*datapb.FieldBinlog, error) {
	ret := make(map[typeutil.UniqueID][]*datapb.FieldBinlog)

	var err error
	var logPathPrefix string
	switch binlogType {
	case storage.InsertBinlog:
		logPathPrefix = fmt.Sprintf("%s/%d", SegmentBinlogPathPrefix, collectionID)
	case storage.DeleteBinlog:
		logPathPrefix = fmt.Sprintf("%s/%d", SegmentDeltalogPathPrefix, collectionID)
	case storage.StatsBinlog:
		logPathPrefix = fmt.Sprintf("%s/%d", SegmentStatslogPathPrefix, collectionID)
	case storage.BM25Binlog:
		logPathPrefix = fmt.Sprintf("%s/%d", SegmentBM25logPathPrefix, collectionID)
	default:
		err = merr.WrapErrServiceInternalMsg("invalid binlog type: %d", binlogType)
	}
	if err != nil {
		return nil, err
	}

	applyFn := func(key []byte, value []byte) error {
		fieldBinlog := &datapb.FieldBinlog{}
		err := proto.Unmarshal(value, fieldBinlog)
		if err != nil {
			return merr.WrapErrDataIntegrity(err, "failed to unmarshal datapb.FieldBinlog: %d", fieldBinlog.FieldID)
		}

		segmentID, err := kc.parseBinlogKey(string(key))
		if err != nil {
			return merr.Wrapf(err, "prefix:%s", kc.metaRootpath+"/"+logPathPrefix)
		}

		// set log size to memory size if memory size is zero for old segment before v2.4.3
		for i, b := range fieldBinlog.GetBinlogs() {
			if b.GetMemorySize() == 0 {
				fieldBinlog.Binlogs[i].MemorySize = b.GetLogSize()
			}
		}

		// no need to set log path and only store log id
		ret[segmentID] = append(ret[segmentID], fieldBinlog)
		return nil
	}

	err = kc.MetaKv.WalkWithPrefix(ctx, logPathPrefix, kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return ret, nil
}

func (kc *Catalog) applyBinlogInfo(segments []*datapb.SegmentInfo, insertLogs, deltaLogs,
	statsLogs, bm25Logs map[typeutil.UniqueID][]*datapb.FieldBinlog,
) error {
	var err error
	for _, segmentInfo := range segments {
		if len(segmentInfo.Binlogs) == 0 {
			segmentInfo.Binlogs = insertLogs[segmentInfo.ID]
		}
		if err = binlog.CompressFieldBinlogs(segmentInfo.Binlogs); err != nil {
			return err
		}

		if len(segmentInfo.Deltalogs) == 0 {
			segmentInfo.Deltalogs = deltaLogs[segmentInfo.ID]
		}
		if err = binlog.CompressFieldBinlogs(segmentInfo.Deltalogs); err != nil {
			return err
		}

		if len(segmentInfo.Statslogs) == 0 {
			segmentInfo.Statslogs = statsLogs[segmentInfo.ID]
		}
		if err = binlog.CompressFieldBinlogs(segmentInfo.Statslogs); err != nil {
			return err
		}

		if len(segmentInfo.Bm25Statslogs) == 0 {
			segmentInfo.Bm25Statslogs = bm25Logs[segmentInfo.ID]
		}
		if err = binlog.CompressFieldBinlogs(segmentInfo.Bm25Statslogs); err != nil {
			return err
		}
	}
	return nil
}

func (kc *Catalog) AddSegment(ctx context.Context, segment *datapb.SegmentInfo) error {
	kvs, err := buildSegmentAndBinlogsKvs(segment)
	if err != nil {
		return err
	}
	return kc.MetaKv.MultiSave(ctx, kvs)
}

// LoadFromSegmentPath loads segment info from persistent storage by given segment path.
// # TESTING ONLY #
func (kc *Catalog) LoadFromSegmentPath(ctx context.Context, colID, partID, segID typeutil.UniqueID) (*datapb.SegmentInfo, error) {
	v, err := kc.MetaKv.Load(ctx, buildSegmentPath(colID, partID, segID))
	if err != nil {
		mlog.Error(ctx, "(testing only) failed to load segment info by segment path")
		return nil, err
	}

	segInfo := &datapb.SegmentInfo{}
	err = proto.Unmarshal([]byte(v), segInfo)
	if err != nil {
		mlog.Error(ctx, "(testing only) failed to unmarshall segment info")
		return nil, err
	}

	return segInfo, nil
}

func (kc *Catalog) AlterSegments(ctx context.Context, segments []*datapb.SegmentInfo, binlogs ...metastore.BinlogsIncrement) error {
	if len(segments) == 0 {
		return nil
	}
	kvs, removals, err := kc.buildAlterSegmentsKvs(ctx, segments, binlogs)
	if err != nil {
		return err
	}

	if err := kc.saveAlteredSegments(ctx, segments, kvs); err != nil {
		return err
	}
	// Explicit removal is required: AlterSegments persists binlogs as
	// independent per-FieldID KVs and listBinlogs rebuilds them via a prefix
	// scan on restart. An operator that structurally drops a FieldBinlog
	// from segment.Binlogs (e.g. when all ChildFields of a column group are
	// claimed by a backfill commit) must also delete the orphan KV, otherwise
	// the stripped group resurrects on the next datacoord start.
	if len(removals) > 0 {
		if err := kc.MetaKv.MultiSaveAndRemove(ctx, nil, removals); err != nil {
			return err
		}
	}
	return nil
}

// L0 completion publishes a replay prefix. On the oversized fallback, binlogs
// must precede target base/cursor records, and every target must precede input
// retirement: a retired L0 is no longer counted as a gap by other completions.
// When the bundle fits, all three stages still commit in one transaction.
func (kc *Catalog) saveAlteredSegments(ctx context.Context, segments []*datapb.SegmentInfo, kvs map[string]string) error {
	retiringL0 := false
	for _, segment := range segments {
		if isRetiringL0(segment) {
			retiringL0 = true
			break
		}
	}
	if !retiringL0 {
		return kc.SaveByBatch(ctx, kvs)
	}
	b := txn.New()
	records := make(map[string]struct{}, len(segments))
	for _, segment := range segments {
		records[buildSegmentPath(segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())] = struct{}{}
	}
	for key, value := range kvs {
		if _, record := records[key]; !record {
			b.Save(key, value)
		}
	}
	for _, retiring := range []bool{false, true} {
		for _, segment := range segments {
			if isRetiringL0(segment) == retiring {
				key := buildSegmentPath(segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())
				b.Save(key, kvs[key])
			}
		}
	}
	return txn.Commit(ctx, kc.MetaKv, b)
}

func isRetiringL0(segment *datapb.SegmentInfo) bool {
	return segment.GetLevel() == datapb.SegmentLevel_L0 && segment.GetState() == commonpb.SegmentState_Dropped && segment.GetCompacted()
}

// buildAlterSegmentsKvs computes the persisted key/value writes and orphan
// per-FieldBinlog KV removals for an AlterSegments call. Factored out so
// both Catalog.AlterSegments (batched MultiSave + a follow-up
// MultiSaveAndRemove) and Catalog.Update's SegmentEntry type-switch case
// (accumulated into a single txn.Builder) apply the exact same kv encoding.
func (kc *Catalog) buildAlterSegmentsKvs(ctx context.Context, segments []*datapb.SegmentInfo, binlogs []metastore.BinlogsIncrement) (kvs map[string]string, removals []string, err error) {
	kvs = make(map[string]string)
	for _, segment := range segments {
		// we don't persist binlog fields, but instead store binlogs as independent kvs
		cloned := proto.Clone(segment).(*datapb.SegmentInfo)
		resetBinlogFields(cloned)

		// Row-count reconciliation from binlog arrays is V2-only. V3
		// segments' arrays may be empty (post-cleanup) and their
		// authoritative row count lives on Stats / NumOfRows already.
		if !isV3Segment(segment) {
			segmentutil.ReCalcRowCount(segment, cloned)
		}

		if segment.GetState() == commonpb.SegmentState_Dropped {
			binlogs, err := kc.handleDroppedSegment(ctx, segment)
			if err != nil {
				return nil, nil, err
			}
			maps.Copy(kvs, binlogs)
		}

		k, v, err := buildSegmentKv(cloned)
		if err != nil {
			return nil, nil, err
		}
		kvs[k] = v
	}

	for _, b := range binlogs {
		segment := b.Segment

		// V3 segments persist paths via the LOON manifest — skip writing the
		// per-FieldBinlog KVs entirely. DataCoord scheduling reads
		// SegmentInfo.Stats instead of iterating these arrays.
		if isV3Segment(segment) {
			continue
		}

		binlogKvs, err := buildBinlogKvsWithLogID(
			segment.GetCollectionID(),
			segment.GetPartitionID(),
			segment.GetID(),
			b.GetUpdateBinlogs(),
			b.GetUpdateDeltalogs(),
			b.GetUpdateStatslogs(),
			b.GetUpdateBm25Statslogs())
		if err != nil {
			return nil, nil, err
		}

		maps.Copy(kvs, binlogKvs)

		for _, fid := range b.DroppedBinlogFieldIDs {
			removals = append(removals,
				buildFieldBinlogPath(
					segment.GetCollectionID(),
					segment.GetPartitionID(),
					segment.GetID(),
					fid))
		}
	}

	return kvs, removals, nil
}

func (kc *Catalog) handleDroppedSegment(ctx context.Context, segment *datapb.SegmentInfo) (kvs map[string]string, err error) {
	// V3 segments' GC walks the LOON manifest, not the per-FieldBinlog KVs,
	// so the legacy compatibility write-on-drop has no consumer for them.
	if isV3Segment(segment) {
		return nil, nil
	}
	var has bool
	has, err = kc.hasBinlogPrefix(ctx, segment)
	if err != nil {
		return kvs, err
	}
	// To be compatible with previous implementation, we have to write binlogs on etcd for correct gc.
	if !has {
		kvs, err = buildBinlogKvsWithLogID(segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID(), cloneLogs(segment.GetBinlogs()), cloneLogs(segment.GetDeltalogs()), cloneLogs(segment.GetStatslogs()), cloneLogs(segment.GetBm25Statslogs()))
		if err != nil {
			return kvs, err
		}
	}
	return kvs, err
}

func (kc *Catalog) SaveByBatch(ctx context.Context, kvs map[string]string) error {
	saveFn := func(partialKvs map[string]string) error {
		return kc.MetaKv.MultiSave(ctx, partialKvs)
	}
	maxTxnNum := paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum.GetAsInt()
	err := etcd.SaveByBatchWithLimit(kvs, maxTxnNum, saveFn)
	if err != nil {
		mlog.Error(ctx, "failed to save by batch", mlog.Err(err))
		return err
	}
	return nil
}

func (kc *Catalog) hasBinlogPrefix(ctx context.Context, segment *datapb.SegmentInfo) (bool, error) {
	collectionID, partitionID, segmentID := segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID()
	prefix := buildFieldBinlogPathPrefix(collectionID, partitionID, segmentID)
	hasBinlogPrefix, err := kc.MetaKv.HasPrefix(ctx, prefix)
	if err != nil {
		return false, err
	}

	prefix = buildFieldDeltalogPathPrefix(collectionID, partitionID, segmentID)
	hasDeltaPrefix, err := kc.MetaKv.HasPrefix(ctx, prefix)
	if err != nil {
		return false, err
	}

	prefix = buildFieldStatslogPathPrefix(collectionID, partitionID, segmentID)
	hasStatsPrefix, err := kc.MetaKv.HasPrefix(ctx, prefix)
	if err != nil {
		return false, err
	}

	return hasBinlogPrefix || hasDeltaPrefix || hasStatsPrefix, nil
}

// buildDroppedSegmentKvs computes the record-only key/value writes for a
// batch of segments. Factored out so both Catalog.SaveDroppedSegmentsInBatch
// (batched MultiSave) and Catalog.Update's ActionUpdate segment path
// (accumulated into a single txn.Builder) apply the exact same kv encoding:
// segment-only KVs (no binlog KVs, no handleDroppedSegment compat writes) -
// deliberately distinct from buildAlterSegmentsKvs, which additionally
// persists binlog KVs for the ActionAdd path.
func buildDroppedSegmentKvs(segments []*datapb.SegmentInfo) (map[string]string, error) {
	kvs := make(map[string]string)
	for _, s := range segments {
		key := buildSegmentPath(s.GetCollectionID(), s.GetPartitionID(), s.GetID())
		noBinlogsSegment, _, _, _, _ := CloneSegmentWithExcludeBinlogs(s)
		// `s` is not mutated above. Also, `noBinlogsSegment` is a cloned version of `s`.
		// Row-count reconciliation from binlog arrays is V2-only, matching
		// buildAlterSegmentsKvs: a V3 segment's arrays may legitimately be empty
		// and recomputing from them would persist zero rows.
		if !isV3Segment(s) {
			segmentutil.ReCalcRowCount(s, noBinlogsSegment)
		}
		segBytes, err := marshalSegmentInfo(noBinlogsSegment)
		if err != nil {
			return nil, merr.WrapErrSerializationFailed(err, "marshal segment: %d", s.GetID())
		}
		kvs[key] = segBytes
	}
	return kvs, nil
}

func (kc *Catalog) SaveDroppedSegmentsInBatch(ctx context.Context, segments []*datapb.SegmentInfo) error {
	if len(segments) == 0 {
		return nil
	}

	kvs, err := buildDroppedSegmentKvs(segments)
	if err != nil {
		return err
	}

	saveFn := func(partialKvs map[string]string) error {
		return kc.MetaKv.MultiSave(ctx, partialKvs)
	}
	maxTxnNum := paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum.GetAsInt()
	if err := etcd.SaveByBatchWithLimit(kvs, maxTxnNum, saveFn); err != nil {
		return err
	}

	return nil
}

func (kc *Catalog) DropSegment(ctx context.Context, segment *datapb.SegmentInfo) error {
	segKey := buildSegmentPath(segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())
	binlogPrefix := fmt.Sprintf("%s/%d/%d/%d/", SegmentBinlogPathPrefix, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())
	deltalogPrefix := fmt.Sprintf("%s/%d/%d/%d/", SegmentDeltalogPathPrefix, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())
	statelogPrefix := fmt.Sprintf("%s/%d/%d/%d/", SegmentStatslogPathPrefix, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())
	bm25logPrefix := fmt.Sprintf("%s/%d/%d/%d/", SegmentBM25logPathPrefix, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID())

	keys := []string{segKey, binlogPrefix, deltalogPrefix, statelogPrefix, bm25logPrefix}
	if err := kc.MetaKv.MultiSaveAndRemoveWithPrefix(ctx, nil, keys); err != nil {
		return err
	}

	return nil
}

func (kc *Catalog) SaveDataView(ctx context.Context, dataView *viewpb.DataViewOfCollection) error {
	key := buildDataViewVersionKey(
		dataView.GetCollectionId(),
		dataView.GetDataVersion().GetStreamingVersion(),
		dataView.GetDataVersion().GetCompactVersion(),
	)
	value, err := proto.Marshal(dataView)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, key, string(value))
}

func (kc *Catalog) ListDataViews(ctx context.Context, collectionID int64) ([]*viewpb.DataViewOfCollection, error) {
	return kc.listDataViewsWithPrefix(ctx, buildDataViewVersionPrefix(collectionID))
}

func (kc *Catalog) ListAllDataViews(ctx context.Context) ([]*viewpb.DataViewOfCollection, error) {
	return kc.listDataViewsWithPrefix(ctx, DataViewPrefix+"/")
}

func (kc *Catalog) listDataViewsWithPrefix(ctx context.Context, prefix string) ([]*viewpb.DataViewOfCollection, error) {
	dataViews := make([]*viewpb.DataViewOfCollection, 0)
	applyFn := func(key []byte, value []byte) error {
		dataView := &viewpb.DataViewOfCollection{}
		if err := proto.Unmarshal(value, dataView); err != nil {
			// Skip one corrupt value instead of aborting the whole walk: a
			// single unmarshalable key would otherwise fail ListAllDataViews
			// on every attempt and block Coordinator startup (the manager's
			// per-view validation can only run on values that unmarshal).
			mlog.Warn(context.TODO(), "skip unmarshalable DataView key during ListAllDataViews",
				mlog.String("key", string(key)),
				mlog.Err(err))
			return nil
		}
		dataViews = append(dataViews, dataView)
		return nil
	}

	if err := kc.MetaKv.WalkWithPrefix(ctx, prefix, kc.paginationSize, applyFn); err != nil {
		return nil, err
	}
	return dataViews, nil
}

func (kc *Catalog) DropDataView(ctx context.Context, collectionID int64, dataVersion *viewpb.DataVersion) error {
	return kc.MetaKv.Remove(ctx, buildDataViewVersionKey(
		collectionID,
		dataVersion.GetStreamingVersion(),
		dataVersion.GetCompactVersion(),
	))
}

func (kc *Catalog) DropDataViews(ctx context.Context, collectionID int64) error {
	return kc.MetaKv.RemoveWithPrefix(ctx, buildDataViewVersionPrefix(collectionID))
}

func (kc *Catalog) MarkChannelAdded(ctx context.Context, channel string) error {
	key := buildChannelRemovePath(channel)
	err := kc.MetaKv.Save(ctx, key, NonRemoveFlagTomestone)
	if err != nil {
		mlog.Error(ctx, "failed to mark channel added", mlog.String("channel", channel), mlog.Err(err))
		return err
	}
	mlog.Info(ctx, "NON remove flag tombstone added", mlog.String("channel", channel))
	return nil
}

// ChannelExists reports whether the channel marker is active. Missing keys are
// treated as absent; other lookup failures are returned to the caller.
func (kc *Catalog) ChannelExists(ctx context.Context, channel string) (bool, error) {
	key := buildChannelRemovePath(channel)
	v, err := kc.MetaKv.Load(ctx, key)
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, merr.Wrapf(err, "failed to load channel marker %s", channel)
	}
	return v == NonRemoveFlagTomestone, nil
}

// RemoveDroppedChannelFlags deletes every channel removal flag whose value is
// "removed". Older versions rewrote the flag to "removed" when a channel was
// dropped and never deleted it. A missing flag reads the same as "removed" for
// every reader, including older versions after a downgrade, so the delete
// changes no behavior.
func (kc *Catalog) RemoveDroppedChannelFlags(ctx context.Context) (int, error) {
	keys := make([]string, 0)
	applyFn := func(key []byte, value []byte) error {
		if string(value) != RemoveFlagTomestone {
			return nil
		}
		ss := strings.Split(string(key), "/")
		keys = append(keys, buildChannelRemovePath(ss[len(ss)-1]))
		return nil
	}
	if err := kc.MetaKv.WalkWithPrefix(ctx, ChannelRemovePrefix+"/", kc.paginationSize, applyFn); err != nil {
		return 0, err
	}
	removeFn := func(partialKeys []string) error {
		return kc.MetaKv.MultiRemove(ctx, partialKeys)
	}
	maxTxnNum := paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum.GetAsInt()
	if err := etcd.RemoveByBatchWithLimit(keys, maxTxnNum, removeFn); err != nil {
		return 0, err
	}
	return len(keys), nil
}

func (kc *Catalog) ListChannelCheckpoint(ctx context.Context) (map[string]*msgpb.MsgPosition, error) {
	channelCPs := make(map[string]*msgpb.MsgPosition)
	applyFn := func(key []byte, value []byte) error {
		channelCP := &msgpb.MsgPosition{}
		err := proto.Unmarshal(value, channelCP)
		if err != nil {
			mlog.Error(ctx, "unmarshal channelCP failed when ListChannelCheckpoint", mlog.Err(err))
			return err
		}
		ss := strings.Split(string(key), "/")
		vChannel := ss[len(ss)-1]
		channelCPs[vChannel] = channelCP
		return nil
	}

	err := kc.MetaKv.WalkWithPrefix(ctx, ChannelCheckpointPrefix+"/", kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}

	return channelCPs, nil
}

func (kc *Catalog) SaveChannelCheckpoint(ctx context.Context, vChannel string, pos *msgpb.MsgPosition) error {
	k := buildChannelCPKey(vChannel)
	v, err := proto.Marshal(pos)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, k, string(v))
}

func (kc *Catalog) SaveChannelCheckpoints(ctx context.Context, positions []*msgpb.MsgPosition) error {
	kvs := make(map[string]string)
	for _, position := range positions {
		k := buildChannelCPKey(position.GetChannelName())
		v, err := proto.Marshal(position)
		if err != nil {
			return err
		}
		kvs[k] = string(v)
	}
	return kc.SaveByBatch(ctx, kvs)
}

func (kc *Catalog) DropChannelCheckpoint(ctx context.Context, vChannel string) error {
	k := buildChannelCPKey(vChannel)
	return kc.MetaKv.Remove(ctx, k)
}

func (kc *Catalog) getBinlogsWithPrefix(ctx context.Context, binlogType storage.BinlogType, collectionID, partitionID,
	segmentID typeutil.UniqueID,
) ([]string, []string, error) {
	var binlogPrefix string
	switch binlogType {
	case storage.InsertBinlog:
		binlogPrefix = buildFieldBinlogPathPrefix(collectionID, partitionID, segmentID)
	case storage.DeleteBinlog:
		binlogPrefix = buildFieldDeltalogPathPrefix(collectionID, partitionID, segmentID)
	case storage.StatsBinlog:
		binlogPrefix = buildFieldStatslogPathPrefix(collectionID, partitionID, segmentID)
	default:
		return nil, nil, merr.WrapErrServiceInternalMsg("invalid binlog type: %d", binlogType)
	}
	keys, values, err := kc.MetaKv.LoadWithPrefix(ctx, binlogPrefix)
	if err != nil {
		return nil, nil, err
	}
	return keys, values, nil
}

func (kc *Catalog) CreateIndex(ctx context.Context, index *model.Index) error {
	key := BuildIndexKey(index.CollectionID, index.IndexID)

	value, err := proto.Marshal(model.MarshalIndexModel(index))
	if err != nil {
		return err
	}

	err = kc.MetaKv.Save(ctx, key, string(value))
	if err != nil {
		return err
	}
	return nil
}

func (kc *Catalog) ListIndexes(ctx context.Context) ([]*model.Index, error) {
	indexes := make([]*model.Index, 0)
	applyFn := func(key []byte, value []byte) error {
		meta := &indexpb.FieldIndex{}
		err := proto.Unmarshal(value, meta)
		if err != nil {
			mlog.Warn(ctx, "unmarshal index info failed", mlog.Err(err))
			return err
		}

		indexes = append(indexes, model.UnmarshalIndexModel(meta))
		return nil
	}

	err := kc.MetaKv.WalkWithPrefix(ctx, util.FieldIndexPrefix+"/", kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return indexes, nil
}

func (kc *Catalog) AlterIndexes(ctx context.Context, indexes []*model.Index) error {
	kvs := make(map[string]string)
	for _, index := range indexes {
		key := BuildIndexKey(index.CollectionID, index.IndexID)

		value, err := proto.Marshal(model.MarshalIndexModel(index))
		if err != nil {
			return err
		}

		kvs[key] = string(value)
		// TODO when we have better txn kv we should make this as a transaction
		if len(kvs) >= 64 {
			err = kc.MetaKv.MultiSave(ctx, kvs)
			if err != nil {
				return err
			}
			kvs = make(map[string]string)
		}
	}
	if len(kvs) != 0 {
		return kc.MetaKv.MultiSave(ctx, kvs)
	}
	return nil
}

func (kc *Catalog) DropIndex(ctx context.Context, collID typeutil.UniqueID, dropIdxID typeutil.UniqueID) error {
	key := BuildIndexKey(collID, dropIdxID)

	err := kc.MetaKv.Remove(ctx, key)
	if err != nil {
		mlog.Error(ctx, "drop collection index meta fail", mlog.FieldCollectionID(collID),
			mlog.FieldIndexID(dropIdxID), mlog.Err(err))
		return err
	}

	return nil
}

func (kc *Catalog) CreateSegmentIndex(ctx context.Context, segIdx *model.SegmentIndex) error {
	key := BuildSegmentIndexKey(segIdx.CollectionID, segIdx.PartitionID, segIdx.SegmentID, segIdx.BuildID)
	value, err := proto.Marshal(model.MarshalSegmentIndexModel(segIdx))
	if err != nil {
		return err
	}
	err = kc.MetaKv.Save(ctx, key, string(value))
	if err != nil {
		mlog.Error(ctx, "failed to save segment index meta in etcd", mlog.FieldBuildID(segIdx.BuildID),
			mlog.FieldSegmentID(segIdx.SegmentID), mlog.Err(err))
		return err
	}
	return nil
}

func (kc *Catalog) ListSegmentIndexes(ctx context.Context, collectionID int64) ([]*model.SegmentIndex, error) {
	segIndexes := make([]*model.SegmentIndex, 0)
	applyFn := func(key []byte, value []byte) error {
		segmentIndexInfo := &indexpb.SegmentIndex{}
		err := proto.Unmarshal(value, segmentIndexInfo)
		if err != nil {
			mlog.Warn(ctx, "unmarshal segment index info failed", mlog.Err(err))
			return err
		}

		segIndexes = append(segIndexes, model.UnmarshalSegmentIndexModel(segmentIndexInfo))
		return nil
	}

	prefix := buildSegmentIndexCollectionPrefix(collectionID)
	err := kc.MetaKv.WalkWithPrefix(ctx, prefix, kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}

	return segIndexes, nil
}

func (kc *Catalog) AlterSegmentIndexes(ctx context.Context, segIdxes []*model.SegmentIndex) error {
	kvs := make(map[string]string)
	for _, segIdx := range segIdxes {
		key := BuildSegmentIndexKey(segIdx.CollectionID, segIdx.PartitionID, segIdx.SegmentID, segIdx.BuildID)
		value, err := proto.Marshal(model.MarshalSegmentIndexModel(segIdx))
		if err != nil {
			return err
		}
		kvs[key] = string(value)
	}
	return kc.MetaKv.MultiSave(ctx, kvs)
}

func (kc *Catalog) DropSegmentIndex(ctx context.Context, collID, partID, segID, buildID typeutil.UniqueID) error {
	key := BuildSegmentIndexKey(collID, partID, segID, buildID)

	err := kc.MetaKv.Remove(ctx, key)
	if err != nil {
		mlog.Error(ctx, "drop segment index meta fail", mlog.FieldBuildID(buildID), mlog.Err(err))
		return err
	}

	return nil
}

func (kc *Catalog) SaveImportJob(ctx context.Context, job *datapb.ImportJob) error {
	key := buildImportJobKey(job.GetJobID())
	value, err := proto.Marshal(job)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, key, string(value))
}

func (kc *Catalog) ListImportJobs(ctx context.Context) ([]*datapb.ImportJob, error) {
	jobs := make([]*datapb.ImportJob, 0)
	applyFn := func(key []byte, value []byte) error {
		job := &datapb.ImportJob{}
		err := proto.Unmarshal(value, job)
		if err != nil {
			return err
		}
		jobs = append(jobs, job)
		return nil
	}

	err := kc.MetaKv.WalkWithPrefix(ctx, ImportJobPrefix+"/", kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return jobs, nil
}

func (kc *Catalog) DropImportJob(ctx context.Context, jobID int64) error {
	key := buildImportJobKey(jobID)
	return kc.MetaKv.Remove(ctx, key)
}

func (kc *Catalog) SavePreImportTask(ctx context.Context, task *datapb.PreImportTask) error {
	key := buildPreImportTaskKey(task.GetTaskID())
	value, err := proto.Marshal(task)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, key, string(value))
}

func (kc *Catalog) ListPreImportTasks(ctx context.Context) ([]*datapb.PreImportTask, error) {
	tasks := make([]*datapb.PreImportTask, 0)

	applyFn := func(key []byte, value []byte) error {
		task := &datapb.PreImportTask{}
		err := proto.Unmarshal(value, task)
		if err != nil {
			return err
		}
		tasks = append(tasks, task)
		return nil
	}

	err := kc.MetaKv.WalkWithPrefix(ctx, PreImportTaskPrefix+"/", kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return tasks, nil
}

func (kc *Catalog) DropPreImportTask(ctx context.Context, taskID int64) error {
	key := buildPreImportTaskKey(taskID)
	return kc.MetaKv.Remove(ctx, key)
}

func (kc *Catalog) SavePreImportTaskV3(ctx context.Context, task *datapb.PreImportTaskV3) error {
	key := buildPreImportTaskV3Key(task.GetTaskId())
	value, err := proto.Marshal(task)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, key, string(value))
}

func (kc *Catalog) ListPreImportTasksV3(ctx context.Context) ([]*datapb.PreImportTaskV3, error) {
	tasks := make([]*datapb.PreImportTaskV3, 0)

	applyFn := func(key []byte, value []byte) error {
		task := &datapb.PreImportTaskV3{}
		err := proto.Unmarshal(value, task)
		if err != nil {
			return err
		}
		tasks = append(tasks, task)
		return nil
	}

	err := kc.MetaKv.WalkWithPrefix(ctx, PreImportTaskV3Prefix+"/", kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return tasks, nil
}

func (kc *Catalog) DropPreImportTaskV3(ctx context.Context, taskID int64) error {
	key := buildPreImportTaskV3Key(taskID)
	return kc.MetaKv.Remove(ctx, key)
}

func (kc *Catalog) SaveImportTask(ctx context.Context, task *datapb.ImportTaskV2) error {
	key := buildImportTaskKey(task.GetTaskID())
	value, err := proto.Marshal(task)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, key, string(value))
}

func (kc *Catalog) ListImportTasks(ctx context.Context) ([]*datapb.ImportTaskV2, error) {
	tasks := make([]*datapb.ImportTaskV2, 0)

	applyFn := func(key []byte, value []byte) error {
		task := &datapb.ImportTaskV2{}
		err := proto.Unmarshal(value, task)
		if err != nil {
			return err
		}
		tasks = append(tasks, task)
		return nil
	}

	err := kc.MetaKv.WalkWithPrefix(ctx, ImportTaskPrefix+"/", kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return tasks, nil
}

func (kc *Catalog) DropImportTask(ctx context.Context, taskID int64) error {
	key := buildImportTaskKey(taskID)
	return kc.MetaKv.Remove(ctx, key)
}

func (kc *Catalog) SaveReshardTask(ctx context.Context, task *datapb.ReshardTask) error {
	key := buildReshardTaskKey(task.GetTaskId())
	value, err := proto.Marshal(task)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, key, string(value))
}

func (kc *Catalog) ListReshardTasks(ctx context.Context) ([]*datapb.ReshardTask, error) {
	tasks := make([]*datapb.ReshardTask, 0)
	err := kc.MetaKv.WalkWithPrefix(ctx, ReshardTaskPrefix+"/", kc.paginationSize, func(_ []byte, value []byte) error {
		task := &datapb.ReshardTask{}
		if err := proto.Unmarshal(value, task); err != nil {
			return err
		}
		tasks = append(tasks, task)
		return nil
	})
	return tasks, err
}

func (kc *Catalog) DropReshardTask(ctx context.Context, taskID int64) error {
	return kc.MetaKv.Remove(ctx, buildReshardTaskKey(taskID))
}

func (kc *Catalog) SaveImportTaskV3(ctx context.Context, task *datapb.ImportTaskV3) error {
	key := buildImportTaskV3Key(task.GetTaskId())
	value, err := proto.Marshal(task)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, key, string(value))
}

func (kc *Catalog) ListImportTasksV3(ctx context.Context) ([]*datapb.ImportTaskV3, error) {
	tasks := make([]*datapb.ImportTaskV3, 0)
	err := kc.MetaKv.WalkWithPrefix(ctx, ImportTaskV3Prefix+"/", kc.paginationSize, func(_ []byte, value []byte) error {
		task := &datapb.ImportTaskV3{}
		if err := proto.Unmarshal(value, task); err != nil {
			return err
		}
		tasks = append(tasks, task)
		return nil
	})
	return tasks, err
}

func (kc *Catalog) DropImportTaskV3(ctx context.Context, taskID int64) error {
	return kc.MetaKv.Remove(ctx, buildImportTaskV3Key(taskID))
}

func (kc *Catalog) SaveCopySegmentJob(ctx context.Context, job *datapb.CopySegmentJob) error {
	key := buildCopySegmentJobKey(job.GetJobId())
	value, err := proto.Marshal(job)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, key, string(value))
}

func (kc *Catalog) ListCopySegmentJobs(ctx context.Context) ([]*datapb.CopySegmentJob, error) {
	jobs := make([]*datapb.CopySegmentJob, 0)
	applyFn := func(key []byte, value []byte) error {
		job := &datapb.CopySegmentJob{}
		err := proto.Unmarshal(value, job)
		if err != nil {
			return err
		}
		jobs = append(jobs, job)
		return nil
	}

	err := kc.MetaKv.WalkWithPrefix(ctx, CopySegmentJobPrefix+"/", kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return jobs, nil
}

func (kc *Catalog) DropCopySegmentJob(ctx context.Context, jobID int64) error {
	key := buildCopySegmentJobKey(jobID)
	return kc.MetaKv.Remove(ctx, key)
}

func (kc *Catalog) SaveCopySegmentTask(ctx context.Context, task *datapb.CopySegmentTask) error {
	key := buildCopySegmentTaskKey(task.GetTaskId())
	value, err := proto.Marshal(task)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, key, string(value))
}

func (kc *Catalog) SaveCopySegmentTasksBatch(ctx context.Context, tasks []*datapb.CopySegmentTask) error {
	if len(tasks) == 0 {
		return nil
	}

	kvs := make(map[string]string, len(tasks))
	for _, task := range tasks {
		key := buildCopySegmentTaskKey(task.GetTaskId())
		value, err := proto.Marshal(task)
		if err != nil {
			return err
		}
		kvs[key] = string(value)
	}

	return kc.MetaKv.MultiSave(ctx, kvs)
}

func (kc *Catalog) ListCopySegmentTasks(ctx context.Context) ([]*datapb.CopySegmentTask, error) {
	tasks := make([]*datapb.CopySegmentTask, 0)

	applyFn := func(key []byte, value []byte) error {
		task := &datapb.CopySegmentTask{}
		err := proto.Unmarshal(value, task)
		if err != nil {
			return err
		}
		tasks = append(tasks, task)
		return nil
	}

	err := kc.MetaKv.WalkWithPrefix(ctx, CopySegmentTaskPrefix+"/", kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return tasks, nil
}

func (kc *Catalog) DropCopySegmentTask(ctx context.Context, taskID int64) error {
	key := buildCopySegmentTaskKey(taskID)
	return kc.MetaKv.Remove(ctx, key)
}

// GcConfirm returns true if related collection/partition is not found.
// DataCoord will remove all the meta eventually after GC is finished.
func (kc *Catalog) GcConfirm(ctx context.Context, collectionID, partitionID typeutil.UniqueID) bool {
	prefix := buildCollectionPrefix(collectionID)
	if partitionID != common.AllPartitionsID {
		prefix = buildPartitionPrefix(collectionID, partitionID)
	}
	exists, err := kc.MetaKv.HasPrefix(ctx, prefix)
	if err != nil {
		// error case can be regarded as not finished.
		return false
	}
	return !exists
}

func (kc *Catalog) ListCompactionTask(ctx context.Context) ([]*datapb.CompactionTask, error) {
	tasks := make([]*datapb.CompactionTask, 0)

	applyFn := func(key []byte, value []byte) error {
		info := &datapb.CompactionTask{}
		err := proto.Unmarshal(value, info)
		if err != nil {
			return err
		}
		tasks = append(tasks, info)
		return nil
	}

	err := kc.MetaKv.WalkWithPrefix(ctx, CompactionTaskPrefix+"/", kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return tasks, nil
}

func (kc *Catalog) SaveCompactionTask(ctx context.Context, coll *datapb.CompactionTask) error {
	if coll == nil {
		return nil
	}
	cloned := proto.Clone(coll).(*datapb.CompactionTask)
	k, v, err := buildCompactionTaskKV(cloned)
	if err != nil {
		return err
	}
	kvs := make(map[string]string)
	kvs[k] = v
	return kc.SaveByBatch(ctx, kvs)
}

func (kc *Catalog) DropCompactionTask(ctx context.Context, task *datapb.CompactionTask) error {
	key := buildCompactionTaskPath(task)
	return kc.MetaKv.Remove(ctx, key)
}

func (kc *Catalog) ListCompactionTargets(ctx context.Context) ([]*datapb.CompactionTarget, error) {
	records := make([]*datapb.CompactionTarget, 0)

	applyFn := func(key []byte, value []byte) error {
		record := &datapb.CompactionTarget{}
		if err := proto.Unmarshal(value, record); err != nil {
			return err
		}
		records = append(records, record)
		return nil
	}

	err := kc.MetaKv.WalkWithPrefix(ctx, CompactionTargetPrefix+"/", kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return records, nil
}

func (kc *Catalog) SaveCompactionTarget(ctx context.Context, record *datapb.CompactionTarget) error {
	if record == nil {
		return nil
	}
	cloned := proto.Clone(record).(*datapb.CompactionTarget)
	key, value, err := buildCompactionTargetKV(cloned)
	if err != nil {
		return err
	}
	return kc.SaveByBatch(ctx, map[string]string{key: value})
}

func (kc *Catalog) UpdateCompactionTargetState(ctx context.Context, targetID int64, state datapb.TargetState, inactivatedAtTS uint64) error {
	key := buildCompactionTargetPath(targetID)
	value, err := kc.MetaKv.Load(ctx, key)
	if err != nil {
		return err
	}

	record := &datapb.CompactionTarget{}
	if err := proto.Unmarshal([]byte(value), record); err != nil {
		return err
	}
	record.State = state
	if state == datapb.TargetState_TARGET_STATE_INACTIVE {
		record.InactivatedAtTS = inactivatedAtTS
	} else {
		record.InactivatedAtTS = 0
	}
	return kc.SaveCompactionTarget(ctx, record)
}

func (kc *Catalog) DropCompactionTarget(ctx context.Context, record *datapb.CompactionTarget) error {
	if record == nil {
		return nil
	}
	key := buildCompactionTargetPath(record.GetTargetID())
	return kc.MetaKv.Remove(ctx, key)
}

func (kc *Catalog) ListPartitionStatsInfos(ctx context.Context) ([]*datapb.PartitionStatsInfo, error) {
	infos := make([]*datapb.PartitionStatsInfo, 0)

	applyFn := func(key []byte, value []byte) error {
		info := &datapb.PartitionStatsInfo{}
		err := proto.Unmarshal(value, info)
		if err != nil {
			return err
		}
		infos = append(infos, info)
		return nil
	}

	err := kc.MetaKv.WalkWithPrefix(ctx, PartitionStatsInfoPrefix+"/", kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return infos, nil
}

func (kc *Catalog) GetCurrentPartitionStatsVersion(ctx context.Context, collID, partID int64, vChannel string) (int64, error) {
	key := buildCurrentPartitionStatsVersionPath(collID, partID, vChannel)
	valueStr, err := kc.MetaKv.Load(ctx, key)
	if err != nil {
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			return 0, nil
		}
		return 0, err
	}

	return strconv.ParseInt(valueStr, 10, 64)
}

func (kc *Catalog) DropCurrentPartitionStatsVersion(ctx context.Context, collID, partID int64, vChannel string) error {
	key := buildCurrentPartitionStatsVersionPath(collID, partID, vChannel)
	return kc.MetaKv.Remove(ctx, key)
}

func (kc *Catalog) ListStatsTasks(ctx context.Context) ([]*indexpb.StatsTask, error) {
	tasks := make([]*indexpb.StatsTask, 0)

	applyFn := func(key []byte, value []byte) error {
		task := &indexpb.StatsTask{}
		err := proto.Unmarshal(value, task)
		if err != nil {
			return err
		}
		tasks = append(tasks, task)
		return nil
	}

	err := kc.MetaKv.WalkWithPrefix(ctx, StatsTaskPrefix+"/", kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return tasks, nil
}

func (kc *Catalog) SaveStatsTask(ctx context.Context, task *indexpb.StatsTask) error {
	key := buildStatsTaskKey(task.TaskID)
	value, err := proto.Marshal(task)
	if err != nil {
		return err
	}

	err = kc.MetaKv.Save(ctx, key, string(value))
	if err != nil {
		return err
	}
	return nil
}

func (kc *Catalog) DropStatsTask(ctx context.Context, taskID typeutil.UniqueID) error {
	key := buildStatsTaskKey(taskID)
	return kc.MetaKv.Remove(ctx, key)
}

// ListExternalCollectionRefreshJobs lists all external collection refresh jobs from etcd
func (kc *Catalog) ListExternalCollectionRefreshJobs(ctx context.Context) ([]*datapb.ExternalCollectionRefreshJob, error) {
	jobs := make([]*datapb.ExternalCollectionRefreshJob, 0)
	applyFn := func(key []byte, value []byte) error {
		job := &datapb.ExternalCollectionRefreshJob{}
		if err := proto.Unmarshal(value, job); err != nil {
			mlog.Warn(ctx, "failed to unmarshal external collection refresh job", mlog.Err(err))
			return err
		}
		jobs = append(jobs, job)
		return nil
	}
	err := kc.MetaKv.WalkWithPrefix(ctx, ExternalCollectionRefreshJobPrefix+"/", kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return jobs, nil
}

// SaveExternalCollectionRefreshJob saves an external collection refresh job to etcd
func (kc *Catalog) SaveExternalCollectionRefreshJob(ctx context.Context, job *datapb.ExternalCollectionRefreshJob) error {
	key := buildExternalCollectionRefreshJobKey(job.JobId)
	value, err := proto.Marshal(job)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, key, string(value))
}

// ListExternalCollectionRefreshTasks lists all external collection refresh tasks from etcd
func (kc *Catalog) ListExternalCollectionRefreshTasks(ctx context.Context) ([]*datapb.ExternalCollectionRefreshTask, error) {
	tasks := make([]*datapb.ExternalCollectionRefreshTask, 0)
	applyFn := func(key []byte, value []byte) error {
		task := &datapb.ExternalCollectionRefreshTask{}
		if err := proto.Unmarshal(value, task); err != nil {
			mlog.Warn(ctx, "failed to unmarshal external collection refresh task", mlog.Err(err))
			return err
		}
		tasks = append(tasks, task)
		return nil
	}
	err := kc.MetaKv.WalkWithPrefix(ctx, ExternalCollectionRefreshTaskPrefix+"/", kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return tasks, nil
}

// SaveExternalCollectionRefreshTask saves an external collection refresh task to etcd
func (kc *Catalog) SaveExternalCollectionRefreshTask(ctx context.Context, task *datapb.ExternalCollectionRefreshTask) error {
	key := buildExternalCollectionRefreshTaskKey(task.TaskId)
	value, err := proto.Marshal(task)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, key, string(value))
}

const (
	snapshotPayloadWalkTargetPageBytes = 4 * 1024 * 1024
	snapshotPayloadHardMaxBytes        = 1024 * 1024 // Fixed 1 MiB ceiling matching hybridSnapshotStore.
	snapshotPayloadWalkPageSize        = snapshotPayloadWalkTargetPageBytes / snapshotPayloadHardMaxBytes
)

func marshalSnapshotInfo(snapshot *datapb.SnapshotInfo) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(snapshot)
}

func (kc *Catalog) SaveSnapshot(ctx context.Context, snapshot *datapb.SnapshotInfo) error {
	key := buildSnapshotKey(snapshot.GetCollectionId(), snapshot.GetId())
	value, err := marshalSnapshotInfo(snapshot)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, key, string(value))
}

func (kc *Catalog) SaveSnapshotIfNotExists(ctx context.Context, snapshot *datapb.SnapshotInfo) error {
	if kc == nil {
		return merr.WrapErrServiceNotReady(paramtable.GetRole(), paramtable.GetNodeID(), "catalog metaKV is not initialized")
	}
	if kc.MetaKv == nil {
		return kc.SaveSnapshot(ctx, snapshot)
	}
	key := buildSnapshotKey(snapshot.GetCollectionId(), snapshot.GetId())
	value, err := marshalSnapshotInfo(snapshot)
	if err != nil {
		return err
	}
	err = kc.MetaKv.MultiSaveAndRemove(
		ctx,
		map[string]string{key: string(value)},
		nil,
		predicates.KeyNotExist(key),
	)
	if err != nil && errors.Is(err, merr.ErrServiceUnavailable) && strings.Contains(err.Error(), "predicates not supported") {
		// Embedded/single-process KV backends (RocksDB, MemoryKV) do not support
		// transaction predicates; fall back to check-then-save while still
		// refusing to overwrite an existing snapshot record.
		if _, exists, loadErr := kc.LoadSnapshot(ctx, snapshot.GetCollectionId(), snapshot.GetId()); loadErr != nil {
			return loadErr
		} else if exists {
			return errors.Mark(merr.WrapErrIoFailedReason("snapshot key %s already exists", key), predicates.ErrNotMet)
		}
		return kc.SaveSnapshot(ctx, snapshot)
	}
	return err
}

func (kc *Catalog) DropSnapshot(ctx context.Context, collectionID int64, snapshotID int64) error {
	key := buildSnapshotKey(collectionID, snapshotID)
	return kc.MetaKv.Remove(ctx, key)
}

func (kc *Catalog) DropSnapshotCAS(ctx context.Context, expected *datapb.SnapshotInfo) error {
	if kc == nil {
		return merr.WrapErrServiceNotReady(paramtable.GetRole(), paramtable.GetNodeID(), "catalog metaKV is not initialized")
	}
	if kc.MetaKv == nil {
		return kc.DropSnapshot(ctx, expected.GetCollectionId(), expected.GetId())
	}
	key := buildSnapshotKey(expected.GetCollectionId(), expected.GetId())
	expectedBytes, err := marshalSnapshotInfo(expected)
	if err != nil {
		return err
	}
	err = kc.MetaKv.MultiSaveAndRemove(
		ctx,
		nil,
		[]string{key},
		predicates.ValueEqual(key, string(expectedBytes)),
	)
	if err != nil && errors.Is(err, merr.ErrServiceUnavailable) && strings.Contains(err.Error(), "predicates not supported") {
		current, exists, loadErr := kc.LoadSnapshot(ctx, expected.GetCollectionId(), expected.GetId())
		if loadErr != nil {
			return loadErr
		}
		if !exists || !proto.Equal(current, expected) {
			return errors.Mark(merr.WrapErrIoFailedReason("snapshot key %s changed concurrently", key), predicates.ErrNotMet)
		}
		return kc.DropSnapshot(ctx, expected.GetCollectionId(), expected.GetId())
	}
	return err
}

func (kc *Catalog) LoadSnapshot(ctx context.Context, collectionID int64, snapshotID int64) (*datapb.SnapshotInfo, bool, error) {
	if kc == nil || kc.MetaKv == nil {
		return nil, false, merr.WrapErrServiceNotReady(paramtable.GetRole(), paramtable.GetNodeID(), "catalog metaKV is not initialized")
	}
	key := buildSnapshotKey(collectionID, snapshotID)
	value, err := kc.MetaKv.Load(ctx, key)
	if err != nil {
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	snapshot := &datapb.SnapshotInfo{}
	if err := proto.Unmarshal([]byte(value), snapshot); err != nil {
		return nil, false, err
	}
	return snapshot, true, nil
}

func (kc *Catalog) SaveSnapshotWithPayload(ctx context.Context, snapshot *datapb.SnapshotInfo, payload []byte) error {
	infoKey := buildSnapshotKey(snapshot.GetCollectionId(), snapshot.GetId())
	payloadKey := buildSnapshotPayloadKey(snapshot.GetCollectionId(), snapshot.GetId())
	infoBytes, err := marshalSnapshotInfo(snapshot)
	if err != nil {
		return err
	}
	return kc.MetaKv.MultiSaveAndRemove(
		ctx,
		map[string]string{
			infoKey:    string(infoBytes),
			payloadKey: string(payload),
		},
		nil,
		predicates.KeyNotExist(infoKey),
	)
}

func (kc *Catalog) SaveSnapshotCAS(ctx context.Context, expected, updated *datapb.SnapshotInfo) error {
	if kc == nil {
		return merr.WrapErrServiceNotReady(paramtable.GetRole(), paramtable.GetNodeID(), "catalog metaKV is not initialized")
	}
	if kc.MetaKv == nil {
		return kc.SaveSnapshot(ctx, updated)
	}
	infoKey := buildSnapshotKey(updated.GetCollectionId(), updated.GetId())
	expectedBytes, err := marshalSnapshotInfo(expected)
	if err != nil {
		return err
	}
	updatedBytes, err := marshalSnapshotInfo(updated)
	if err != nil {
		return err
	}
	err = kc.MetaKv.MultiSaveAndRemove(
		ctx,
		map[string]string{infoKey: string(updatedBytes)},
		nil,
		predicates.ValueEqual(infoKey, string(expectedBytes)),
	)
	if err != nil && errors.Is(err, merr.ErrServiceUnavailable) && strings.Contains(err.Error(), "predicates not supported") {
		current, exists, loadErr := kc.LoadSnapshot(ctx, expected.GetCollectionId(), expected.GetId())
		if loadErr != nil {
			return loadErr
		}
		if !exists || !proto.Equal(current, expected) {
			return errors.Mark(merr.WrapErrIoFailedReason("snapshot key %s changed concurrently", infoKey), predicates.ErrNotMet)
		}
		return kc.SaveSnapshot(ctx, updated)
	}
	return err
}

func (kc *Catalog) LoadSnapshotPayload(ctx context.Context, collectionID int64, snapshotID int64) ([]byte, bool, error) {
	key := buildSnapshotPayloadKey(collectionID, snapshotID)
	value, err := kc.MetaKv.Load(ctx, key)
	if err != nil {
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return []byte(value), true, nil
}

func (kc *Catalog) WalkSnapshotPayloads(ctx context.Context, fn func(collectionID, snapshotID int64, value []byte) error) error {
	prefix := SnapshotPayloadPrefix + "/"
	// Bound page size by the fixed 1 MiB payload ceiling rather than the dynamic
	// write threshold so lowering smallSnapshotMaxBytes never inflates historical scans.
	pageSize := snapshotPayloadWalkPageSize
	if kc.paginationSize > 0 && pageSize > kc.paginationSize {
		pageSize = kc.paginationSize
	}
	return kc.MetaKv.WalkWithPrefix(ctx, prefix, pageSize, func(key, value []byte) error {
		keyStr := string(key)
		idx := strings.LastIndex(keyStr, prefix)
		if idx < 0 {
			return nil
		}
		parts := strings.Split(keyStr[idx+len(prefix):], "/")
		if len(parts) != 2 {
			return nil
		}
		collectionID, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			return nil
		}
		snapshotID, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil {
			return nil
		}
		return fn(collectionID, snapshotID, value)
	})
}

func (kc *Catalog) DropSnapshotWithPayloadCAS(ctx context.Context, expected *datapb.SnapshotInfo) error {
	infoKey := buildSnapshotKey(expected.GetCollectionId(), expected.GetId())
	payloadKey := buildSnapshotPayloadKey(expected.GetCollectionId(), expected.GetId())
	expectedBytes, err := marshalSnapshotInfo(expected)
	if err != nil {
		return err
	}
	return kc.MetaKv.MultiSaveAndRemove(
		ctx,
		nil,
		[]string{infoKey, payloadKey},
		predicates.ValueEqual(infoKey, string(expectedBytes)),
	)
}

func (kc *Catalog) DropSnapshotWithPayload(ctx context.Context, collectionID int64, snapshotID int64) error {
	return kc.MetaKv.MultiRemove(ctx, []string{
		buildSnapshotKey(collectionID, snapshotID),
		buildSnapshotPayloadKey(collectionID, snapshotID),
	})
}

func (kc *Catalog) DropSnapshotPayload(ctx context.Context, collectionID int64, snapshotID int64) error {
	return kc.MetaKv.Remove(ctx, buildSnapshotPayloadKey(collectionID, snapshotID))
}

func (kc *Catalog) ListSnapshots(ctx context.Context) ([]*datapb.SnapshotInfo, error) {
	snapshots := make([]*datapb.SnapshotInfo, 0)

	applyFn := func(key []byte, value []byte) error {
		snapshot := &datapb.SnapshotInfo{}
		err := proto.Unmarshal(value, snapshot)
		if err != nil {
			return err
		}
		snapshots = append(snapshots, snapshot)
		return nil
	}

	err := kc.MetaKv.WalkWithPrefix(ctx, SnapshotPrefix+"/", kc.paginationSize, applyFn)
	if err != nil {
		return nil, err
	}
	return snapshots, nil
}

func (kc *Catalog) SaveExportSnapshotJob(ctx context.Context, job *datapb.ExportSnapshotJob) error {
	value, err := proto.Marshal(job)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, buildExportSnapshotJobKey(job.GetJobId()), string(value))
}

func (kc *Catalog) ListExportSnapshotJobs(ctx context.Context) ([]*datapb.ExportSnapshotJob, error) {
	jobs := make([]*datapb.ExportSnapshotJob, 0)
	applyFn := func(key []byte, value []byte) error {
		job := &datapb.ExportSnapshotJob{}
		if err := proto.Unmarshal(value, job); err != nil {
			return err
		}
		jobs = append(jobs, job)
		return nil
	}
	if err := kc.MetaKv.WalkWithPrefix(ctx, ExportSnapshotJobPrefix+"/", kc.paginationSize, applyFn); err != nil {
		return nil, err
	}
	return jobs, nil
}

func (kc *Catalog) DropExportSnapshotJob(ctx context.Context, jobID int64) error {
	return kc.MetaKv.Remove(ctx, buildExportSnapshotJobKey(jobID))
}

func exportSnapshotTaskPrefix(jobID int64) string {
	return fmt.Sprintf("%s/export-snapshot-task/%d/", MetaPrefix, jobID)
}

func (kc *Catalog) SaveExportSnapshotTasks(ctx context.Context, jobID int64, job *datapb.ExportSnapshotJob, tasks []*datapb.SnapshotExportCopyTask, removed []int64) error {
	saves := make(map[string]string, len(tasks)+1)
	if job != nil {
		value, err := proto.Marshal(job)
		if err != nil {
			return err
		}
		saves[buildExportSnapshotJobKey(jobID)] = string(value)
	}
	prefix := exportSnapshotTaskPrefix(jobID)
	for _, task := range tasks {
		value, err := proto.Marshal(task)
		if err != nil {
			return err
		}
		saves[prefix+strconv.FormatInt(task.GetTaskId(), 10)] = string(value)
	}
	removals := make([]string, 0, len(removed))
	for _, id := range removed {
		removals = append(removals, prefix+strconv.FormatInt(id, 10))
	}
	return kc.MetaKv.MultiSaveAndRemove(ctx, saves, removals)
}

func (kc *Catalog) ListExportSnapshotTasks(ctx context.Context, jobID int64) ([]*datapb.SnapshotExportCopyTask, error) {
	var tasks []*datapb.SnapshotExportCopyTask
	err := kc.MetaKv.WalkWithPrefix(ctx, exportSnapshotTaskPrefix(jobID), kc.paginationSize, func(key, value []byte) error {
		task := &datapb.SnapshotExportCopyTask{}
		if err := proto.Unmarshal(value, task); err != nil {
			return err
		}
		if !strings.HasSuffix("/"+string(key), "/"+exportSnapshotTaskPrefix(jobID)+strconv.FormatInt(task.GetTaskId(), 10)) {
			return merr.WrapErrDataIntegrityMsg("snapshot export task key does not match its ID")
		}
		tasks = append(tasks, task)
		return nil
	})
	return tasks, err
}

func (kc *Catalog) DropExportSnapshotTasks(ctx context.Context, jobID int64) error {
	return kc.MetaKv.RemoveWithPrefix(ctx, exportSnapshotTaskPrefix(jobID))
}
