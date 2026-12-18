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

package queryclient

import (
	"cmp"
	"context"
	"regexp"
	"strings"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/exprutil"
	routing "github.com/milvus-io/milvus/internal/util/typeutil"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/plan"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (p ReadPurpose) isDML() bool {
	return p == DeleteRead || p == UpsertRead
}

type readSpec struct {
	*ReadRequest
	kind ReadPurpose
}

type boundRead struct {
	*frame.ReadBinding
	collection *CollectionMetadata
}

// Each client plan has one main scan. Pass 2 fills the partition-key
// selection on a private binding before publishing it to any physical node.
// The PK lookup and an iterator's pinned snapshot keep their original scope.
func (b *boundRead) forPlan(ctx context.Context) (*boundRead, plan.OptimizeContext) {
	opt := plan.OptimizeContext{Context: ctx}
	if b.collection != nil && b.collection.Schema.IsPartitionKeyCollection() {
		binding := *b.ReadBinding
		b = &boundRead{ReadBinding: &binding, collection: b.collection}
		opt.PartitionRouter = b
	}
	return b, opt
}

func (c *viewQueryClient) lookupCollection(ctx context.Context, req *ReadRequest) (*CollectionMetadata, error) {
	if c.cfg.MetadataProvider == nil {
		return nil, merr.WrapErrServiceInternalMsg("read requires a metadata provider")
	}
	meta, err := c.cfg.MetadataProvider.ResolveCollection(ctx, req.DBName, req.CollectionName)
	if err == nil && meta == nil {
		return nil, merr.WrapErrServiceUnavailableMsg("collection metadata is not ready for %s", req.CollectionName)
	}
	return meta, err
}

// resolveReadBinding can consume the metadata already read by the readiness
// check. No lookup, timestamp allocation or plan selection is allowed for a
// retained read, even when the upstream scan selected zero shards.
func (c *viewQueryClient) resolveReadBinding(ctx context.Context, req readSpec, meta *CollectionMetadata) (*boundRead, error) {
	t := req.Time
	if (t.BarrierMVCC != 0 && t.MVCC != nil) || (req.Iterator != nil && (t.MVCC != nil || t.BarrierMVCC != 0)) ||
		(req.kind == DeleteRead && (t.MVCC != nil || req.Iterator != nil)) {
		return nil, merr.WrapErrServiceInternalMsg("conflicting fixed read snapshots")
	}
	if t.hasRetainedPlans() {
		r := t.Retained
		if r.Binding == nil || t.BarrierMVCC != 0 || t.MVCC != nil || req.Iterator != nil || req.kind.isDML() {
			return nil, merr.WrapErrServiceInternalMsg("retained plans require their original read binding only")
		}
		b := *r.Binding
		b.RetainedPlans, b.BarrierMVCC, b.MVCC = r.Plans, 0, nil
		return &boundRead{ReadBinding: &b}, nil
	}

	var err error
	if meta == nil {
		meta, err = c.lookupCollection(ctx, req.ReadRequest)
		// The scheduler falls back to the cluster clock if the Strong/default
		// TTL probe fails. The subsequent binding still needs valid metadata.
		if err != nil && c.cfg.MetadataProvider != nil && ctx.Err() == nil && req.needsTTLProbe() {
			if t.BeginTs, err = c.allocTimestamp(ctx); err != nil {
				return nil, err
			}
			meta, err = c.lookupCollection(ctx, req.ReadRequest)
		}
		if err != nil {
			return nil, err
		}
	}
	if req.CollectionID > 0 && req.CollectionID != meta.CollectionID {
		if req.kind.isDML() {
			return nil, merr.WrapErrCollectionNotFound(req.CollectionID)
		}
		return nil, merr.WrapErrParameterInvalidMsg("collection id %d does not match resolved collection %d", req.CollectionID, meta.CollectionID)
	}

	b := &frame.ReadBinding{
		DBName:                 cmp.Or(meta.DBName, req.DBName),
		ResolvedCollectionName: cmp.Or(meta.CollectionName, meta.Schema.GetName(), req.CollectionName),
		CollectionID:           meta.CollectionID,
		VChannels:              meta.VChannels,
		ReadSchema:             meta.Schema.CollectionSchema,
		ConsistencyLevel:       t.Level,
		IsIterator:             req.Iterator != nil,
	}
	if t.UseDefaultConsistency {
		b.ConsistencyLevel = meta.ConsistencyLevel
	}
	read := &boundRead{ReadBinding: b, collection: meta}
	if err := read.resolvePartitionNames(req); err != nil {
		return nil, err
	}
	if err := c.bindTime(ctx, read, req.kind, t); err != nil {
		return nil, err
	}
	return read, nil
}

func (t TimeSpec) hasRetainedPlans() bool {
	return t.Retained != nil && t.Retained.Plans != nil
}

func (r readSpec) needsTTLProbe() bool {
	t := r.Time
	return r.kind != DeleteRead && r.Iterator == nil && t.BeginTs == 0 && t.BarrierMVCC == 0 && t.MVCC == nil &&
		(t.UseDefaultConsistency || (t.Level == commonpb.ConsistencyLevel_Strong && t.GuaranteeTimestamp == 0))
}

func (b *boundRead) resolvePartitionNames(req readSpec) error {
	meta := b.collection
	if !meta.Schema.IsPartitionKeyCollection() {
		if req.kind.isDML() {
			// DML addresses a single partition by name, even when legacy
			// regular expression matching is enabled for DQL.
			if len(req.PartitionNames) == 0 {
				return nil
			}
			if len(req.PartitionNames) != 1 {
				return merr.WrapErrParameterInvalidMsg("a DML read can specify only one partition")
			}
			name := req.PartitionNames[0]
			id, ok := meta.PartitionIDs[name]
			if !ok {
				return merr.WrapErrAsInputError(merr.WrapErrPartitionNotFound(name))
			}
			b.PartitionIDs = []int64{id}
			return nil
		}
		if paramtable.Get().ProxyCfg.MustUsePartitionKey.GetAsBool() {
			return merr.WrapErrParameterInvalidMsg("must use partition key because the mustUsePartitionKey config is true")
		}
		var err error
		b.PartitionIDs, err = meta.partitionIDs(req.PartitionNames, paramtable.Get().ProxyCfg.PartitionNameRegexp.GetAsBool())
		return err
	}
	if len(req.PartitionNames) != 0 {
		return merr.WrapErrParameterInvalidMsg("not support manually specifying the partition names if partition key mode is used")
	}
	return nil
}

// Route consumes the predicates already parsed against this schema. Hybrid
// sub-requests retain their individual routes alongside the union.
func (b *boundRead) Route(_ context.Context, node plan.LogicalNode) ([]int64, [][]int64, error) {
	meta := b.collection
	var predicates []*planpb.Expr
	var isolated, hybrid bool
	switch scan := node.(type) {
	case *plan.LogicalVectorScan:
		predicates, isolated, hybrid = scan.Predicates, meta.PartitionKeyIsolation, scan.IsAdvanced
	case *plan.LogicalScalarScan:
		predicates = scan.Predicates
	}
	if isolated && len(predicates) == 0 {
		return nil, nil, exprutil.ValidatePartitionKeyIsolation(nil)
	}
	field, err := meta.Schema.SchemaHelper.GetPartitionKeyField()
	if err != nil {
		return nil, nil, err
	}
	all := typeutil.NewUniqueSet()
	var paths [][]int64
	for _, predicate := range predicates {
		if isolated {
			if err := exprutil.ValidatePartitionKeyIsolation(predicate); err != nil {
				return nil, nil, err
			}
		}
		names, err := routing.HashKey2Partitions(field, exprutil.ParseKeys(predicate, exprutil.PartitionKey), meta.IndexedPartitionNames)
		if err != nil {
			return nil, nil, ToMilvusError(err)
		}
		ids, err := meta.partitionIDs(names, false)
		if err != nil {
			return nil, nil, err
		}
		if hybrid {
			paths = append(paths, ids)
		}
		all.Insert(ids...)
	}
	b.PartitionIDs = all.Collect()
	return b.PartitionIDs, paths, nil
}

func (m *CollectionMetadata) partitionIDs(names []string, useRegexp bool) ([]int64, error) {
	if len(names) == 0 {
		return nil, nil
	}
	ids := typeutil.NewUniqueSet()
	for _, name := range names {
		tag := strings.TrimSpace(name)
		if tag == "" || len(tag) > paramtable.Get().ProxyCfg.MaxNameLength.GetAsInt() {
			return nil, merr.WrapErrParameterInvalidMsg("invalid partition: %s", name)
		}
		var found bool
		if useRegexp {
			re, err := regexp.Compile("^" + name + "$")
			if err != nil {
				return nil, merr.WrapErrParameterInvalidMsg("invalid partition: %s", name)
			}
			for partition, id := range m.PartitionIDs {
				if re.MatchString(partition) {
					ids.Insert(id)
					found = true
				}
			}
		} else if id, ok := m.PartitionIDs[name]; ok {
			ids.Insert(id)
			found = true
		}
		if !found {
			return nil, merr.WrapErrParameterInvalidMsg("partition name %s not found", name)
		}
	}
	return ids.Collect(), nil
}

func (c *viewQueryClient) allocTimestamp(ctx context.Context) (uint64, error) {
	if c.cfg.TSOProvider == nil {
		return 0, merr.WrapErrServiceInternalMsg("read requires a timestamp provider")
	}
	return c.cfg.TSOProvider.AllocTimestamp(ctx)
}

// bindTime separates the worker guarantee from the WAL sampling contract.
// Only a first iterator page or a Strong read needing a TTL clock requires
// TSO for an ordinary DQL request. Delete obtains a fresh barrier per read.
func (c *viewQueryClient) bindTime(ctx context.Context, b *boundRead, kind ReadPurpose, t TimeSpec) error {
	if kind == DeleteRead {
		barrier := t.BarrierMVCC
		if barrier == 0 {
			var err error
			if barrier, err = c.allocTimestamp(ctx); err != nil {
				return err
			}
		}
		b.BeginTs, b.BarrierMVCC = barrier, barrier
		b.GuaranteeTimestamp = normalizedGuarantee(barrier, barrier, b.ConsistencyLevel, true)
		return nil
	}

	ttl := b.collection.CollectionTTL
	props := b.ReadSchema.GetProperties()
	if ttl == 0 {
		// Mirror the metadata cache: missing, invalid and nonpositive TTLs
		// disable collection expiry.
		d, _ := common.GetCollectionTTL(props)
		ttl = max(0, d)
	}
	begin, err := c.beginTimestamp(ctx, b, t, ttl)
	if err != nil {
		return err
	}
	b.BeginTs = begin
	switch {
	case t.MVCC != nil:
		b.MVCC = t.MVCC
		b.GuaranteeTimestamp = begin
	case t.BarrierMVCC != 0 || b.IsIterator:
		b.BarrierMVCC, b.GuaranteeTimestamp = begin, begin
		if b.IsIterator && t.GuaranteeTimestamp == 0 {
			b.SessionTs = begin
		}
	default:
		guarantee := normalizedGuarantee(t.GuaranteeTimestamp, begin, b.ConsistencyLevel, t.UseDefaultConsistency)
		b.GuaranteeTimestamp = max(guarantee, b.collection.UpdateTimestamp)
		if b.ConsistencyLevel == commonpb.ConsistencyLevel_Customized {
			b.BarrierMVCC = b.GuaranteeTimestamp
		}
	}
	ms, _ := tsoutil.ParseHybridTs(b.GuaranteeTimestamp)
	b.EntityTTLPhysicalTime = uint64(ms * 1000)
	if ttl > 0 {
		b.CollectionTTLTimestamps = tsoutil.ComposeTSByTime(tsoutil.PhysicalTime(begin).Add(-ttl))
		if b.CollectionTTLTimestamps > begin {
			return merr.WrapErrServiceInternalMsg("ttl timestamp overflow, base timestamp: %d, ttl duration %v", begin, ttl)
		}
	}
	return nil
}

func (c *viewQueryClient) beginTimestamp(ctx context.Context, b *boundRead, t TimeSpec, ttl time.Duration) (uint64, error) {
	switch {
	case t.MVCC != nil:
		// Use the channel snapshot for TTL only. The WAL receives both
		// original frontiers without collapsing them to a scalar barrier.
		return max(t.MVCC.GetGrowingTimetick(), t.MVCC.GetTransformingTimetick()), nil
	case t.BarrierMVCC != 0:
		return t.BarrierMVCC, nil
	case b.IsIterator && t.GuaranteeTimestamp != 0:
		return t.GuaranteeTimestamp, nil
	case t.BeginTs != 0:
		return t.BeginTs, nil
	case b.IsIterator:
		return c.allocTimestamp(ctx)
	}
	if b.ConsistencyLevel == commonpb.ConsistencyLevel_Strong && (t.UseDefaultConsistency || t.GuaranteeTimestamp == 0) {
		field, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(common.CollectionTTLFieldKey, b.ReadSchema.GetProperties())
		if ttl > 0 || field != "" {
			return c.allocTimestamp(ctx)
		}
	}
	return tsoutil.ComposeTSByTime(time.Now()), nil
}

func normalizedGuarantee(ts, begin uint64, level commonpb.ConsistencyLevel, useDefault bool) uint64 {
	// Older callers omitted consistency (wire zero == Strong) and sent 2
	// for bounded reads or an explicit timestamp for a session read.
	if level == commonpb.ConsistencyLevel_Strong && !useDefault && ts != 0 {
		if ts != 2 {
			return ts
		}
		level = commonpb.ConsistencyLevel_Bounded
	}
	switch level {
	case commonpb.ConsistencyLevel_Strong:
		return begin
	case commonpb.ConsistencyLevel_Bounded:
		grace := paramtable.Get().CommonCfg.GracefulTime.GetAsDuration(time.Millisecond)
		return tsoutil.AddPhysicalDurationOnTs(begin, -grace)
	case commonpb.ConsistencyLevel_Eventually:
		return 1
	default:
		return ts
	}
}
