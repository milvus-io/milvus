package sqscheduler

import (
	"bytes"
	"hash/maphash"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

var signatureSeed = maphash.MakeSeed()

type nqScanFields struct {
	filterOnly, exprCache                      bool
	consistencyLevel                           commonpb.ConsistencyLevel // a growing text index may lag at some levels
	mvcc, collectionTTLCutoff, entityTTLTimeUs uint64
}

type nqSignature struct {
	fields nqScanFields
	plan   []byte
	hash   uint64
}

// Partition and segment selection have already been applied to each member's pinned reads.
func makeNQSignature(req *querypb.SearchRequest, schema *schemapb.CollectionSchema) *nqSignature {
	q := req.GetReq()
	fields := nqScanFields{
		filterOnly:          req.GetFilterOnly(),
		exprCache:           req.GetEnableExprCache(),
		consistencyLevel:    q.GetConsistencyLevel(),
		mvcc:                q.GetMvccTimestamp(),
		collectionTTLCutoff: q.GetCollectionTtlTimestamps(),
	}
	// AsyncSearch uses the physical part of MVCC when no entity TTL time was supplied.
	if _, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(common.CollectionTTLFieldKey, schema.GetProperties()); ok {
		fields.entityTTLTimeUs = q.GetEntityTtlPhysicalTime()
		if fields.entityTTLTimeUs == 0 {
			fields.entityTTLTimeUs = uint64(tsoutil.PhysicalTime(fields.mvcc).UnixMicro())
		}
	}
	plan := q.GetSerializedExprPlan()
	var h maphash.Hash
	h.SetSeed(signatureSeed)
	maphash.WriteComparable(&h, fields)
	h.Write(plan)
	return &nqSignature{fields: fields, plan: plan, hash: h.Sum64()}
}

func (s *nqSignature) equal(other *nqSignature) bool {
	return s.fields == other.fields && bytes.Equal(s.plan, other.plan)
}
