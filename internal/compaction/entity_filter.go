package compaction

import (
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type EntityFilter interface {
	Filtered(pk any, ts typeutil.Timestamp, expirationTimeMicros int64) bool

	GetExpiredCount() int
	GetDeletedCount() int
	GetDeltalogDeleteCount() int
	GetMissingDeleteCount() int
}

type EntityFilterOption func(*EntityFilterImpl)

// WithDisableTTLFilter disables both relative collection TTL (ttl) and
// schema-field TTL (expirationTimeMicros) filtering while keeping deltalog
// delete filtering active.
func WithDisableTTLFilter(disable bool) EntityFilterOption {
	return func(f *EntityFilterImpl) {
		f.disableTTLFilter = disable
	}
}

func NewEntityFilter(deletedPkTs map[interface{}]typeutil.Timestamp, ttl int64, currTime time.Time, commitTs typeutil.Timestamp, opts ...EntityFilterOption) EntityFilter {
	return newEntityFilter(deletedPkTs, ttl, currTime, commitTs, opts...)
}

type EntityFilterImpl struct {
	deletedPkTs map[interface{}]typeutil.Timestamp // pk2ts
	ttl         int64                              // nanoseconds
	currentTime time.Time
	// commitTs is SegmentInfo.commit_timestamp for import/CDC segments.
	// When non-zero, row timestamps in binlogs are stale (they predate the
	// actual write time). isEntityExpired and isEntityDeleted both use
	// max(row_ts, commitTs) so that no row is prematurely expired and no
	// pre-commit delete is applied.
	commitTs         typeutil.Timestamp
	disableTTLFilter bool

	expiredCount int
	deletedCount int
}

func newEntityFilter(deletedPkTs map[interface{}]typeutil.Timestamp, ttl int64, currTime time.Time, commitTs typeutil.Timestamp, opts ...EntityFilterOption) *EntityFilterImpl {
	if deletedPkTs == nil {
		deletedPkTs = make(map[interface{}]typeutil.Timestamp)
	}
	f := &EntityFilterImpl{
		deletedPkTs: deletedPkTs,
		ttl:         ttl,
		currentTime: currTime,
		commitTs:    commitTs,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(f)
		}
	}
	return f
}

func (filter *EntityFilterImpl) Filtered(pk any, ts typeutil.Timestamp, expirationTimeMicros int64) bool {
	if filter.isEntityDeleted(pk, ts) {
		filter.deletedCount++
		return true
	}
	if filter.disableTTLFilter {
		return false
	}

	// Filtering expired entity
	if filter.isEntityExpired(ts) {
		filter.expiredCount++
		return true
	}

	if filter.isEntityExpiredByTTLField(expirationTimeMicros) {
		filter.expiredCount++
		return true
	}
	return false
}

func (filter *EntityFilterImpl) GetExpiredCount() int {
	return filter.expiredCount
}

func (filter *EntityFilterImpl) GetDeletedCount() int {
	return filter.deletedCount
}

func (filter *EntityFilterImpl) GetDeltalogDeleteCount() int {
	return len(filter.deletedPkTs)
}

func (filter *EntityFilterImpl) GetMissingDeleteCount() int {
	diff := filter.GetDeltalogDeleteCount() - filter.GetDeletedCount()
	if diff <= 0 {
		diff = 0
	}
	return diff
}

func (filter *EntityFilterImpl) isEntityDeleted(pk interface{}, pkTs typeutil.Timestamp) bool {
	if deleteTs, ok := filter.deletedPkTs[pk]; ok {
		// For import/CDC segments the binlog row_ts predates the actual commit time.
		// A delete with del_ts < commit_ts must NOT take effect (the row did not exist
		// at that time), so compare against the same effective ts that visibility and
		// expiry use. Strict < is preserved so upserts (insert_ts == delete_ts) still
		// keep the inserted row.
		effectiveTs := tsoutil.EffectiveTimestamp(pkTs, filter.commitTs)
		if effectiveTs < deleteTs {
			return true
		}
	}
	return false
}

func (filter *EntityFilterImpl) isEntityExpired(entityTs typeutil.Timestamp) bool {
	// entity expire is not enabled if duration <= 0
	if filter.ttl <= 0 {
		return false
	}

	// For import/CDC segments, row timestamps in binlogs may predate the actual
	// commit time.  Use whichever is larger so a row is never marked expired
	// due to an outdated timestamp alone.
	entityTime, _ := tsoutil.ParseTS(tsoutil.EffectiveTimestamp(entityTs, filter.commitTs))

	// this dur can represents 292 million years before or after 1970, enough for milvus
	// ttl calculation
	dur := filter.currentTime.UnixMilli() - entityTime.UnixMilli()

	// filter.ttl is nanoseconds
	return filter.ttl/int64(time.Millisecond) <= dur
}

func (filter *EntityFilterImpl) isEntityExpiredByTTLField(expirationTimeMicros int64) bool {
	// entity expire is not enabled if expirationTimeMicros < 0
	if expirationTimeMicros < 0 {
		return false
	}

	// entityExpireTs is microseconds
	return filter.currentTime.UnixMicro() >= expirationTimeMicros
}
