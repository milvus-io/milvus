package queryclient

import (
	"time"

	"github.com/milvus-io/milvus/internal/views/queryclient/routing"
	"github.com/milvus-io/milvus/internal/views/qviews"
)

// The caller owns these sets and may merge picker and breaker exclusions.
type retryExclusions struct {
	nodes         map[int64]struct{}
	views         map[qviews.QueryViewKey]struct{}
	nextExpiry    time.Time
	pickerChanged <-chan struct{}
	version       uint64
}

func (a *retryExclusions) includeExpiry(until time.Time) {
	if !until.IsZero() && (a.nextExpiry.IsZero() || until.Before(a.nextExpiry)) {
		a.nextExpiry = until
	}
}

func (r *QueryRetryContext) snapshotExclusions(vchannel string, asOf time.Time) retryExclusions {
	snapshot := retryExclusions{nodes: make(map[int64]struct{}), views: make(map[qviews.QueryViewKey]struct{})}
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, record := range r.failedNodes {
		if record.Expired(asOf) {
			delete(r.failedNodes, id)
			r.version++
			continue
		}
		snapshot.nodes[id] = struct{}{}
		snapshot.includeExpiry(record.Until)
		if snapshot.pickerChanged == nil {
			snapshot.pickerChanged = record.Changed
		}
	}
	for key, until := range r.failedViews {
		if !until.After(asOf) {
			delete(r.failedViews, key)
		} else if key.ShardID.VChannel == vchannel {
			snapshot.includeExpiry(until)
			snapshot.views[key] = struct{}{}
		}
	}
	snapshot.version = r.version
	return snapshot
}

func (r *QueryRetryContext) changedSince(version uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return version != r.version
}

func (r *QueryRetryContext) recordWorkerFailure(vchannel string, nodeID int64, observation *dispatchObservation, transientQN bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.workerAttributedFailure = true
	if !transientQN || observation == nil {
		return
	}
	key := logicalShard{observation.collectionID, vchannel}
	budget := r.shards[key]
	if budget.transient == nil {
		budget.transient = &transientRetry{changed: observation.pickerChanged}
	}
	if observation.hasDifferentReplica {
		budget.transient.avoid = append(budget.transient.avoid, nodeID)
	}
	r.shards[key] = budget
}

func (r *QueryRetryContext) rememberView(key qviews.QueryViewKey, until time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failedViews[key] = until
}

func (r *QueryRetryContext) excludeNode(id int64, record routing.LocalNodeExclusion) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if record.Expired(now) {
		return
	}
	if existing, ok := r.failedNodes[id]; ok && !existing.Expired(now) {
		// A picker miss cannot weaken a confirmed removal or renew its TTL.
		if !existing.Until.IsZero() || existing == record {
			return
		}
	}
	r.failedNodes[id] = record
	r.version++
}
