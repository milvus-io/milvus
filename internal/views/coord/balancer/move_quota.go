package balancer

import "math"

// moveQuota bounds how much one shard moves in one optional pass. Shards are
// planned one after another, so without a bound the first ones fill a new node
// alone and later passes move the excess back. A node receives at most this
// shard's share of its gap to the mean, and gives up at most this shard's share
// of its surplus. A shard or collection above its own concentration limit gets at
// least the quota that evens it out, or it would spread one segment per pass
// between nodes whose totals are already even. Mandatory placement never uses a
// quota.
type moveQuota struct {
	origin                map[int64]int64 // assignment at the start of the pass
	inLimit, outLimit     map[int64]float64
	movedInto, movedOutOf map[int64]float64
	replacing             bool
	replaced              int64 // node whose whole group this pass moves to an empty node
}

// newMoveQuota takes the immutable assignments of the pass start. It returns nil, meaning unlimited, when the limit is disabled or the
// shard prefers one node: such a shard must move as a whole.
func newMoveQuota(ctx *allocationContext, origin map[int64]int64) *moveQuota {
	if !ctx.config.MoveShareLimitEnabled || ctx.fanout <= 1 || ctx.mean <= 0 {
		return nil
	}
	var size float64
	for _, rows := range ctx.rows {
		size += float64(rows)
	}
	q := &moveQuota{
		origin:  origin,
		inLimit: make(map[int64]float64), outLimit: make(map[int64]float64),
		movedInto: make(map[int64]float64), movedOutOf: make(map[int64]float64),
	}
	share := size / (ctx.mean * float64(len(ctx.nodes)))
	for _, node := range ctx.nodes {
		load := float64(ctx.base[node]) + float64(ctx.rows[node])
		q.inLimit[node] = math.Max(0, ctx.mean-load) * share
		if load > ctx.mean {
			q.outLimit[node] = (load - ctx.mean) * float64(ctx.rows[node]) / load
		}
	}
	q.allowSpread(ctx, nil, ctx.shardLimit, size)
	q.allowSpread(ctx, ctx.collectionBase, ctx.collectionLimit, size)
	return q
}

// allowSpread raises the limits to this shard's share of the skew of the rows it
// is scored with: its own, or those of its collection when base is given. It
// does nothing unless a node exceeds the limit that the score penalizes.
func (q *moveQuota) allowSpread(ctx *allocationContext, base map[int64]int64, limit, size float64) {
	target := limit / (1 + ctx.config.ConcentrationRelativeTolerance)
	var total float64
	exceeded := false
	for _, node := range ctx.nodes {
		rows := float64(base[node] + ctx.rows[node])
		total += rows
		exceeded = exceeded || rows > limit
	}
	if !exceeded || limit <= 0 {
		return
	}
	for _, node := range ctx.nodes {
		rows := float64(base[node] + ctx.rows[node])
		if rows > target {
			q.outLimit[node] = math.Max(q.outLimit[node], (rows-target)*float64(ctx.rows[node])/rows)
		} else {
			q.inLimit[node] = math.Max(q.inLimit[node], (target-rows)*size/total)
		}
	}
}

// take reserves quota for a move and reports whether it fits. Only the net
// displacement of the pass counts: the search can walk a segment through several
// nodes, and an intermediate stop must not consume that node's quota. One segment
// per node always fits, otherwise a segment larger than the share never moves.
func (q *moveQuota) take(ctx *allocationContext, segments []*SegmentDataView, destination int64) bool {
	if q == nil {
		return true
	}
	out, in := make(map[int64]float64), make(map[int64]float64)
	for _, segment := range segments {
		size := float64(segment.LogicalSize)
		origin, current := q.origin[segment.SegmentID], ctx.assignments[segment.SegmentID]
		if current == destination {
			continue
		}
		if current == origin {
			out[origin] += size
		} else {
			in[current] -= size
		}
		if destination == origin {
			out[origin] -= size
		} else {
			in[destination] += size
		}
	}
	fits := func(delta, moved, limit map[int64]float64) bool {
		for node, size := range delta {
			if size > 0 && moved[node]+size > limit[node] && (len(segments) > 1 || moved[node] > 0) {
				return false
			}
		}
		return true
	}
	// Exempt moves count too, or a later hop would credit a node never charged.
	if !q.exempt(ctx, segments, destination) &&
		(!fits(out, q.movedOutOf, q.outLimit) || !fits(in, q.movedInto, q.inLimit)) {
		return false
	}
	for node, size := range out {
		q.movedOutOf[node] += size
	}
	for node, size := range in {
		q.movedInto[node] += size
	}
	return true
}

// exempt reports a move of everything the shard has on one node that only pays
// off when complete, so a partial quota would block it forever: emptying a node
// beyond the preferred fanout, or replacing a node by an empty one when a single
// segment would open an excess node. A pass replaces at most one node.
func (q *moveQuota) exempt(ctx *allocationContext, segments []*SegmentDataView, destination int64) bool {
	source := ctx.assignments[segments[0].SegmentID]
	if source == destination || len(segments) != ctx.counts[source] {
		return false
	}
	for _, segment := range segments {
		if ctx.assignments[segment.SegmentID] != source {
			return false
		}
	}
	if ctx.counts[destination] > 0 {
		return ctx.opened > ctx.fanout
	}
	origin := q.origin[segments[0].SegmentID]
	if ctx.opened < ctx.fanout || (q.replacing && q.replaced != origin) {
		return false
	}
	q.replacing, q.replaced = true, origin
	return true
}
