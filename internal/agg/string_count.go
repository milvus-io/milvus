package agg

import (
	"hash/maphash"
	"runtime"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Shards are private to a single grouped reduction. A key always goes to the
// same shard, including across successive Merge calls on a stream.
type stringCounts struct {
	shards  []countShard
	seed    maphash.Seed
	nullKey *partialCount // Owned by shard zero. NULL is distinct from "".
	groups  atomic.Int64
}

type partialCount struct {
	value int64
	valid bool
}

// A NULL partial contributes nothing, but the group still exists. Allocate
// a validity map only for keys with no non-NULL contribution so far.
type countShard struct {
	sums  map[string]int64
	nulls map[string]struct{}
}

func (shard *countShard) add(key string, value int64, valid bool) bool {
	before := len(shard.sums)
	if valid {
		shard.sums[key] += value
		if shard.nulls != nil {
			delete(shard.nulls, key)
		}
	} else if _, seen := shard.sums[key]; !seen {
		shard.sums[key] = 0
		if shard.nulls == nil {
			shard.nulls = make(map[string]struct{})
		}
		shard.nulls[key] = struct{}{}
	}
	return len(shard.sums) > before
}

type countColumns struct {
	keys                 []string
	values               []int64
	keyValid, valueValid []bool
	shardIDs             []byte
}

func (reducer *GroupAggReducer) useStringCounts(fields []*schemapb.FieldData) bool {
	return reducer.groupLimit == -1 && len(reducer.groupByFieldIds) == 1 &&
		len(reducer.aggregates) == 1 && reducer.aggregates[0] != nil &&
		reducer.aggregates[0].GetOp() == planpb.AggregateOp_count && stringCountLayout(fields)
}

func stringCountLayout(fields []*schemapb.FieldData) bool {
	return len(fields) == 2 && fields[0].GetType() == schemapb.DataType_VarChar &&
		fields[1].GetType() == schemapb.DataType_Int64
}

func readCountColumns(fields []*schemapb.FieldData) (countColumns, error) {
	if !stringCountLayout(fields) {
		return countColumns{}, merr.WrapErrServiceInternalMsg("expected string group key and int64 count")
	}
	keys := fields[0].GetScalars().GetStringData()
	values := fields[1].GetScalars().GetLongData()
	keyValid := typeutil.GetFieldDataValidData(fields[0])
	valueValid := typeutil.GetFieldDataValidData(fields[1])
	n := len(keys.GetData())
	if keys == nil || values == nil || len(values.GetData()) != n ||
		(len(keyValid) != 0 && len(keyValid) != n) || (len(valueValid) != 0 && len(valueValid) != n) {
		return countColumns{}, merr.WrapErrServiceInternalMsg("inconsistent string key and count columns")
	}
	return countColumns{keys: keys.Data, values: values.Data, keyValid: keyValid, valueValid: valueValid}, nil
}

func (counts *stringCounts) merge(results []*PartialAggregationResult, maxGroups int64) error {
	inputs := make([]countColumns, len(results))
	var total, largest int
	for i, result := range results {
		cols, err := readCountColumns(result.GetFieldDatas())
		if err != nil {
			return err
		}
		inputs[i] = cols
		total += len(cols.keys)
		largest = max(largest, len(cols.keys))
	}
	if current := counts.groups.Load(); current > maxGroups {
		return groupLimitError(current, maxGroups)
	}
	if counts.shards == nil {
		// Keep small merges serial. Bound both per-query fanout and the
		// initial reservation when many partials contain the same keys.
		const minRowsPerWorker = 64 << 10
		workers := min(4, runtime.GOMAXPROCS(0), max(1, total/minRowsPerWorker))
		counts.shards = make([]countShard, workers)
		hint := min(maxGroups, int64(total), 2*int64(largest)) / int64(workers)
		for i := range counts.shards {
			counts.shards[i].sums = make(map[string]int64, hint)
		}
		if workers > 1 {
			counts.seed = maphash.MakeSeed()
		}
	}
	if len(counts.shards) == 1 {
		return counts.mergeShard(0, inputs, maxGroups)
	}
	counts.partition(inputs)
	var merges errgroup.Group
	for id := range counts.shards {
		merges.Go(func() error { return counts.mergeShard(id, inputs, maxGroups) })
	}
	return merges.Wait()
}

// Partition records a routing byte per row without copying the input keys.
// The map in each shard still compares the full key.
func (counts *stringCounts) partition(inputs []countColumns) {
	var routes sync.WaitGroup
	for id := range min(len(counts.shards), len(inputs)) {
		routes.Go(func() {
			for i := id; i < len(inputs); i += len(counts.shards) {
				cols := &inputs[i]
				cols.shardIDs = make([]byte, len(cols.keys))
				for j, key := range cols.keys {
					if len(cols.keyValid) == 0 || cols.keyValid[j] {
						cols.shardIDs[j] = byte(maphash.String(counts.seed, key) % uint64(len(counts.shards)))
					}
				}
			}
		})
	}
	routes.Wait()
}

func (counts *stringCounts) mergeShard(id int, inputs []countColumns, maxGroups int64) error {
	shard := &counts.shards[id]
	for _, cols := range inputs {
		for i, key := range cols.keys {
			if len(cols.shardIDs) != 0 && int(cols.shardIDs[i]) != id {
				continue
			}
			valid := len(cols.valueValid) == 0 || cols.valueValid[i]
			if len(cols.keyValid) != 0 && !cols.keyValid[i] {
				// NULL keys are always routed to shard zero.
				if counts.nullKey == nil {
					if !counts.reserve(maxGroups) {
						return groupLimitError(maxGroups+1, maxGroups)
					}
					counts.nullKey = new(partialCount)
				}
				if valid {
					counts.nullKey.value += cols.values[i]
					counts.nullKey.valid = true
				}
				continue
			}
			if shard.add(key, cols.values[i], valid) && !counts.reserve(maxGroups) {
				delete(shard.sums, key)
				delete(shard.nulls, key)
				return groupLimitError(maxGroups+1, maxGroups)
			}
		}
	}
	return nil
}

// Enforce one quota across all workers and all stream chunks.
func (counts *stringCounts) reserve(limit int64) bool {
	if counts.groups.Add(1) <= limit {
		return true
	}
	counts.groups.Add(-1)
	return false
}

func (counts *stringCounts) result(template []*schemapb.FieldData) []*schemapb.FieldData {
	n := counts.groups.Load()
	fields := typeutil.PrepareResultFieldData(template, n)
	keys := fields[0].GetScalars().GetStringData()
	values := fields[1].GetScalars().GetLongData()
	keys.Data = keys.Data[:n]
	values.Data = values.Data[:n]
	keyValid := make([]bool, n)
	valueValid := make([]bool, n)
	write := func(shard countShard, offset int) {
		for key, value := range shard.sums {
			keys.Data[offset] = key
			values.Data[offset] = value
			_, missing := shard.nulls[key]
			keyValid[offset] = true
			valueValid[offset] = !missing
			offset++
		}
	}
	var done sync.WaitGroup
	offset := 0
	for _, shard := range counts.shards {
		start := offset
		if len(counts.shards) > 1 {
			done.Go(func() { write(shard, start) })
		} else {
			write(shard, start)
		}
		offset += len(shard.sums)
	}
	done.Wait()
	if counts.nullKey != nil {
		values.Data[offset] = counts.nullKey.value
		valueValid[offset] = counts.nullKey.valid
	}
	typeutil.SetFieldDataValidData(fields[0], keyValid)
	typeutil.SetFieldDataValidData(fields[1], valueValid)
	return fields
}
