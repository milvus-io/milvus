package agg

import (
	"context"
	"encoding/binary"
	"math"
	"math/big"
	"slices"
	"sort"

	"github.com/samber/lo"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type (
	bucketBoundary   struct{ word, lower, upper int64 }
	percentileBounds struct {
		n, min, initialUpper int64
		points               []bucketBoundary
	}
)

// A merger is local to one finalization. The next group reuses the previous
// group's boundary storage after its rank targets have been copied out.
type percentileMerger struct {
	runs   [][]int64
	heads  typeutil.IndexedHeap[int]
	points []bucketBoundary
}

func newPercentileMerger() *percentileMerger {
	m := &percentileMerger{}
	m.heads = typeutil.NewIndexedHeap(func(i, j int) bool {
		return m.runs[i][0] < m.runs[j][0]
	}, nil)
	return m
}

func (m *percentileMerger) readBounds(sources percentileSources) (percentileBounds, error) {
	b := percentileBounds{points: m.points[:0]}
	m.runs = m.runs[:0]
	// One source may concatenate several independently sorted segment summaries.
	for _, words := range sources {
		for len(words) > 0 {
			if len(words) < 3 || words[0] <= 0 || words[2] <= 0 || words[2] > int64((len(words)-3)/2) {
				return b, merr.WrapErrDataIntegrityMsg("invalid percentile summary")
			}
			n, minimum, k := words[0], words[1], int(words[2])
			if b.n > math.MaxInt64-n {
				return b, merr.WrapErrDataIntegrityMsg("percentile summary count overflow")
			}
			if b.n == 0 || minimum < b.min {
				b.min = minimum
			}
			b.n += n
			buckets := words[3 : 3+2*k]
			words = words[3+2*k:]
			var recordCount int64
			for i := 0; i < len(buckets); i += 2 {
				c := buckets[i+1]
				if c <= 0 || recordCount > n-c || (i > 0 && buckets[i] < buckets[i-2]) {
					return b, merr.WrapErrDataIntegrityMsg("invalid percentile summary")
				}
				recordCount += c
			}
			if recordCount != n {
				return b, merr.WrapErrDataIntegrityMsg("invalid percentile summary")
			}
			b.initialUpper += buckets[1] - 1
			m.runs = append(m.runs, buckets)
			m.heads.Push(len(m.runs) - 1)
		}
	}

	var lower int64
	upper := b.initialUpper
	for m.heads.Len() > 0 {
		i := m.heads.Peek()
		run := m.runs[i]
		word := run[0]
		// At this maximum L gains the entire bucket. U gains the maximum
		// itself and all but the maximum of the next bucket in this run.
		lower += run[1]
		upper++
		run = run[2:]
		if len(run) == 0 {
			m.heads.Pop()
		} else {
			upper += run[1] - 1
			m.runs[i] = run
			m.heads.Fix(0)
		}
		point := bucketBoundary{word: word, lower: lower, upper: upper}
		if last := len(b.points) - 1; last >= 0 && b.points[last].word == word {
			b.points[last] = point
		} else {
			b.points = append(b.points, point)
		}
	}
	m.points = b.points
	return b, nil
}

type rankTarget struct {
	lo, hi, k, j int64
	fraction     float64
	resolved     bool
}

func (b percentileBounds) target(p *PercentileAggregate) rankTarget {
	if b.n == 0 || p.p == 0 || b.n == 1 {
		return rankTarget{lo: b.min, resolved: true}
	}
	if p.p == 1 {
		return rankTarget{lo: b.points[len(b.points)-1].word, resolved: true}
	}
	var t rankTarget
	if p.continuous {
		position := float64(p.p * float64(b.n-1)) //nolint:gocritic // Force rounding before subtracting the integer part.
		lower := math.Floor(position)
		t.k, t.j = int64(lower)+1, int64(math.Ceil(position))+1
		t.fraction = position - lower
	} else {
		t.k = max(int64(1), int64(math.Ceil(p.p*float64(b.n))))
		t.j = t.k
	}
	t.lo, t.hi = b.floor(t.k), b.ceil(t.j)
	// The summaries determine the value at a rank when its bounds meet.
	t.resolved = p.approximate || (t.lo == b.ceil(t.k) && t.hi == b.floor(t.j))
	return t
}

// floor and ceil are the tightest bounds on the value at a rank.
func (b percentileBounds) floor(rank int64) int64 {
	if rank <= b.initialUpper {
		return b.min
	}
	i := sort.Search(len(b.points), func(i int) bool { return b.points[i].upper >= rank })
	return b.points[i].word
}

func (b percentileBounds) ceil(rank int64) int64 {
	i := sort.Search(len(b.points), func(i int) bool { return b.points[i].lower >= rank })
	return b.points[i].word
}

// Candidate requests retain shared endpoints even where two intervals touch.
// Such repeated endpoint values always travel as counts.
func scanTarget(targets []rankTarget) *planpb.PercentileTarget {
	var edges []int64
	for _, t := range targets {
		if !t.resolved {
			edges = append(edges, t.lo, t.hi)
		}
	}
	if len(edges) == 0 {
		return nil
	}
	slices.Sort(edges)
	edges = slices.Compact(edges)
	delta := make([]int, len(edges))
	for _, t := range targets {
		if !t.resolved {
			a, _ := slices.BinarySearch(edges, t.lo)
			b, _ := slices.BinarySearch(edges, t.hi)
			delta[a]++
			delta[b]--
		}
	}
	cover := make([]bool, len(edges)-1)
	active := 0
	for i := range cover {
		active += delta[i]
		cover[i] = active > 0
	}
	return &planpb.PercentileTarget{Edges: edges, CollectAfter: cover}
}

type candidateEdge struct {
	below, equal int64
	values       []int64
}

func readCandidates(target *planpb.PercentileTarget, sources percentileSources) ([]candidateEdge, error) {
	edges, err := mergeCandidateRecords(len(target.Edges), sources)
	if err != nil {
		return nil, err
	}
	var previous int64
	for i := range edges {
		e := &edges[i]
		e.below += previous
		previous = e.below + e.equal
		slices.Sort(e.values)
	}
	return edges, nil
}

func mergeCandidateRecords(count int, sources percentileSources) ([]candidateEdge, error) {
	edges := make([]candidateEdge, count)
	for _, words := range sources {
		for len(words) > 0 {
			if words[0] != int64(len(edges)) {
				return nil, merr.WrapErrDataIntegrityMsg("invalid percentile endpoint count")
			}
			words = words[1:]
			for i := range edges {
				if len(words) < 3 || words[2] < 0 || words[2] > int64(len(words)-3) {
					return nil, merr.WrapErrDataIntegrityMsg("invalid percentile candidates")
				}
				edge := &edges[i]
				edge.below += words[0]
				edge.equal += words[1]
				size := int(words[2])
				edge.values = append(edge.values, words[3:3+size]...)
				words = words[3+size:]
			}
		}
	}
	return edges, nil
}

func packCandidateRecords(sources percentileSources) ([]int64, error) {
	for _, src := range sources {
		if len(src) > 0 {
			if src[0] < 1 || src[0] > (int64(len(src))-1)/3 {
				return nil, merr.WrapErrDataIntegrityMsg("invalid percentile candidate record")
			}
			edges, err := mergeCandidateRecords(int(src[0]), sources)
			if err != nil {
				return nil, err
			}
			words := []int64{int64(len(edges))}
			for _, e := range edges {
				words = append(words, e.below, e.equal, int64(len(e.values)))
				words = append(words, e.values...)
			}
			return words, nil
		}
	}
	return nil, nil
}

func candidateAt(boundaries []int64, edges []candidateEdge, k int64) (int64, error) {
	i := sort.Search(len(edges), func(i int) bool { return edges[i].below+edges[i].equal >= k })
	if i < len(edges) && k > edges[i].below {
		return boundaries[i], nil
	}
	if i > 0 {
		e := edges[i-1]
		pos := k - e.below - e.equal - 1
		if pos >= 0 && pos < int64(len(e.values)) {
			return e.values[pos], nil
		}
	}
	return 0, merr.WrapErrDataIntegrityMsg("percentile rank %d missing from retained view", k)
}

func floatWord(v float64) int64 {
	if v == 0 {
		return 0
	}
	bits := int64(math.Float64bits(v))
	if bits < 0 {
		bits ^= math.MaxInt64
	}
	return bits
}

func wordFloat(w int64) float64 {
	if w < 0 {
		w ^= math.MaxInt64
	}
	return math.Float64frombits(uint64(w))
}

func numericFloat(t schemapb.DataType, w int64) float64 {
	if t == schemapb.DataType_Float || t == schemapb.DataType_Double {
		return wordFloat(w)
	}
	return float64(w)
}

func interpolateWord(t schemapb.DataType, lo, hi int64, fraction float64) int64 {
	if fraction == 0 || lo == hi {
		if t == schemapb.DataType_Timestamptz {
			return lo
		}
		return floatWord(numericFloat(t, lo))
	}
	var left, right big.Rat
	if t == schemapb.DataType_Float || t == schemapb.DataType_Double {
		left.SetFloat64(wordFloat(lo))
		right.SetFloat64(wordFloat(hi))
	} else {
		left.SetInt64(lo)
		right.SetInt64(hi)
	}
	value := new(big.Rat).Sub(&right, &left)
	value.Mul(value, new(big.Rat).SetFloat64(fraction))
	value.Add(value, &left)
	if t == schemapb.DataType_Timestamptz {
		// Div floors the value after adding half a microsecond, including before the epoch.
		value.Add(value, big.NewRat(1, 2))
		return new(big.Int).Div(value.Num(), value.Denom()).Int64()
	}
	result, _ := value.Float64()
	return floatWord(result)
}

// percentileTargetSize counts one entry of PercentileScan.targets before
// groupKeys copies any strings. Let protobuf size the packed edges and flags.
func percentileTargetSize(target *planpb.PercentileTarget, fields []*schemapb.FieldData, row int) int {
	keySize := 0
	for _, f := range fields {
		keySize++ // validity byte, also present for nulls
		if valid := typeutil.GetFieldDataValidData(f); len(valid) > 0 && !valid[row] {
			continue
		}
		keySize += 8 // numeric word or string length
		if s := f.GetScalars().GetStringData(); s != nil {
			keySize += len(s.Data[row])
		}
	}
	size := proto.Size(target)
	if keySize > 0 {
		size += protowire.SizeTag(1) + protowire.SizeBytes(keySize) // PercentileTarget.group_key
	}
	return protowire.SizeTag(2) + protowire.SizeBytes(size) // PercentileScan.targets
}

// groupKeys encodes the group keys of the given rows. Segcore's
// EncodePercentileGroupKey must build the same bytes.
func groupKeys(fields []*schemapb.FieldData, rows []int) ([][]byte, error) {
	keys := make([][]byte, len(rows))
	for _, f := range fields {
		a, err := NewFieldAccessor(f.Type)
		if err != nil {
			return nil, err
		}
		a.SetVals(f)
		for i, key := range keys {
			if a.IsNullAt(rows[i]) {
				keys[i] = append(key, 0)
				continue
			}
			key = append(key, 1)
			var word int64
			switch v := a.ValAt(rows[i]).(type) {
			case bool:
				if v {
					word = 1
				}
			case int32:
				word = int64(v)
			case int64:
				word = v
			case float32:
				word = floatWord(float64(v))
			case float64:
				word = floatWord(v)
			case string:
				key = binary.LittleEndian.AppendUint64(key, uint64(len(v)))
				keys[i] = append(key, v...)
				continue
			default:
				return nil, merr.WrapErrDataIntegrityMsg("unsupported percentile group type %s", f.Type)
			}
			keys[i] = binary.LittleEndian.AppendUint64(key, uint64(word))
		}
	}
	return keys, nil
}

// Bind the final payload once per projection. Candidate rescans and summary
// results use the same ordered-word encoding.
func percentileWriter(out *schemapb.FieldData, rows int) func(int, int64) {
	s := out.GetScalars()
	switch out.Type {
	case schemapb.DataType_Int64, schemapb.DataType_Timestamptz:
		dst := make([]int64, rows)
		if out.Type == schemapb.DataType_Int64 {
			s.GetLongData().Data = dst
		} else {
			s.GetTimestamptzData().Data = dst
		}
		return func(row int, word int64) { dst[row] = word }
	case schemapb.DataType_Float:
		dst := make([]float32, rows)
		s.GetFloatData().Data = dst
		return func(row int, word int64) { dst[row] = float32(wordFloat(word)) }
	case schemapb.DataType_Double:
		dst := make([]float64, rows)
		s.GetDoubleData().Data = dst
		return func(row int, word int64) { dst[row] = wordFloat(word) }
	default:
		dst := make([]int32, rows)
		s.GetIntData().Data = dst
		return func(row int, word int64) { dst[row] = int32(word) }
	}
}

// Each distinct sort percentile needs one value per group. Other percentiles
// need one value per returned row. Check both phases before any candidate scan.
func checkPercentileCells(groups, sortKeys, pageRows, projections int) error {
	limit := paramtable.Get().CommonCfg.PercentileMaxCells.GetAsInt64()
	if (groups > 0 && int64(sortKeys) > limit/int64(groups)) ||
		(pageRows > 0 && int64(projections) > (limit-int64(groups)*int64(sortKeys))/int64(pageRows)) {
		return merr.WrapErrServiceQuotaExceededMsg("percentile calculation exceeds common.percentile.maxCells (%d)", limit)
	}
	return nil
}

// FinalizeBatch computes the requested percentiles for every row of r. Both
// requested and the returned columns are indexed like m.percentiles. Columns
// that were not requested are nil.
func (m *percentileFinalizer) FinalizeBatch(ctx context.Context, r *FinalAggregationResult, keyCount, rows int, rescanPercentile *AggregateRescan, requested []int) ([]*schemapb.FieldData, error) {
	values := make([]*schemapb.FieldData, len(m.percentiles))
	writers := make([]func(int, int64), len(m.percentiles))
	type rowTargets struct {
		n     int64
		ranks []rankTarget
		scan  *planpb.PercentileTarget
	}
	type fieldTargets struct {
		approximate   []int
		exact         []int
		rows          []rowTargets
		candidateSlot int
	}
	// Ranks on the same field share one summary. Only exact percentiles need
	// to retain rank targets for a potential candidate scan.
	bySlot := make(map[int]*fieldTargets)
	for _, i := range requested {
		p := m.percentiles[i]
		fd, err := genEmptyFieldDataByType(p.outputType())
		if err != nil {
			return nil, err
		}
		fd.FieldName = p.originalName
		writers[i] = percentileWriter(fd, rows)
		typeutil.SetFieldDataValidData(fd, make([]bool, rows))
		values[i] = fd
		slot := m.percentileSlots[i]
		if bySlot[slot] == nil {
			bySlot[slot] = &fieldTargets{}
		}
		f := bySlot[slot]
		if p.approximate {
			f.approximate = append(f.approximate, i)
		} else {
			f.exact = append(f.exact, i)
		}
	}
	var err error
	var scans []*planpb.Aggregate
	var rowsByScan [][]int
	var scanSizes []int
	merger := newPercentileMerger()
	for slot, f := range bySlot {
		if len(f.exact) > 0 {
			f.rows = make([]rowTargets, rows)
		}
		scan := &planpb.PercentileScan{}
		var scanRows []int
		var targetBytes int
		column, ok := r.stateInputs[slot].(percentileColumn)
		if !ok || len(column) != rows {
			return nil, merr.WrapErrDataIntegrityMsg("missing percentile state")
		}
		for row, sources := range column {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			b, err := merger.readBounds(sources)
			if err != nil {
				return nil, err
			}
			for _, pi := range f.approximate {
				p := m.percentiles[pi]
				value, err := b.target(p).value(p, b.n, nil, nil)
				if err != nil {
					return nil, err
				}
				writers[pi](row, value)
				typeutil.GetFieldDataValidData(values[pi])[row] = b.n > 0
			}
			if len(f.exact) == 0 {
				continue
			}
			target := &f.rows[row]
			target.n = b.n
			target.ranks = make([]rankTarget, len(f.exact))
			for i, pi := range f.exact {
				target.ranks[i] = b.target(m.percentiles[pi])
			}
			target.scan = scanTarget(target.ranks)
			if target.scan != nil {
				targetBytes += percentileTargetSize(target.scan, r.fieldDatas[:keyCount], row)
				scan.Targets = append(scan.Targets, target.scan)
				scanRows = append(scanRows, row)
			}
		}
		if len(scan.Targets) > 0 {
			a := m.percentiles[f.exact[0]].ToPB()
			a.MergeRule = independentMerge(planpb.AggregateMergeRule_PERCENTILE, uint32(len(scans)))
			// Aggregate.percentile contains only the repeated targets on a rescan.
			scanSizes = append(scanSizes, proto.Size(a)+protowire.SizeTag(5)+protowire.SizeBytes(targetBytes))
			a.Percentile = scan
			f.candidateSlot = len(scans)
			scans = append(scans, a)
			rowsByScan = append(rowsByScan, scanRows)
		}
	}
	var candidates *FinalAggregationResult
	indices := map[string]int{}
	if len(scans) > 0 {
		if rescanPercentile == nil || rescanPercentile.Run == nil {
			return nil, merr.WrapErrServiceInternalMsg("missing QueryView percentile rescan")
		}
		if rescanPercentile.CheckSize != nil {
			if err := rescanPercentile.CheckSize(scanSizes); err != nil {
				return nil, err
			}
		}
		// Only copy keys after all fields in this request fit the budget.
		for i, scan := range scans {
			keys, err := groupKeys(r.fieldDatas[:keyCount], rowsByScan[i])
			if err != nil {
				return nil, err
			}
			for j, key := range keys {
				scan.Percentile.Targets[j].GroupKey = key
			}
		}
		candidates, err = rescanPercentile.Run(ctx, scans)
		if err != nil {
			return nil, err
		}
		n, err := candidates.rowCount()
		if err != nil {
			return nil, err
		}
		ks, err := groupKeys(candidates.fieldDatas[:keyCount], lo.Range(n))
		if err != nil {
			return nil, err
		}
		for i, k := range ks {
			indices[string(k)] = i
		}
	}
	for _, f := range bySlot {
		for row, t := range f.rows {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			var edges []candidateEdge
			if t.scan != nil {
				index, ok := indices[string(t.scan.GroupKey)]
				if !ok {
					return nil, merr.WrapErrDataIntegrityMsg("missing percentile candidate group")
				}
				column, ok := candidates.stateInputs[f.candidateSlot].(percentileColumn)
				if !ok || index >= len(column) {
					return nil, merr.WrapErrDataIntegrityMsg("missing percentile candidate state")
				}
				sources := column[index]
				edges, err = readCandidates(t.scan, sources)
				if err != nil {
					return nil, err
				}
			}
			for i, rank := range t.ranks {
				pi := f.exact[i]
				p := m.percentiles[pi]
				value, err := rank.value(p, t.n, t.scan, edges)
				if err != nil {
					return nil, err
				}
				writers[pi](row, value)
				typeutil.GetFieldDataValidData(values[pi])[row] = t.n > 0
			}
		}
	}
	return values, nil
}

func (rank rankTarget) value(p *PercentileAggregate, count int64, scan *planpb.PercentileTarget, edges []candidateEdge) (int64, error) {
	if count == 0 {
		return 0, nil
	}
	lo, hi := rank.lo, rank.hi
	if !rank.resolved {
		var err error
		lo, err = candidateAt(scan.Edges, edges, rank.k)
		if err != nil {
			return 0, err
		}
		hi, err = candidateAt(scan.Edges, edges, rank.j)
		if err != nil {
			return 0, err
		}
	}
	if !p.continuous {
		return lo, nil
	}
	return interpolateWord(p.inputType, lo, hi, rank.fraction), nil
}
