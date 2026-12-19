package agg

import (
	"context"
	"encoding/binary"
	"math"
	"math/big"
	"slices"
	"sort"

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

// Each source contributes its own CDF. The maximum of a bucket contributes its
// count to L, and the preceding maximum contributes the same count to U.
func readBounds(sources percentileSources) (percentileBounds, error) {
	var b percentileBounds
	counts := make(map[int64]bucketBoundary)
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
			words = words[3:]
			var prev int64
			var recordCount int64
			for j := 0; j < k; j++ {
				v, c := words[0], words[1]
				words = words[2:]
				if c <= 0 || recordCount > n-c {
					return b, merr.WrapErrDataIntegrityMsg("invalid percentile summary")
				}
				recordCount += c
				point := counts[v]
				point.word = v
				point.lower += c
				counts[v] = point
				if j == 0 {
					b.initialUpper += c
				} else {
					point = counts[prev]
					point.upper += c
					counts[prev] = point
				}
				prev = v
			}
			if recordCount != n {
				return b, merr.WrapErrDataIntegrityMsg("invalid percentile summary")
			}
		}
	}
	for _, p := range counts {
		b.points = append(b.points, p)
	}
	sort.Slice(b.points, func(i, j int) bool { return b.points[i].word < b.points[j].word })
	var lower int64
	upper := b.initialUpper
	for i, p := range b.points {
		lower += p.lower
		upper += p.upper
		b.points[i].lower = lower
		b.points[i].upper = upper
	}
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
	t := rankTarget{lo: b.min}
	if p.continuous {
		position := float64(p.p * float64(b.n-1)) //nolint:gocritic // Force rounding before subtracting the integer part.
		lower := math.Floor(position)
		t.k, t.j = int64(lower)+1, int64(math.Ceil(position))+1
		t.fraction = position - lower
	} else {
		t.k = max(int64(1), int64(math.Ceil(p.p*float64(b.n))))
		t.j = t.k
	}
	if t.k > b.initialUpper {
		i := sort.Search(len(b.points), func(i int) bool { return b.points[i].upper >= t.k })
		t.lo = b.points[i].word
	}
	i := sort.Search(len(b.points), func(i int) bool { return b.points[i].lower >= t.j })
	t.hi = b.points[i].word
	t.resolved = p.approximate || t.lo == t.hi
	return t
}

// Candidate requests retain shared endpoints even where two intervals touch.
// Such repeated endpoint values always travel as counts.
func scanTarget(key string, targets []rankTarget) *planpb.PercentileTarget {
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
	return &planpb.PercentileTarget{GroupKey: []byte(key), Edges: edges, CollectAfter: cover}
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

func groupKeys(fields []*schemapb.FieldData, rows int) ([]string, error) {
	keys := make([][]byte, rows)
	for _, f := range fields {
		a, err := NewFieldAccessor(f.Type)
		if err != nil {
			return nil, err
		}
		a.SetVals(f)
		for i, key := range keys {
			if a.IsNullAt(i) {
				keys[i] = append(key, 0)
				continue
			}
			key = append(key, 1)
			var word int64
			switch v := a.ValAt(i).(type) {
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
	result := make([]string, rows)
	for i := range keys {
		result[i] = string(keys[i])
	}
	return result, nil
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

// A nil request finalizes every percentile. Otherwise keep the result slots
// stable so deferred projections can be filled after selecting the page.
func (m *percentileFinalizer) FinalizeBatch(ctx context.Context, r *FinalAggregationResult, keyCount, rows int, rescanPercentile AggregateRescan, requested []int) ([]*schemapb.FieldData, error) {
	fields := make([]*schemapb.FieldData, len(r.fieldDatas)+len(m.percentiles))
	copy(fields, r.fieldDatas)
	values := fields[len(r.fieldDatas):]
	if requested == nil {
		requested = make([]int, len(m.percentiles))
		for i := range requested {
			requested[i] = i
		}
	}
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
	var keys []string
	var scans []*planpb.Aggregate
	for slot, f := range bySlot {
		if len(f.exact) > 0 {
			f.rows = make([]rowTargets, rows)
			if keys == nil {
				keys, err = groupKeys(r.fieldDatas[:keyCount], rows)
				if err != nil {
					return nil, err
				}
			}
		}
		scan := &planpb.PercentileScan{}
		column, ok := r.stateInputs[slot].(percentileColumn)
		if !ok || len(column) != rows {
			return nil, merr.WrapErrDataIntegrityMsg("missing percentile state")
		}
		for row, sources := range column {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			b, err := readBounds(sources)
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
			target.scan = scanTarget(keys[row], target.ranks)
			if target.scan != nil {
				scan.Targets = append(scan.Targets, target.scan)
			}
		}
		if len(scan.Targets) > 0 {
			a := m.percentiles[f.exact[0]].ToPB()
			a.Percentile = scan
			a.MergeRule = independentMerge(planpb.AggregateMergeRule_PERCENTILE, uint32(len(scans)))
			f.candidateSlot = len(scans)
			scans = append(scans, a)
		}
	}
	var candidates *FinalAggregationResult
	indices := map[string]int{}
	if len(scans) > 0 {
		if rescanPercentile == nil {
			return nil, merr.WrapErrServiceInternalMsg("missing QueryView percentile rescan")
		}
		candidates, err = rescanPercentile(ctx, scans)
		if err != nil {
			return nil, err
		}
		n, err := candidates.rowCount()
		if err != nil {
			return nil, err
		}
		ks, err := groupKeys(candidates.fieldDatas[:keyCount], n)
		if err != nil {
			return nil, err
		}
		for i, k := range ks {
			indices[k] = i
		}
	}
	for _, f := range bySlot {
		for row, t := range f.rows {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			var edges []candidateEdge
			if t.scan != nil {
				index, ok := indices[keys[row]]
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
	return fields, nil
}

func (rank rankTarget) value(p *PercentileAggregate, count int64, scan *planpb.PercentileTarget, edges []candidateEdge) (int64, error) {
	if count == 0 {
		return 0, nil
	}
	lo, hi := rank.lo, rank.lo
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
