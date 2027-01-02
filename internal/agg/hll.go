package agg

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/apache/datasketches-go/hll"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Keep the precision and compact HLL_8 format in sync with HllAggregate.cpp.
// 4096 registers give about 1.6% relative standard error after union.
const (
	hllLgK        = 12
	hllMaxCoupons = 3 * (1 << (hllLgK - 3)) / 4 // SET promotes above 75% occupancy.
	hllMaxBytes   = 40 + (1 << hllLgK)          // HLL_8 header and one byte per register.
)

type ApproxCountDistinctAggregate struct {
	fieldID      int64
	originalName string
	inputType    schemapb.DataType
}

func (*ApproxCountDistinctAggregate) Name() string                { return kApproxCountDistinct }
func (a *ApproxCountDistinctAggregate) FieldID() int64            { return a.fieldID }
func (a *ApproxCountDistinctAggregate) OriginalName() string      { return a.originalName }
func (*ApproxCountDistinctAggregate) MinOutputBytesPerRow() int64 { return 1 }
func (a *ApproxCountDistinctAggregate) PhysicalAggregates() []*planpb.Aggregate {
	return []*planpb.Aggregate{{Op: planpb.AggregateOp_hll, FieldId: a.fieldID, InputType: a.inputType}}
}

func (*ApproxCountDistinctAggregate) MergeRules() []*planpb.AggregateMergeRule {
	return []*planpb.AggregateMergeRule{independentMerge(planpb.AggregateMergeRule_HLL_UNION, 0)}
}

func (*ApproxCountDistinctAggregate) Finalize(v BatchView) (*schemapb.FieldData, error) {
	cells := v.column(0).GetScalars().GetArrayData().GetData()
	counts := make([]int64, len(cells))
	var scratch [hllMaxBytes]byte
	// DataSketches estimates LIST and SET from the coupon count alone.
	// Cache the library's rounded result for each nonempty sparse size.
	var estimates [hllMaxCoupons + 1]int64
	for i, cell := range cells {
		words := cell.GetLongData().GetData()
		coupons, ok := checkHLLImage(words, false)
		if !ok {
			return nil, merr.WrapErrDataIntegrityMsg("invalid compact HLL_8 image")
		}
		if coupons == 0 {
			continue
		}
		if coupons > 0 && estimates[coupons] != 0 {
			counts[i] = estimates[coupons]
			continue
		}
		sketch, err := unpackHLL(words, &scratch)
		if err != nil {
			return nil, err
		}
		// HIP depends on update history, which a dense union discards.
		// Use the same register-based estimate for every reduction tree.
		n, err := sketch.GetCompositeEstimate()
		if err != nil || math.IsNaN(n) || n < 0 || n >= math.MaxInt64 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid HLL estimate %v: %v", n, err)
		}
		counts[i] = int64(math.Round(n))
		if coupons > 0 {
			estimates[coupons] = counts[i]
		}
	}
	return genEmptyLongFieldData(schemapb.DataType_Int64, counts), nil
}

func hllOperator(pb *planpb.Aggregate) physicalOperator {
	return physicalOperator{
		resultType: func(t schemapb.DataType) (schemapb.DataType, error) {
			if pb.InputType != t || !isSupportedAggFieldType(kApproxCountDistinct, t) || pb.Percentile != nil || pb.FieldId <= 0 {
				return 0, merr.WrapErrDataIntegrityMsg("invalid HLL plan for field %d", pb.FieldId)
			}
			return schemapb.DataType_Array, nil
		},
		newState: func(schemapb.DataType, bool) (columnState, error) { return new(hllState), nil },
		validate: validateHLL,
	}
}

// The Array<Int64> starts with the compact byte length. All other words
// contain little-endian bytes with zero padding at the end of the last word.
func encodeHLL(data []byte) *schemapb.ScalarField {
	words := make([]int64, 1+(len(data)+7)/8)
	words[0] = int64(len(data))
	for i := 1; i < len(words); i++ {
		if len(data) < 8 {
			var tail [8]byte
			copy(tail[:], data)
			words[i] = int64(binary.LittleEndian.Uint64(tail[:]))
			break
		}
		words[i] = int64(binary.LittleEndian.Uint64(data))
		data = data[8:]
	}
	return &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: words}}}
}

// Validate the packed DataSketches v1 image in place. A single partial may
// be forwarded without merging, so it must be checked before that shortcut.
// DecodePartial checks the payload once. Consumers recheck bounds before unpacking.
// A valid image returns the sparse coupon count, or -1 for dense registers.
func checkHLLImage(words []int64, checkPayload bool) (int, bool) {
	if len(words) < 2 {
		return 0, false
	}
	n := words[0]
	if n < 8 || n > hllMaxBytes || (n+7)/8 != int64(len(words)-1) {
		return 0, false
	}
	if tail := n % 8; tail != 0 && uint64(words[len(words)-1])>>(tail*8) != 0 {
		return 0, false
	}

	// Preamble words, version, family, lgK, lgArr, flags, count, type/mode.
	var h [8]byte
	binary.LittleEndian.PutUint64(h[:], uint64(words[1]))
	if h[1] != 1 || h[2] != 7 || h[3] != hllLgK || h[5]&8 == 0 {
		return 0, false
	}
	switch h[7] {
	case 8: // HLL_8 LIST contains up to seven distinct, nonzero coupons.
		count := int(h[6])
		if h[0] != 2 || count >= 8 || n != 8+4*int64(count) {
			return 0, false
		}
		if !checkPayload {
			return count, true
		}
		var seen [7]uint32
		for i := range count {
			coupon := uint32(uint64(words[2+i/2]) >> (32 * (i % 2)))
			if coupon>>26 == 0 || slices.Contains(seen[:i], coupon) {
				return 0, false
			}
			seen[i] = coupon
		}
		return count, true
	case 9: // HLL_8 SET promotes at 3/4 of K/8 slots (384 coupons for lgK 12).
		if h[0] != 3 || n < 12 || h[4] > hllLgK-3 {
			return 0, false
		}
		count := int64(uint32(words[2]))
		if count < 8 || count*4 > 3<<h[4] || n != 12+4*count {
			return 0, false
		}
		return int(count), !checkPayload || validHLLSet(words[2:], int(count))
	case 10: // HLL_8 stores one six-bit register per byte after a 40-byte header.
		if h[0] != 10 || n != hllMaxBytes {
			return 0, false
		}
		if !checkPayload {
			return -1, true
		}
		zeros := 1 << hllLgK
		for _, w := range words[6:] {
			if uint64(w)&0xc0c0c0c0c0c0c0c0 != 0 {
				return 0, false
			}
			// Each byte is <= 63, so adding 127 sets its high bit exactly
			// for nonzero registers, without carrying into adjacent bytes.
			zeros -= bits.OnesCount64((uint64(w) + 0x7f7f7f7f7f7f7f7f) & 0x8080808080808080)
		}
		// A union may mark curMin and numAtCurMin for rebuild on decode.
		return -1, h[5]&32 != 0 || (h[6] == 0 && uint32(words[5]) == uint32(zeros))
	default:
		return 0, false
	}
}

// A compact SET starts with a 32-bit count, then 32-bit coupons. Each
// coupon has a six-bit rank and a 26-bit hash. At most 384 of 512 slots
// can be occupied, so probing always reaches an empty slot.
func validHLLSet(words []int64, count int) bool {
	var seen [1 << (hllLgK - 3)]uint32
	const mask = len(seen) - 1
	for i := 1; i <= count; i++ {
		coupon := uint32(uint64(words[i/2]) >> (32 * (i % 2)))
		if coupon>>26 == 0 {
			return false
		}
		slot := int(coupon) & mask
		for seen[slot] != 0 {
			if seen[slot] == coupon {
				return false
			}
			slot = (slot + 1) & mask
		}
		seen[slot] = coupon
	}
	return true
}

// decodeHLL returns nil for a validated empty LIST.
// NewHllSketchFromSlice does not retain its input. The caller can reuse
// the same scratch buffer for all cells in this batch.
func decodeHLL(cell *schemapb.ScalarField, scratch *[hllMaxBytes]byte) (hll.HllSketch, error) {
	words := cell.GetLongData().GetData()
	coupons, ok := checkHLLImage(words, false)
	if !ok {
		return nil, merr.WrapErrDataIntegrityMsg("invalid compact HLL_8 image")
	}
	if coupons == 0 {
		return nil, nil
	}
	return unpackHLL(words, scratch)
}

func unpackHLL(words []int64, scratch *[hllMaxBytes]byte) (hll.HllSketch, error) {
	data := scratch[:8*(len(words)-1)]
	for i, w := range words[1:] {
		binary.LittleEndian.PutUint64(data[i*8:], uint64(w))
	}
	sk, err := hll.NewHllSketchFromSlice(data[:words[0]], true)
	if err != nil {
		return nil, merr.WrapErrDataIntegrityMsg("invalid HLL sketch: %v", err)
	}
	return sk, nil
}

func validateHLL(cols []*schemapb.FieldData) error {
	if len(cols) != 1 || cols[0].GetScalars().GetArrayData().GetElementType() != schemapb.DataType_Int64 || slices.Contains(typeutil.GetFieldDataValidData(cols[0]), false) {
		return merr.WrapErrDataIntegrityMsg("expected a non-null Array<Int64> HLL state")
	}
	for _, cell := range cols[0].GetScalars().GetArrayData().GetData() {
		words := cell.GetLongData().GetData()
		if valid := typeutil.GetArrayElementValidData(cell); len(valid) != 0 && (len(valid) != len(words) || slices.Contains(valid, false)) {
			return merr.WrapErrDataIntegrityMsg("expected non-null HLL words")
		}
		if _, ok := checkHLLImage(words, true); !ok {
			return merr.WrapErrDataIntegrityMsg("invalid compact HLL_8 image")
		}
	}
	return nil
}

// A group holds the first nonempty sketch until a second contribution
// requires a union. Both DataSketches types export the same compact format.
type hllAccumulator interface {
	ToCompactSlice() ([]byte, error)
}

type hllState struct{ rows []hllAccumulator }

func (s *hllState) grow(n, capacity int) { s.rows = growSlice(s.rows, n, capacity) }
func (*hllState) update(BatchView) error {
	return merr.WrapErrServiceInternalMsg("approx_count_distinct requires segment partials")
}

func mergeHLL(dst stateWriter, v BatchView) error {
	rows := dst.at(0).(*hllState).rows
	cells := v.column(0).GetScalars().GetArrayData().GetData()
	var scratch [hllMaxBytes]byte
	for i, g := range v.groups {
		sk, err := decodeHLL(cells[v.row(i)], &scratch)
		if err != nil {
			return err
		}
		if sk == nil || sk.IsEmpty() {
			continue
		}
		if rows[g] == nil {
			// The decoder owns its data independently of the borrowed BatchView.
			rows[g] = sk
			continue
		}
		u, ok := rows[g].(hll.Union)
		if !ok {
			u, err = hll.NewUnion(hllLgK)
			if err != nil {
				return merr.WrapErrServiceInternalMsg("create HLL union: %v", err)
			}
			first := rows[g].(hll.HllSketch)
			// Seed with the larger table to avoid growing a small SET or
			// copying it before switching to dense registers.
			if sk.GetUpdatableSerializationBytes() > first.GetUpdatableSerializationBytes() {
				first, sk = sk, first
			}
			if err := u.UpdateSketch(first); err != nil {
				return merr.WrapErrDataIntegrityMsg("merge HLL sketch: %v", err)
			}
			rows[g] = u
		}
		if err := u.UpdateSketch(sk); err != nil {
			return merr.WrapErrDataIntegrityMsg("merge HLL sketch: %v", err)
		}
	}
	return nil
}

func (s *hllState) partial() (*schemapb.FieldData, error) {
	out := newArrayFieldData()
	cells := make([]*schemapb.ScalarField, len(s.rows))
	// Empty cells share one immutable encoding within this output only.
	var empty *schemapb.ScalarField
	for i, acc := range s.rows {
		if acc == nil {
			if empty != nil {
				cells[i] = empty
				continue
			}
			var err error
			acc, err = hll.NewHllSketch(hllLgK, hll.TgtHllTypeHll8)
			if err != nil {
				return nil, merr.WrapErrServiceInternalMsg("create empty HLL: %v", err)
			}
		}
		data, err := acc.ToCompactSlice()
		if err != nil {
			return nil, merr.WrapErrServiceInternalMsg("encode HLL: %v", err)
		}
		cells[i] = encodeHLL(data)
		if s.rows[i] == nil {
			empty = cells[i]
		}
	}
	out.GetScalars().GetArrayData().Data = cells
	return out, nil
}
