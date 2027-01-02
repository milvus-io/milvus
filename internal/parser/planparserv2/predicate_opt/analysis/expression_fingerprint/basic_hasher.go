// Package expression_fingerprint provides structural fingerprint infrastructure.
package expression_fingerprint

import (
	"cmp"
	"encoding/binary"
	"hash/maphash"
	"math"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Filters candidates for exact matching; scoped fingerprints require the same hasher.
// Zero is valid, and digests must not be persisted.
type Fingerprint struct {
	// Process-seeded digest, deliberately inaccessible to consumers.
	digest uint64
}

// Orders runtime digests numerically; zero indicates a candidate match, not equivalence.
func (f Fingerprint) Compare(other Fingerprint) int {
	return cmp.Compare(f.digest, other.digest)
}

// OR these bits across a set to reject impossible containment; matches still need exact checks.
func (f Fingerprint) Signature() uint64 {
	return uint64(1)<<(f.digest&63) | uint64(1)<<((f.digest>>6)&63)
}

// Initialized once; mutable hashers remain operation-local.
var processSeed = maphash.MakeSeed()

// Distinguishes scalar encodings independently of their payload bytes.
const (
	uintField byte = iota + 1
	stringField
)

// Streams framed fields without buffering the complete encoding.
type basicHasher struct {
	// Private mutable hasher using the immutable process seed.
	hash maphash.Hash
	// Local collision-injection seam; nil uses the unmodified digest.
	finish func(uint64) uint64
}

// Initializes a zero-value encoder for the selected structural domain.
func (e *basicHasher) init(domain uint64) {
	e.hash.SetSeed(processSeed)
	e.uint64(domain)
}

// Encodes a tagged fixed-width unsigned value in little-endian order.
func (e *basicHasher) uint64(value uint64) {
	var data [9]byte
	data[0] = uintField
	binary.LittleEndian.PutUint64(data[1:], value)
	_, _ = e.hash.Write(data[:])
}

// Encodes a tagged byte length followed by the string without a payload copy.
func (e *basicHasher) string(value string) {
	var header [9]byte
	header[0] = stringField
	binary.LittleEndian.PutUint64(header[1:], uint64(len(value)))
	_, _ = e.hash.Write(header[:])
	_, _ = e.hash.WriteString(value)
}

// Returns the digest of the encoded fields.
func (e *basicHasher) result() Fingerprint {
	digest := e.hash.Sum64()
	if e.finish != nil {
		digest = e.finish(digest)
	}
	return Fingerprint{digest: digest}
}

// Encodes a Boolean discriminator.
func (e *basicHasher) boolean(value bool) {
	if value {
		e.uint64(1)
	} else {
		e.uint64(0)
	}
}

// Includes the complete type, including nested nullability and ordered field names.
func (e *basicHasher) typ(typ *semantics.Type) {
	e.uint64(uint64(typ.Kind()))
	e.boolean(typ.Nullable())
	switch typ.Kind() {
	case semantics.UnionKind:
		digests := make([]uint64, 0, len(typ.Alternatives()))
		for _, alternative := range typ.Alternatives() {
			var nested basicHasher
			nested.init(0)
			nested.typ(alternative)
			digests = append(digests, nested.result().digest)
		}
		slices.Sort(digests)
		e.uint64(uint64(len(digests)))
		for _, digest := range digests {
			e.uint64(digest)
		}

	case schemapb.DataType_VarChar:
		bound, present := typ.MaxBytes()
		e.boolean(present)
		e.uint64(bound)
	case schemapb.DataType_Array:
		element, _ := typ.Element()
		e.typ(element)
	case schemapb.DataType_Struct:
		fields := typ.Fields()
		e.uint64(uint64(len(fields)))
		for _, field := range fields {
			e.string(field.Name)
			e.typ(field.Type)
		}
	}
}

// Encodes ordered literal content using the same stored float bits as Value.Equal.
func (e *basicHasher) value(value *semantics.Value) {
	e.boolean(value.IsNull())
	if value.IsNull() {
		return
	}
	switch value.Type().Kind() {
	case schemapb.DataType_Bool:
		e.boolean(value.Bool())
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64:
		e.uint64(uint64(value.Integer()))
	case schemapb.DataType_Float, schemapb.DataType_Double:
		e.uint64(math.Float64bits(value.Float()))
	case schemapb.DataType_VarChar:
		e.string(value.VarChar())
	case schemapb.DataType_Timestamptz:
		e.uint64(uint64(value.UnixMicros()))
	case schemapb.DataType_Array:
		e.uint64(uint64(value.ElementCount()))
		for i := 0; i < value.ElementCount(); i++ {
			e.value(value.ElementAt(i))
		}
	case schemapb.DataType_Struct:
		fields := value.Fields()
		e.uint64(uint64(len(fields)))
		for _, field := range fields {
			e.value(field)
		}
	}
}
