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

package metastore

import (
	"fmt"
	"path"
	"reflect"
	"slices"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// LayoutComponent is the layout segment that one coordinate component fills.
const LayoutComponent = "{}"

// ModelType describes one record type of the generic catalog: its place in
// the key tree, and how a value of it is identified and encoded. Values are
// the type's existing Go structs (for example *model.SegmentChangeGroup);
// they carry nothing for the catalog.
//
// Layout is the "/"-separated path of a record below the catalog namespace.
// Each segment is a literal or LayoutComponent ("{}"), which one coordinate
// component fills, outermost first; Depth is the number of components. A
// layout without components is a singleton. A prefix is the first k < Depth
// components; selecting a later component without an earlier one is not a
// prefix: list the common prefix and narrow it with ListOptions.Filter.
//
// Each type declares one registered *ModelType (see RegisterModelType) and
// names itself by it in catalog calls.
type ModelType struct {
	// Layout is the record's path below the catalog namespace, such as
	// "datacoord-meta/segment-change-group/{}/{}" or
	// "streamingnode-meta/wal/{}/consume-checkpoint". It starts with a
	// literal and has no leading or trailing "/".
	Layout string
	// GoType is the Go type of the values, for example
	// reflect.TypeOf((*model.SegmentChangeGroup)(nil)). The catalog finds the
	// ModelType of a value written in an UpdateAction by it.
	GoType reflect.Type
	// Coordinate returns the coordinate of v, a non-nil value of GoType. It
	// reads only the identity fields, so it costs no encoding.
	Coordinate func(v any) []string
	// Marshal encodes v, a non-nil value of GoType. With Coordinate it is
	// the encoding of a record: Coordinate gives its key, Marshal its value.
	Marshal func(v any) ([]byte, error)
	// Unmarshal decodes a record into a new value of GoType: value is the
	// stored value and coordinate the components of its key, so a type whose
	// value does not carry its identity takes it from coordinate. The
	// catalog checks that the decoded value's coordinate matches the key
	// when CheckCoordinate is set.
	Unmarshal func(coordinate []string, value []byte) (any, error)
	// CheckCoordinate makes a decoded record whose value disagrees with its
	// key fail closed (merr.ErrDataIntegrity). The types migrated from typed
	// catalog methods, which loaded every record as stored, leave it unset,
	// so records written by older versions still load.
	CheckCoordinate bool
	// SkipUndecodable makes List log and skip a record that does not
	// decode, or a malformed key under the type's directory, instead of
	// failing the list, for a type whose loss of one record must not block
	// startup. Get and Watch still fail on it.
	SkipUndecodable bool
	// SkipMalformedKeys makes List log and skip a key under the type's
	// directory that is not a record of it, while a record that does not
	// decode still fails the list, for a type whose typed list did so.
	SkipMalformedKeys bool
	// SlashInLastComponent makes a key with more components than the
	// layout a record whose last coordinate component is the rest of the
	// key, for a type whose layout ends with a component and whose older
	// versions wrote names holding "/". Writes still reject such names.
	SlashInLastComponent bool

	// Set by RegisterModelType.
	segments []string
	depth    int
}

// Depth returns the number of coordinate components of a record.
func (t *ModelType) Depth() int {
	return t.depth
}

// Root returns the literal directory before the first coordinate
// component, or the whole layout of a singleton.
func (t *ModelType) Root() string {
	i := slices.Index(t.segments, LayoutComponent)
	if i < 0 {
		return t.Layout
	}
	return path.Join(t.segments[:i]...)
}

// The registry is written only by RegisterModelType, from package variable
// initializers, and read-only afterwards.
var modelTypesByGoType = map[reflect.Type]*ModelType{}

// RegisterModelType adds t to the registry and returns the registered type,
// the handle catalog calls take. Call it from a package variable
// initializer. It panics on an incomplete type, a malformed layout, a Go
// type registered twice, or a layout that overlaps a registered one.
func RegisterModelType(t ModelType) *ModelType {
	if t.GoType == nil || t.Coordinate == nil || t.Marshal == nil || t.Unmarshal == nil {
		panic(fmt.Sprintf("metastore: model type %q is incomplete", t.Layout))
	}
	segments := parseLayout(t.Layout)
	t.segments = segments
	t.depth = 0
	for _, s := range segments {
		if s == LayoutComponent {
			t.depth++
		}
	}
	if modelTypesByGoType[t.GoType] != nil {
		panic(fmt.Sprintf("metastore: Go type %v is registered twice", t.GoType))
	}
	for _, other := range modelTypesByGoType {
		if layoutsOverlap(segments, other.segments) {
			panic(fmt.Sprintf("metastore: model type layout %q overlaps layout %q", t.Layout, other.Layout))
		}
	}
	checkModelType(t)
	registered := &t
	modelTypesByGoType[t.GoType] = registered
	return registered
}

// parseLayout splits a layout into its segments and panics on a malformed
// one, as RegisterModelType does on every registration error.
func parseLayout(layout string) []string {
	if layout == "" || strings.HasPrefix(layout, "/") || strings.HasSuffix(layout, "/") {
		panic(fmt.Sprintf("metastore: model type layout %q is malformed", layout))
	}
	segments := strings.Split(layout, "/")
	for i, s := range segments {
		switch {
		case s == LayoutComponent && i > 0:
		case s == "" || s == "." || s == ".." || strings.ContainsAny(s, "{}"):
			panic(fmt.Sprintf("metastore: model type layout %q has a malformed segment %q", layout, s))
		}
	}
	return segments
}

// layoutsOverlap reports whether a key of one layout can equal a key of the
// other, or be a directory of one: no literal of one differs from the
// other's literal at the same depth.
func layoutsOverlap(a, b []string) bool {
	for i := range min(len(a), len(b)) {
		if a[i] != LayoutComponent && b[i] != LayoutComponent && a[i] != b[i] {
			return false
		}
	}
	return true
}

// checkModelType runs t's functions on an empty value of GoType, so a
// GoType the functions do not assert, or a coordinate of the wrong depth,
// panics at registration instead of at the first write.
func checkModelType(t ModelType) {
	if t.GoType.Kind() != reflect.Pointer {
		panic(fmt.Sprintf("metastore: model type %q Go type %v is not a pointer", t.Layout, t.GoType))
	}
	defer func() {
		if r := recover(); r != nil {
			panic(fmt.Sprintf("metastore: model type %q does not handle its Go type %v: %v", t.Layout, t.GoType, r))
		}
	}()
	empty := reflect.New(t.GoType.Elem()).Interface()
	if coord := t.Coordinate(empty); len(coord) != t.depth {
		panic(fmt.Sprintf("coordinate %q has %d components, want %d", coord, len(coord), t.depth))
	}
	_, _ = t.Marshal(empty)
}

// Registered reports whether t is a type RegisterModelType returned.
func (t *ModelType) Registered() bool {
	return t != nil && modelTypesByGoType[t.GoType] == t
}

// ModelTypeOf returns the registered type of value v's Go type.
func ModelTypeOf(v any) (*ModelType, bool) {
	t, ok := modelTypesByGoType[reflect.TypeOf(v)]
	return t, ok
}

// RecordKey returns the key of the record of t at coordinate, which has
// Depth components, none empty, ".", ".." or containing "/".
func (t *ModelType) RecordKey(coordinate []string) (string, error) {
	if len(coordinate) != t.depth {
		return "", merr.WrapErrServiceInternalMsg("catalog: %s coordinate %q has %d components, want %d",
			t.Layout, coordinate, len(coordinate), t.depth)
	}
	return t.render(coordinate)
}

// PrefixKey returns the key prefix, ending with "/", of the records of t
// under prefix, the first len(prefix) < Depth components: the layout up to
// the next component, with the literals before it.
func (t *ModelType) PrefixKey(prefix []string) (string, error) {
	if len(prefix) >= t.depth {
		return "", merr.WrapErrServiceInternalMsg("catalog: %s prefix %q has %d components, want fewer than %d; use Get for a record",
			t.Layout, prefix, len(prefix), t.depth)
	}
	key, err := t.render(prefix)
	if err != nil {
		return "", err
	}
	return key + "/", nil
}

// render fills the components of t's layout with parts, up to the component
// after the last part, and joins the segments.
func (t *ModelType) render(parts []string) (string, error) {
	for _, part := range parts {
		if part == "" || part == "." || part == ".." || strings.Contains(part, "/") {
			return "", merr.WrapErrServiceInternalMsg("catalog: %s coordinate %q has a malformed component %q",
				t.Layout, parts, part)
		}
	}
	out := make([]string, 0, len(t.segments))
	next := 0
	for _, s := range t.segments {
		if s != LayoutComponent {
			out = append(out, s)
			continue
		}
		if next == len(parts) {
			break
		}
		out = append(out, parts[next])
		next++
	}
	return path.Join(out...), nil
}

// KeyMatch classifies a key read under a type's directory.
type KeyMatch int

const (
	// KeyRecord is a record of the type.
	KeyRecord KeyMatch = iota + 1
	// KeyOther is not a record of the type: a literal of its path differs
	// from the type's, such as another kind under a shared directory.
	KeyOther
	// KeyMalformed has the type's literals but is not a record of it.
	KeyMalformed
)

// MatchKey classifies key, relative to the catalog namespace, against t's
// layout, and returns the coordinate of a record of t. A key whose literals
// differ from t's is KeyOther whether or not this version registers it, so
// a newer version can add record kinds next to t's.
func (t *ModelType) MatchKey(key string) ([]string, KeyMatch) {
	if coordinate, ok := t.matchRecord(key); ok {
		return coordinate, KeyRecord
	}
	parts := strings.Split(key, "/")
	for i := range min(len(parts), len(t.segments)) {
		if s := t.segments[i]; s != LayoutComponent && s != parts[i] {
			return nil, KeyOther
		}
	}
	return nil, KeyMalformed
}

// matchRecord returns the coordinate of key if it is a record of t.
func (t *ModelType) matchRecord(key string) ([]string, bool) {
	parts := strings.Split(key, "/")
	if n := len(t.segments); t.SlashInLastComponent && len(parts) > n &&
		t.segments[n-1] == LayoutComponent {
		parts = strings.SplitN(key, "/", n)
	}
	if len(parts) != len(t.segments) {
		return nil, false
	}
	coordinate := make([]string, 0, t.depth)
	for i, s := range t.segments {
		switch {
		case s != LayoutComponent:
			if parts[i] != s {
				return nil, false
			}
		case parts[i] == "":
			return nil, false
		default:
			coordinate = append(coordinate, parts[i])
		}
	}
	return coordinate, true
}
