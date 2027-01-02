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

// Package planview lets search stages read and update plan metadata without
// materializing the (potentially very large) ANN filter expression.
package planview

import (
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// View borrows its input for one request. Plan is for metadata only and
// represents a present ANN predicate with an empty Expr. Use DecodePredicate
// to read the expression. Updates require a fully decoded plan.
type View struct {
	Plan      *planpb.PlanNode
	predicate []byte
}

// Decode uses the normal protobuf decoder for all fields except the predicate.
// Non-vector plans and noncanonical message merges use the full decoder.
func Decode(data []byte) (View, error) {
	compact, pred := replacePredicate(data, nil)
	view := View{Plan: &planpb.PlanNode{}, predicate: pred}
	if err := proto.Unmarshal(compact, view.Plan); err != nil {
		return View{}, err
	}
	return view, nil
}

// DecodePredicate returns the read-only filter without retaining its decoded
// tree. Metadata writes continue to use the original bytes.
func (v *View) DecodePredicate() (*planpb.Expr, error) {
	if v.predicate == nil {
		return v.Plan.GetVectorAnns().GetPredicates(), nil
	}
	var expr planpb.Expr
	if err := proto.Unmarshal(v.predicate, &expr); err != nil {
		return nil, err
	}
	return &expr, nil
}

// Marshal restores the original predicate bytes after metadata updates.
func (v *View) Marshal() ([]byte, error) {
	data, err := proto.Marshal(v.Plan)
	if err != nil || v.predicate == nil {
		return data, err
	}
	out, placeholder := replacePredicate(data, v.predicate)
	if placeholder == nil || len(placeholder) > 0 {
		return nil, merr.WrapErrServiceInternalMsg("cannot update predicate through search plan metadata")
	}
	return out, nil
}

// Field numbers in plan.proto. Both fields are length-delimited messages.
const (
	vectorAnns = 1 // PlanNode.vector_anns
	predicates = 3 // VectorANNS.predicates
)

// split returns the bytes around a single embedded message. Repeated message
// fields and competing oneof variants require protobuf's merge semantics.
func split(data []byte, field protowire.Number) (before, body, after []byte, ok bool) {
	for rest := data; len(rest) > 0; {
		num, typ, n := protowire.ConsumeField(rest)
		// PlanNode.predicates (2) and PlanNode.query (4) share the node oneof.
		if n < 0 || (field == vectorAnns && (num == 2 || num == 4)) {
			return nil, nil, nil, false
		}
		if num == field {
			if ok || typ != protowire.BytesType {
				return nil, nil, nil, false
			}
			_, _, tag := protowire.ConsumeTag(rest)
			before = data[:len(data)-len(rest)]
			body, _ = protowire.ConsumeBytes(rest[tag:n])
			after = rest[n:]
			ok = true
		}
		rest = rest[n:]
	}
	return
}

// replacePredicate changes only the two nested length prefixes and the
// predicate payload. No offsets or field ordering are assumed.
func replacePredicate(data, replacement []byte) ([]byte, []byte) {
	head, anns, tail, ok := split(data, vectorAnns)
	if !ok {
		return data, nil
	}
	left, pred, right, ok := split(anns, predicates)
	if !ok {
		return data, nil
	}
	// Catch malformed Expr envelopes here. Deeper validation belongs to
	// predicate consumers, including native plan preparation.
	for rest := pred; len(rest) > 0; {
		_, _, n := protowire.ConsumeField(rest)
		if n < 0 {
			return data, nil
		}
		rest = rest[n:]
	}
	size := len(left) + protowire.SizeTag(predicates) + protowire.SizeBytes(len(replacement)) + len(right)
	out := make([]byte, 0, len(head)+protowire.SizeTag(vectorAnns)+protowire.SizeBytes(size)+len(tail))
	out = append(out, head...)
	out = protowire.AppendTag(out, vectorAnns, protowire.BytesType)
	out = protowire.AppendVarint(out, uint64(size))
	out = append(out, left...)
	out = protowire.AppendTag(out, predicates, protowire.BytesType)
	out = protowire.AppendBytes(out, replacement)
	out = append(out, right...)
	out = append(out, tail...)
	return out, pred
}
