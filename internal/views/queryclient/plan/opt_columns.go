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

package plan

import (
	"slices"

	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type ColumnPruningAndLateMaterializationPass struct{}

func (ColumnPruningAndLateMaterializationPass) apply(g *LogicalGraph) error {
	paths := g.paths()
	var next LogicalID
	for _, node := range g.Nodes {
		next = max(next, node.ID())
		switch n := node.(type) {
		case *LogicalVectorScan:
			n.ScanOutputCols = nil
		case *LogicalScalarScan:
			c := newCatalog(n.Schema)
			if len(c.byID) > 0 {
				for _, id := range n.OutputFieldIDs {
					if id >= common.StartOfUserFieldID && c.byID[id] == nil {
						return merr.WrapErrServiceInternalMsg("unknown scalar scan field %d", id)
					}
				}
			}
		}
	}

	// Collect requests before rewiring edges. Multiple projections sharing
	// the same insertion point contribute to one materialization.
	before := make(map[LogicalID]*LogicalFetchFields)
	for _, node := range g.Nodes {
		project, ok := node.(*LogicalProject)
		if !ok || !project.IsSearch {
			continue
		}
		p := paths[node.ID()]
		if p.vector == nil {
			return merr.WrapErrServiceInternalMsg("search projection %d requires a vector scan", node.ID())
		}
		if err := p.planFields(before); err != nil {
			return err
		}
	}
	if len(before) == 0 {
		return nil
	}
	out := make([]LogicalNode, 0, len(g.Nodes)+len(before))
	for _, node := range g.Nodes {
		if fetch := before[node.ID()]; fetch != nil {
			next++
			fetch.id = next
			fetch.Input = node.Inputs()[0]
			rewriteInputs(node, map[LogicalID]LogicalID{fetch.Input: next})
			if rank, ok := node.(*LogicalRerank); ok {
				rank.ScanInput = fetch.Input
				rank.FetchInput = next
			}
			out = append(out, fetch)
		}
		out = append(out, node)
	}
	g.Nodes = out
	return nil
}

func (p path) planFields(before map[LogicalID]*LogicalFetchFields) error {
	scan, project := p.vector, p.project
	c := newCatalog(scan.Schema)
	project.KeepCols = c.resolve(project.RequiredInputs()[0])
	project.PruneCols = nil
	if p.agg != nil || scan.IsAggregation {
		scan.IsAggregation = true
		project.IsSearchAgg = true
		return nil
	}

	// Projection can restore a PK from hit identities. Operators such as
	// ORDER BY pk need a real column before projection, so only remove it
	// from the user output demand, not from the union of operator demands.
	required := slices.DeleteFunc(slices.Clone(project.KeepCols), func(col ColRef) bool {
		return c.primary != nil && col.FieldID == c.primary.FieldID
	})
	target := project.ID()
	if p.highlight != nil {
		target = p.highlight.ID()
		required = append(required, p.highlight.RequiredInputs()[0]...)
	}
	if p.order != nil {
		target = p.order.ID()
		required = append(required, p.order.RequiredInputs()[0]...)
	}
	rankNeedsFetch := false
	if rank := p.rank; rank != nil && len(rank.InputFieldIDs) > 0 {
		cols := columnRefs(rank.InputFieldIDs, nil)
		if !scan.AllowScanOutputFields && rank.ScanInput == scan.ID() && rank.FetchInput == 0 {
			// This scan supplies the rank inputs even when the final page
			// requires a retained read. A pre-rank fetch owns its own columns.
			scan.ScanOutputCols = c.resolve(append(scan.ScanOutputCols, cols...))
		} else {
			required = append(required, cols...)
			rankNeedsFetch = true
		}
	}
	var fields []ColRef
	for _, col := range c.resolve(required) {
		if !slices.Contains(project.KeepCols, col) {
			project.PruneCols = append(project.PruneCols, col)
		}
		if col.Virtual {
			continue
		}
		if len(c.byID) > 0 && (c.byID[col.FieldID] == nil || col.FieldID == 0 && c.byName[col.Name] == nil) {
			return merr.WrapErrServiceInternalMsg("unknown search field %d %q", col.FieldID, col.Name)
		}
		fields = append(fields, col)
	}
	var mode FetchMode
	var source LogicalID
	if scan.AllowScanOutputFields || len(fields) == 0 && !scan.RequireRetainedRead {
		for i, col := range fields {
			fields[i].Name = c.physicalName(col)
		}
		scan.ScanOutputCols = c.resolve(append(scan.ScanOutputCols, fields...))
		switch {
		case scan.IsAdvanced:
			mode = FetchHybridAssemble
		case p.rank != nil:
			mode = FetchReducedExtract
		default:
			return nil
		}
		source = scan.ID()
		if p.collapse != nil {
			source = p.collapse.ID()
		}
		if p.rank != nil {
			p.rank.ScanInput = source
		}
	} else if rankNeedsFetch {
		mode = FetchRetainedBeforeRerank
		target = p.rank.ID()
	} else {
		mode = FetchRetainedAfterRerank
	}
	if p.fetch != nil {
		return nil
	}
	fetch := before[target]
	if fetch == nil {
		fetch = &LogicalFetchFields{
			SourceScan: source, Mode: mode, ReuseAfterRerank: mode == FetchRetainedBeforeRerank,
			Organize: frame.OrganizeFieldsSpec{Schema: scan.Schema, PrimaryField: c.primary, CollectionID: scan.CollectionID},
		}
		before[target] = fetch
	}
	for _, col := range fields {
		if col.Name != "" && !slices.Contains(fetch.Fields, col.Name) {
			fetch.Fields = append(fetch.Fields, col.Name)
		}
		if col.FieldID != 0 && !slices.Contains(fetch.FieldIDs, col.FieldID) {
			fetch.FieldIDs = append(fetch.FieldIDs, col.FieldID)
		}
	}
	return nil
}
