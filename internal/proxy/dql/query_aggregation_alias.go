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

package dql

import (
	"regexp"
	"slices"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Grouped Query accepts "<aggregate> AS <identifier>" in output_fields.
// Keep the expression used for evaluation separate from the client-visible name.
type groupAggregateAliases struct {
	sources []string
	names   []string
	byName  map[string]string
}

var aggregateAliasIdentifier = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z_0-9]*$`)

func parseGroupAggregateAliases(outputFields, groupByFields []string, schema *schemapb.CollectionSchema) (*groupAggregateAliases, error) {
	if len(groupByFields) == 0 {
		return nil, nil
	}
	var aliases *groupAggregateAliases
	for i, spec := range outputFields {
		expr, suffix, ok := strings.Cut(spec, ")")
		if !ok {
			continue
		}
		words := strings.Fields(suffix)
		if len(words) == 0 || !strings.EqualFold(words[0], "as") {
			continue
		}
		expr = strings.TrimSpace(expr + ")")
		if isAgg, _, _ := agg.MatchAggregationExpression(expr); !isAgg {
			continue
		}
		if len(words) != 2 || !aggregateAliasIdentifier.MatchString(words[1]) {
			return nil, merr.WrapErrParameterInvalidMsg("invalid aggregate alias in output field %q: expected AS followed by an identifier", spec)
		}
		name := words[1]
		if aliases == nil {
			aliases = &groupAggregateAliases{
				sources: slices.Clone(outputFields),
				names:   slices.Clone(outputFields),
				byName:  make(map[string]string),
			}
		}
		if _, duplicate := aliases.byName[name]; duplicate {
			return nil, merr.WrapErrParameterInvalidMsg("duplicate aggregate alias %q", name)
		}
		if typeutil.GetFieldByName(schema, name) != nil || slices.ContainsFunc(schema.GetStructArrayFields(), func(field *schemapb.StructArrayFieldSchema) bool {
			return field.GetName() == name
		}) {
			return nil, merr.WrapErrParameterInvalidMsg("aggregate alias %q conflicts with a collection field", name)
		}
		aliases.sources[i] = expr
		aliases.names[i] = name
		aliases.byName[name] = expr
	}
	return aliases, nil
}

func (a *groupAggregateAliases) expressions(original []string) []string {
	if a == nil {
		return original
	}
	return a.sources
}

func (a *groupAggregateAliases) orderBy(specs []string) []string {
	if a == nil {
		return specs
	}
	resolved := slices.Clone(specs)
	for i, spec := range specs {
		key, suffix, withOptions := strings.Cut(spec, ":")
		if expr, ok := a.byName[strings.TrimSpace(key)]; ok {
			resolved[i] = expr
			if withOptions {
				resolved[i] += ":" + suffix
			}
		}
	}
	return resolved
}

func (a *groupAggregateAliases) renameOutput(result *milvuspb.QueryResults) {
	if a == nil {
		return
	}
	result.OutputFields = a.names
	for i, fd := range result.GetFieldsData() {
		if a.names[i] == a.sources[i] {
			continue
		}
		// Finalize can reuse one column for multiple projections of the same
		// expression. Isolate the headers because timestamp formatting replaces
		// the scalar oneof in place; the underlying value arrays can be shared.
		col := &schemapb.FieldData{
			FieldName: a.names[i],
			Type:      fd.GetType(),
			FieldId:   fd.GetFieldId(),
			Field:     &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: fd.GetScalars().GetData()}},
		}
		typeutil.SetFieldDataValidData(col, typeutil.GetFieldDataValidData(fd))
		result.FieldsData[i] = col
	}
}
