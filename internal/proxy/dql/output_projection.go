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
	"bytes"
	"slices"
	"strconv"
	"strings"

	"github.com/samber/lo"
	"github.com/tidwall/gjson"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// outputBinding is the result of binding a request's output_fields.
type outputBinding struct {
	// resultFieldNames are the stored fields to read, by schema name.
	resultFieldNames []string
	// userOutputFields are the final output column names.
	userOutputFields []string
	// userDynamicFields are the dynamic-field keys named explicitly; empty
	// when the whole dynamic field is returned.
	userDynamicFields []string
	aggregates        []agg.LogicalAggregate
	// sourceOutputFields are the items without their alias clause, in request
	// order. The aggregation field map matches them against group-by fields
	// and aggregate names.
	sourceOutputFields             []string
	userRequestedPkFieldExplicitly bool
	projection                     *outputProjection
}

// outputAlias renames one result column: source is the name the column has
// when it reaches the proxy's last step, alias is the output name.
type outputAlias struct {
	source string
	alias  string
}

// requestLocalOutputIDStart is the output ID of the first virtual-column item
// of a request; later items count downward. Schema fields use IDs from 100
// up, system fields 0 and 1, and segcore keeps -100..-999 for its own hidden
// columns, so these IDs collide with none of them. No component interprets
// the value: an ID is looked up in the request's projection list.
const requestLocalOutputIDStart int64 = -1000

// virtualItem is one virtual-column item of output_fields.
type virtualItem struct {
	id       int64
	column   string
	argKind  planparserv2.VirtualColumnArgKind
	argField string
	argIndex int64
	// name is the output column name: the alias, or the item text.
	name     string
	dataType schemapb.DataType
	// subRequest is the hybrid sub-request an argument form selects. It is
	// resolved once the sub-requests are known.
	subRequest int
	// source is where a Search takes the column from; see
	// outputProjection.configureSearch. Query does not use it.
	source virtualItemSource
}

// virtualItemSource is where a Search takes a virtual column from.
type virtualItemSource int

const (
	// fromSearchRows: the QueryNode computes the column and it travels with
	// the Search rows in fields_data, as a stored scalar output field does
	// when the request has no requery.
	fromSearchRows virtualItemSource = iota
	// fromRequery: the column is requested in the requery, as a stored
	// output field is when the request has one.
	fromRequery
	// fromFinalScores: the column is the Scores of the final result.
	fromFinalScores
)

// text is the item as written in output_fields, without optional whitespace
// and without the alias.
func (v *virtualItem) text() string {
	switch v.argKind {
	case planparserv2.VirtualColumnArgField:
		return v.column + "(" + v.argField + ")"
	case planparserv2.VirtualColumnArgIndex:
		return v.column + "(" + strconv.FormatInt(v.argIndex, 10) + ")"
	}
	return v.column
}

// evaluatedAtProxy reports whether the proxy computes the column in its last
// step. The other items are computed on the QueryNode and travel in
// fields_data under their output ID.
func (v *virtualItem) evaluatedAtProxy(isSearch bool) bool {
	if v.argKind != planparserv2.VirtualColumnNoArg || v.isElementOffset() {
		return true
	}
	return isSearch && (v.column == planparserv2.VirtualColumnScore || v.source == fromFinalScores)
}

// isElementOffset reports whether the item is $element_offset. The proxy
// builds it from the element indices of the final result.
func (v *virtualItem) isElementOffset() bool {
	return v.column == planparserv2.VirtualColumnElementOffset
}

// inSearchPlan reports whether the Search plan asks the QueryNode for the
// column.
func (v *virtualItem) inSearchPlan() bool {
	return !v.evaluatedAtProxy(true) && v.source == fromSearchRows
}

// configureSearch decides where a Search takes each virtual column from.
//
// $seg_id and $seg_offset follow the stored scalar output fields: with a
// requery they are requested in the requery, which runs on the view of the
// Search; without one they travel with the Search rows.
//
// $distance is the Scores of the final result when nothing between the
// vector search and the result rewrites the scores (scoresAreDistances).
// Otherwise the QueryNode returns it as a column.
func (p *outputProjection) configureSearch(needRequery bool, scoresAreDistances bool) {
	if p == nil {
		return
	}
	for _, v := range p.virtualItems {
		v.source = fromSearchRows
		if v.argKind != planparserv2.VirtualColumnNoArg {
			continue
		}
		switch v.column {
		case planparserv2.VirtualColumnSegID, planparserv2.VirtualColumnSegOffset:
			if needRequery {
				v.source = fromRequery
			}
		case planparserv2.VirtualColumnDistance:
			if scoresAreDistances {
				v.source = fromFinalScores
			}
		}
	}
}

// requeryOutputFields returns the virtual columns a Search requests in its
// requery, as output_fields items of that Query.
func (p *outputProjection) requeryOutputFields() []string {
	if p == nil {
		return nil
	}
	var names []string
	for _, v := range p.virtualItems {
		if v.source == fromRequery && !lo.Contains(names, v.column) {
			names = append(names, v.column)
		}
	}
	return names
}

// adoptRequeryColumns turns the virtual columns of a requery result into the
// columns of this request: the requery returns one column per virtual column,
// named after it and numbered by the requery's own output IDs; the result
// holds one column per item instead, under the item's output ID. Items of the
// same virtual column share the values.
func (p *outputProjection) adoptRequeryColumns(fields []*schemapb.FieldData) []*schemapb.FieldData {
	if len(p.requeryOutputFields()) == 0 {
		return fields
	}
	out := make([]*schemapb.FieldData, 0, len(fields)+len(p.virtualItems))
	for _, fd := range fields {
		adopted := false
		for _, v := range p.virtualItems {
			if v.source != fromRequery || v.column != fd.GetFieldName() {
				continue
			}
			adopted = true
			out = append(out, &schemapb.FieldData{
				Type:    v.dataType,
				FieldId: v.id,
				Field:   fd.GetField(),
			})
		}
		if !adopted {
			out = append(out, fd)
		}
	}
	return out
}

// hitLocationColumns builds the $seg_id and $seg_offset columns of a Search
// whose stored fields are read by hit location: the location of a hit is the
// segment and the row offset it was read from. One column per item, under the
// item's output ID.
func (p *outputProjection) hitLocationColumns(locations *internalpb.SearchHitLocations) []*schemapb.FieldData {
	if p == nil {
		return nil
	}
	var out []*schemapb.FieldData
	for _, v := range p.virtualItems {
		if v.source != fromRequery {
			continue
		}
		values := locations.GetSegmentIds()
		if v.column == planparserv2.VirtualColumnSegOffset {
			values = locations.GetSegmentOffsets()
		}
		out = append(out, &schemapb.FieldData{
			Type:    v.dataType,
			FieldId: v.id,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}},
			}},
		})
	}
	return out
}

func virtualColumnDataType(column string) schemapb.DataType {
	switch column {
	case planparserv2.VirtualColumnSegID, planparserv2.VirtualColumnSegOffset, planparserv2.VirtualColumnRank,
		planparserv2.VirtualColumnElementOffset:
		return schemapb.DataType_Int64
	default:
		return schemapb.DataType_Float
	}
}

// canonicalVirtualColumnText is the default output name of a virtual-column
// item: the item text without optional whitespace.
func canonicalVirtualColumnText(item planparserv2.SelectItem) string {
	switch item.VirtualArgKind {
	case planparserv2.VirtualColumnArgField:
		return item.VirtualColumn + "(" + item.VirtualArgField + ")"
	case planparserv2.VirtualColumnArgIndex:
		return item.VirtualColumn + "(" + strconv.FormatInt(item.VirtualArgIndex, 10) + ")"
	default:
		return item.VirtualColumn
	}
}

// outputProjection is the alias table and the virtual-column list of one
// request, applied to the result as the proxy's last step.
type outputProjection struct {
	aliases []outputAlias
	// virtualItems are the virtual-column items in output_fields order.
	virtualItems []*virtualItem
	// hiddenDistance is set when a hybrid request has a $distance(x) item:
	// every sub-request then also returns its raw distance, so that the
	// value exists for a sub-request whose scores were rewritten on the
	// QueryNode. The column is not part of the output.
	hiddenDistance bool
	// keepSource holds the sources that are also returned under their own
	// name, because the request lists them without an alias or through "*".
	keepSource map[string]bool
	// wholeDynamic is true when the request returns the whole dynamic field
	// ("*" or "$meta") rather than selected keys.
	wholeDynamic bool
}

func (p *outputProjection) empty() bool {
	return p == nil || (len(p.aliases) == 0 && len(p.virtualItems) == 0)
}

// addVirtualColumn records a virtual-column item and assigns its output ID.
// Two items with the same column, argument and output name are one item.
func (b *outputBinding) addVirtualColumn(names *outputNameSet, userOutputFieldsMap map[string]bool, item planparserv2.SelectItem) error {
	text := canonicalVirtualColumnText(item)
	name := text
	if item.Alias != "" {
		name = item.Alias
	}
	if err := names.claim(name, "virtual:"+text, true); err != nil {
		return err
	}
	userOutputFieldsMap[name] = true
	p := b.projection
	for _, existing := range p.virtualItems {
		if existing.name == name {
			return nil
		}
	}
	p.virtualItems = append(p.virtualItems, &virtualItem{
		id:       requestLocalOutputIDStart - int64(len(p.virtualItems)),
		column:   item.VirtualColumn,
		argKind:  item.VirtualArgKind,
		argField: item.VirtualArgField,
		argIndex: item.VirtualArgIndex,
		name:     name,
		dataType: virtualColumnDataType(item.VirtualColumn),
	})
	if item.VirtualColumn == planparserv2.VirtualColumnDistance && item.VirtualArgKind != planparserv2.VirtualColumnNoArg {
		p.hiddenDistance = true
	}
	return nil
}

// checkVirtualColumnRequestKind rejects the forms that have no value for the
// kind of request, independent of the request's other parameters.
func checkVirtualColumnRequestKind(item planparserv2.SelectItem, isSearch bool) error {
	if isSearch {
		return nil
	}
	text := canonicalVirtualColumnText(item)
	if item.VirtualArgKind != planparserv2.VirtualColumnNoArg {
		return merr.WrapErrParameterInvalidMsg("virtual column %s is only available in hybrid search", text)
	}
	switch item.VirtualColumn {
	case planparserv2.VirtualColumnScore:
		return merr.WrapErrParameterInvalidMsg("virtual column $score is available in a query only with a ranker, which is not supported yet")
	case planparserv2.VirtualColumnDistance:
		return merr.WrapErrParameterInvalidMsg("virtual column $distance is not available in a query: a query runs no vector search")
	}
	return nil
}

// outputNames lists the alias and virtual-column output names.
func (p *outputProjection) outputNames() []string {
	names := make([]string, 0, len(p.aliases)+len(p.virtualItems))
	for _, a := range p.aliases {
		names = append(names, a.alias)
	}
	for _, v := range p.virtualItems {
		names = append(names, v.name)
	}
	return names
}

// virtualItemByID returns the virtual-column item with the given output ID.
func (p *outputProjection) virtualItemByID(id int64) *virtualItem {
	if p == nil {
		return nil
	}
	for _, v := range p.virtualItems {
		if v.id == id {
			return v
		}
	}
	return nil
}

// appendSearchScoreColumns adds one Float column per bare $score item, and
// per $distance item that configureSearch found equal to it, filled from the
// final scores of the result.
func (p *outputProjection) appendSearchScoreColumns(result *schemapb.SearchResultData) {
	if p == nil || result == nil {
		return
	}
	for _, v := range p.virtualItems {
		if v.argKind != planparserv2.VirtualColumnNoArg ||
			(v.column != planparserv2.VirtualColumnScore && v.source != fromFinalScores) {
			continue
		}
		result.FieldsData = append(result.FieldsData, &schemapb.FieldData{
			Type:      schemapb.DataType_Float,
			FieldName: v.name,
			FieldId:   v.id,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{
					Data: append(make([]float32, 0, len(result.GetScores())), result.GetScores()...),
				}},
			}},
		})
	}
}

// hasElementOffset reports whether the request names $element_offset.
func (p *outputProjection) hasElementOffset() bool {
	if p == nil {
		return false
	}
	for _, v := range p.virtualItems {
		if v.isElementOffset() {
			return true
		}
	}
	return false
}

// appendSearchElementOffsets adds the $element_offset columns of an
// element-level Search: one Int64 per hit, copied from the element indices of
// the final result. The caller clears the element indices once nothing else
// reads them, see clearSearchElementIndices.
func (p *outputProjection) appendSearchElementOffsets(result *schemapb.SearchResultData) error {
	if !p.hasElementOffset() || result == nil {
		return nil
	}
	offsets := result.GetElementIndices().GetData()
	if hits := typeutil.GetSizeOfIDs(result.GetIds()); len(offsets) != hits {
		return merr.WrapErrServiceInternalMsg("virtual column $element_offset: the result has %d element indices for %d hits", len(offsets), hits)
	}
	for _, v := range p.virtualItems {
		if !v.isElementOffset() {
			continue
		}
		result.FieldsData = append(result.FieldsData, &schemapb.FieldData{
			Type:      schemapb.DataType_Int64,
			FieldName: v.name,
			FieldId:   v.id,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{
					Data: append(make([]int64, 0, len(offsets)), offsets...),
				}},
			}},
		})
	}
	return nil
}

// clearSearchElementIndices removes the element indices from a result whose
// request named $element_offset: the offsets are returned as a column, and
// clients write no built-in "offset" key without the element indices.
func (p *outputProjection) clearSearchElementIndices(result *schemapb.SearchResultData) {
	if p.hasElementOffset() && result != nil {
		result.ElementIndices = nil
	}
}

// expandQueryElementRows turns the result of an element-level Query into one
// row per matched element: a row with n matched elements is repeated n times,
// and the $element_offset columns hold the offset of the element of each
// copy. The element indices are removed from the result, so that clients
// write no built-in "offset" key and do not expand the rows a second time.
func (p *outputProjection) expandQueryElementRows(result *milvuspb.QueryResults, schema *schemapb.CollectionSchema) error {
	if !p.hasElementOffset() || result == nil {
		return nil
	}
	indices := result.GetElementIndices()
	total := 0
	for _, list := range indices {
		total += len(list.GetIndices().GetData())
	}
	for _, fd := range result.GetFieldsData() {
		if rowCount := columnRowCount(fd); rowCount >= 0 && rowCount != len(indices) {
			return merr.WrapErrServiceInternalMsg("virtual column $element_offset: the result has %d element index lists for %d rows", len(indices), rowCount)
		}
	}
	offsets := make([]int64, 0, total)
	var size int64
	maxOutputSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	expanded := typeutil.PrepareResultFieldData(result.GetFieldsData(), int64(total))
	computer := typeutil.NewFieldDataIdxComputerWithSchema(result.GetFieldsData(), schema)
	for row, list := range indices {
		elements := list.GetIndices().GetData()
		if len(elements) == 0 {
			continue
		}
		fieldIdxs := computer.Compute(int64(row))
		for _, element := range elements {
			size += typeutil.AppendFieldData(expanded, result.GetFieldsData(), int64(row), fieldIdxs...)
			offsets = append(offsets, element)
		}
		// Repeating the rows can take the result past the size a Query may
		// return, which the reduce checked on the rows before the copies.
		if size > maxOutputSize {
			return merr.WrapErrParameterInvalidMsg("query results exceed the maxOutputSize Limit %d", maxOutputSize)
		}
	}
	for _, v := range p.virtualItems {
		if !v.isElementOffset() {
			continue
		}
		expanded = append(expanded, &schemapb.FieldData{
			Type:      schemapb.DataType_Int64,
			FieldName: v.name,
			FieldId:   v.id,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: append([]int64(nil), offsets...)}},
			}},
		})
	}
	result.FieldsData = expanded
	result.ElementIndices = nil
	return nil
}

// sourceOf resolves a name in the output scope: an alias of a stored field
// resolves to that field's name, any other name to itself.
func (p *outputProjection) sourceOf(name string) (string, bool) {
	if p == nil {
		return name, false
	}
	for _, a := range p.aliases {
		if a.alias == name {
			return a.source, true
		}
	}
	return name, false
}

// renamed reports whether source is returned only under an alias.
func (p *outputProjection) renamed(source string) bool {
	if p == nil || p.keepSource[source] {
		return false
	}
	for _, a := range p.aliases {
		if a.source == source {
			return true
		}
	}
	return false
}

// resolveOrderByAliases rewrites "name[:direction]" order_by specs of a Query:
// a name that is an alias is replaced by its source: the stored field it
// names, or the aggregate expression, which a grouped Query can order by.
func resolveOrderByAliases(specs []string, p *outputProjection) ([]string, error) {
	if p.empty() {
		return specs, nil
	}
	resolved := make([]string, len(specs))
	for i, spec := range specs {
		name, rest := spec, ""
		if idx := strings.Index(spec, ":"); idx >= 0 {
			name, rest = spec[:idx], spec[idx:]
		}
		source, ok := p.sourceOf(strings.TrimSpace(name))
		if !ok {
			resolved[i] = spec
			continue
		}
		resolved[i] = source + rest
	}
	return resolved, nil
}

// outputNameSet checks that final output column names are unique. Two items
// may share a name only when they denote the same column.
//
// The check applies to names the request chooses: an alias, or a virtual
// column. Two plain items can also end up under one name, a stored field and
// a dynamic key requested as $meta["<that name>"]; such requests were
// accepted before aliases existed and return the stored field, so they stay
// accepted.
type outputNameSet struct {
	entries map[string]outputNameEntry
}

type outputNameEntry struct {
	identity string
	// chosen is true when an alias or a virtual column claimed the name.
	chosen bool
}

func newOutputNameSet() *outputNameSet {
	return &outputNameSet{entries: make(map[string]outputNameEntry)}
}

func (s *outputNameSet) claim(name, identity string, chosen bool) error {
	existing, ok := s.entries[name]
	if ok && existing.identity != identity && (existing.chosen || chosen) {
		return merr.WrapErrParameterInvalidMsg("duplicate output field name %s: output field names must be unique", name)
	}
	if !ok || chosen {
		s.entries[name] = outputNameEntry{identity: identity, chosen: chosen || existing.chosen}
	}
	return nil
}

// addOutput records one item's output column: under its own name when alias
// is empty, under the alias otherwise.
func (b *outputBinding) addOutput(names *outputNameSet, userOutputFieldsMap map[string]bool, source, alias, identity string) error {
	if alias == "" {
		b.projection.keepSource[source] = true
		userOutputFieldsMap[source] = true
		return names.claim(source, identity, false)
	}
	if err := names.claim(alias, identity, true); err != nil {
		return err
	}
	userOutputFieldsMap[alias] = true
	for _, a := range b.projection.aliases {
		if a.source == source && a.alias == alias {
			return nil
		}
	}
	b.projection.aliases = append(b.projection.aliases, outputAlias{source: source, alias: alias})
	return nil
}

// Names under which clients already return the built-in similarity value of
// a Search hit.
const (
	searchBuiltinDistanceName = "distance"
	searchBuiltinScoreName    = "score"
)

// elementOffsetName is the key under which the REST API and pymilvus return
// the matched element's offset in each row of an element-level result.
const elementOffsetName = "offset"

// aliasChecks is what the alias of an output item is checked against.
type aliasChecks struct {
	// fieldNames holds every field name of the collection schema, struct
	// array fields included.
	fieldNames map[string]bool
	// hasStructArrayField is true when the schema has a struct array field.
	// Only such a collection can return element-level results.
	hasStructArrayField bool
	isSearch            bool
}

// validateOutputAlias checks the name an output item chooses with AS.
func validateOutputAlias(item planparserv2.SelectItem, checks aliasChecks) error {
	alias := item.Alias
	// The grammar already limits an alias to the characters of a field name
	// and to a letter or "_" in front. The length limit and the keywords
	// follow the field-name check of collection creation.
	if maxLen := paramtable.Get().ProxyCfg.MaxNameLength.GetAsInt(); len(alias) > maxLen {
		return merr.WrapErrParameterInvalidMsg(
			"alias %s is longer than %d characters, the limit for field names", alias, maxLen)
	}
	if common.IsFieldNameKeyword(alias) {
		return merr.WrapErrParameterInvalidMsg("alias %s is a keyword in milvus", alias)
	}
	// An alias may not equal the name of any field, returned or not. The
	// filter reads stored fields only, while order_by and post_filter look up
	// aliases first, so such an alias would make one name denote two columns
	// in the same request.
	if checks.fieldNames[alias] {
		return merr.WrapErrParameterInvalidMsg(
			"alias %s is the name of a field in the collection; an alias must differ from every field name", alias)
	}
	// The REST API and pymilvus put the element offset of an element-level
	// result in the same row as the output columns, under elementOffsetName,
	// where it would replace or hide a column of that name.
	if checks.hasStructArrayField && alias == elementOffsetName {
		return merr.WrapErrParameterInvalidMsg(
			"alias %s is reserved in collections with struct array fields: element-level results return the matched element's offset under this name", alias)
	}
	if !checks.isSearch || (alias != searchBuiltinDistanceName && alias != searchBuiltinScoreName) {
		return nil
	}
	if item.Kind == planparserv2.SelectItemVirtualColumn && item.VirtualArgKind == planparserv2.VirtualColumnNoArg {
		switch {
		case item.VirtualColumn == planparserv2.VirtualColumnDistance && alias == searchBuiltinDistanceName:
			return nil
		case item.VirtualColumn == planparserv2.VirtualColumnScore:
			return nil
		}
	}
	return merr.WrapErrParameterInvalidMsg(
		"alias %s is reserved in search results for the built-in similarity value; "+
			"only $distance AS distance, $score AS distance and $score AS score are allowed", alias)
}

// apply renames result columns according to the alias table and returns the
// new column list. A source that is not returned under its own name is
// renamed; otherwise the alias gets a second column that shares the data.
// When the whole dynamic field is returned, top-level keys equal to an alias
// are removed from every row of it: the explicit output column takes
// precedence over a same-named dynamic key.
func (p *outputProjection) apply(fieldsData []*schemapb.FieldData) []*schemapb.FieldData {
	if p.empty() {
		return fieldsData
	}
	bySource := make(map[string][]string, len(p.aliases))
	for _, a := range p.aliases {
		bySource[a.source] = append(bySource[a.source], a.alias)
	}
	aliasNames := p.outputNames()
	out := make([]*schemapb.FieldData, 0, len(fieldsData)+len(p.aliases))
	for _, fd := range fieldsData {
		if fd.GetIsDynamic() {
			if p.wholeDynamic {
				removeDynamicKeys(fd, aliasNames)
			}
			out = append(out, fd)
			continue
		}
		aliases := bySource[fd.GetFieldName()]
		if len(aliases) == 0 {
			out = append(out, fd)
			continue
		}
		if p.keepSource[fd.GetFieldName()] {
			out = append(out, fd)
		}
		for _, alias := range aliases {
			aliased := &schemapb.FieldData{
				Type:      fd.GetType(),
				FieldName: alias,
				Field:     fd.GetField(),
				FieldId:   fd.GetFieldId(),
			}
			typeutil.SetFieldDataValidData(aliased, typeutil.GetFieldDataValidData(fd))
			out = append(out, aliased)
		}
	}
	return out
}

// removeDynamicKeys deletes the given top-level keys from every row of a
// dynamic-field column. A row is rewritten only when its bytes can contain
// one of the keys: the quoted name appears literally, or the row has an
// escape sequence, which can spell a key without the literal bytes.
func removeDynamicKeys(fd *schemapb.FieldData, keys []string) {
	rows := fd.GetScalars().GetJsonData().GetData()
	if len(rows) == 0 || len(keys) == 0 {
		return
	}
	quoted := make([][]byte, len(keys))
	keySet := make(map[string]struct{}, len(keys))
	for i, key := range keys {
		quoted[i] = []byte(`"` + key + `"`)
		keySet[key] = struct{}{}
	}
	for i, row := range rows {
		candidate := bytes.IndexByte(row, '\\') >= 0
		for j := 0; !candidate && j < len(quoted); j++ {
			candidate = bytes.Contains(row, quoted[j])
		}
		if !candidate {
			continue
		}
		parsed := gjson.ParseBytes(row)
		if !parsed.IsObject() {
			continue
		}
		var sb strings.Builder
		removed := false
		sb.Grow(len(row))
		sb.WriteByte('{')
		first := true
		parsed.ForEach(func(key, value gjson.Result) bool {
			if _, drop := keySet[key.String()]; drop {
				removed = true
				return true
			}
			if !first {
				sb.WriteByte(',')
			}
			first = false
			sb.WriteString(key.Raw)
			sb.WriteByte(':')
			sb.WriteString(value.Raw)
			return true
		})
		sb.WriteByte('}')
		if removed {
			rows[i] = []byte(sb.String())
		}
	}
}

// virtualColumnImplemented gates the virtual columns that the server can
// produce today.
func virtualColumnImplemented(item planparserv2.SelectItem, isSearch bool) bool {
	if item.VirtualArgKind != planparserv2.VirtualColumnNoArg {
		return isSearch
	}
	switch item.VirtualColumn {
	case planparserv2.VirtualColumnScore:
		return isSearch
	case planparserv2.VirtualColumnSegID, planparserv2.VirtualColumnSegOffset:
		return true
	case planparserv2.VirtualColumnDistance:
		return isSearch
	case planparserv2.VirtualColumnElementOffset:
		return true
	}
	return false
}

func planVirtualColumn(column string) planpb.VirtualColumn {
	switch column {
	case planparserv2.VirtualColumnSegID:
		return planpb.VirtualColumn_VirtualColumnSegmentID
	case planparserv2.VirtualColumnSegOffset:
		return planpb.VirtualColumn_VirtualColumnSegmentOffset
	case planparserv2.VirtualColumnDistance:
		return planpb.VirtualColumn_VirtualColumnDistance
	case planparserv2.VirtualColumnScore:
		return planpb.VirtualColumn_VirtualColumnScore
	}
	return planpb.VirtualColumn_VirtualColumnInvalid
}

// planItems returns the items evaluated on the QueryNode, in the form the
// plan carries them.
func (p *outputProjection) planItems(isSearch bool) []*planpb.ProjectionItem {
	if p == nil {
		return nil
	}
	var items []*planpb.ProjectionItem
	for _, v := range p.virtualItems {
		if v.evaluatedAtProxy(isSearch) || (isSearch && !v.inSearchPlan()) {
			continue
		}
		items = append(items, &planpb.ProjectionItem{
			OutputId:      v.id,
			VirtualColumn: planVirtualColumn(v.column),
			DataType:      v.dataType,
		})
	}
	if p.hiddenDistance {
		items = append(items, &planpb.ProjectionItem{
			OutputId:      p.hiddenDistanceID(),
			VirtualColumn: planpb.VirtualColumn_VirtualColumnDistance,
			DataType:      schemapb.DataType_Float,
		})
	}
	return items
}

// hiddenDistanceID is the output ID of the hidden distance column. It is
// numbered after the request's own items.
func (p *outputProjection) hiddenDistanceID() int64 {
	return requestLocalOutputIDStart - int64(len(p.virtualItems))
}

// queryNodeItemIDs returns the output IDs of the items evaluated on the
// QueryNode.
func (p *outputProjection) queryNodeItemIDs(isSearch bool) []int64 {
	if p == nil {
		return nil
	}
	var ids []int64
	for _, v := range p.virtualItems {
		if !v.evaluatedAtProxy(isSearch) {
			ids = append(ids, v.id)
		}
	}
	if p.hiddenDistance {
		ids = append(ids, p.hiddenDistanceID())
	}
	return ids
}

// searchRowItemIDs returns the output IDs of the columns that travel with the
// Search rows.
func (p *outputProjection) searchRowItemIDs() []int64 {
	if p == nil {
		return nil
	}
	var ids []int64
	for _, v := range p.virtualItems {
		if v.inSearchPlan() {
			ids = append(ids, v.id)
		}
	}
	if p.hiddenDistance {
		ids = append(ids, p.hiddenDistanceID())
	}
	return ids
}

// columnRowCount returns the number of rows of a scalar result column, or -1
// when the column carries no row data the proxy can count here.
func columnRowCount(fd *schemapb.FieldData) int {
	switch data := fd.GetScalars().GetData().(type) {
	case *schemapb.ScalarField_LongData:
		return len(data.LongData.GetData())
	case *schemapb.ScalarField_IntData:
		return len(data.IntData.GetData())
	case *schemapb.ScalarField_FloatData:
		return len(data.FloatData.GetData())
	case *schemapb.ScalarField_DoubleData:
		return len(data.DoubleData.GetData())
	case *schemapb.ScalarField_StringData:
		return len(data.StringData.GetData())
	case *schemapb.ScalarField_BoolData:
		return len(data.BoolData.GetData())
	case *schemapb.ScalarField_JsonData:
		return len(data.JsonData.GetData())
	case *schemapb.ScalarField_ArrayData:
		return len(data.ArrayData.GetData())
	}
	return -1
}

func emptyVirtualColumn(v *virtualItem) *schemapb.FieldData {
	fd := &schemapb.FieldData{Type: v.dataType, FieldName: v.name, FieldId: v.id}
	if v.dataType == schemapb.DataType_Int64 {
		fd.Field = &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{}},
		}}
	} else {
		fd.Field = &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{}},
		}}
	}
	return fd
}

// completeQueryNodeColumns names the virtual-column columns that came back
// from the QueryNodes and checks that each requested one is present. A column
// may be absent only from a result without rows; it is then added empty. A
// result with rows and a missing virtual column fails the request: the value
// is never replaced by 0 or NULL.
//
// rowCount is the number of result rows when the caller knows it, or -1 to
// derive it from the columns.
func (p *outputProjection) completeQueryNodeColumns(fieldsData []*schemapb.FieldData, isSearch bool, rowCount int) ([]*schemapb.FieldData, error) {
	if p == nil || len(p.virtualItems) == 0 {
		return fieldsData, nil
	}
	present := make(map[int64]bool, len(p.virtualItems))
	hasRows := rowCount > 0
	if p.hiddenDistance {
		fieldsData = lo.Filter(fieldsData, func(fd *schemapb.FieldData, _ int) bool {
			return fd.GetFieldId() != p.hiddenDistanceID()
		})
	}
	for _, fd := range fieldsData {
		if v := p.virtualItemByID(fd.GetFieldId()); v != nil {
			fd.FieldName = v.name
			fd.Type = v.dataType
			fd.IsDynamic = false
			present[v.id] = true
		}
		if columnRowCount(fd) > 0 {
			hasRows = true
		}
	}
	for _, v := range p.virtualItems {
		if v.evaluatedAtProxy(isSearch) || present[v.id] {
			continue
		}
		if hasRows {
			return nil, merr.WrapErrServiceInternalMsg("virtual column %s is missing from the result", v.name)
		}
		fieldsData = append(fieldsData, emptyVirtualColumn(v))
	}
	return fieldsData, nil
}

// virtualColumnRowKey identifies one result row inside a Search response:
// the query it answers, its primary key, and for element-level results the
// element index.
type virtualColumnRowKey struct {
	query        int
	pk           any
	elementLevel bool
	elementIndex int64
}

// searchRowKeys returns the key of every row of a Search result, in row
// order. The rows of query i are the next Topks[i] rows.
func searchRowKeys(data *schemapb.SearchResultData, elementLevel bool) []virtualColumnRowKey {
	total := typeutil.GetSizeOfIDs(data.GetIds())
	keys := make([]virtualColumnRowKey, 0, total)
	elementIndices := data.GetElementIndices().GetData()
	row := 0
	appendRow := func(query int) {
		key := virtualColumnRowKey{query: query, pk: typeutil.GetPK(data.GetIds(), int64(row))}
		if elementLevel && row < len(elementIndices) {
			key.elementLevel = true
			key.elementIndex = elementIndices[row]
		}
		keys = append(keys, key)
		row++
	}
	for query, topk := range data.GetTopks() {
		for i := int64(0); i < topk && row < total; i++ {
			appendRow(query)
		}
	}
	// A result without Topks holds the rows of a single query.
	for row < total {
		appendRow(0)
	}
	return keys
}

// virtualColumnStash keeps the virtual columns of the reduced Search results
// until the end of the pipeline. The pipeline nodes after the reduce replace
// fields_data: a requery overwrites it with the result of a second Query by
// primary key, which cannot produce these columns (the row may have moved to
// another segment since the Search, and a Query has no distance).
type virtualColumnStash struct {
	columnIDs  []int64
	subResults []*stashedSubResult
	// boosted marks the hybrid sub-requests whose scores a Boost scorer
	// rewrote in segcore.
	boosted []bool
}

// stashedSubResult is one reduced result: one per Search, one per
// sub-request in hybrid search.
type stashedSubResult struct {
	// identity is a copy of the result's ids, topks and element indices as
	// they were when the result was captured; later pipeline nodes may
	// reorder or replace the result itself.
	identity     *schemapb.SearchResultData
	elementLevel bool
	// rows maps a row key to its row index. An element-level result is
	// indexed twice: by (primary key, element index) and, for the first
	// element of each primary key, by primary key alone. It is built on
	// first use (rowIndex): a final result that still has the captured rows
	// in the captured order is matched by position and never needs it.
	rows    map[virtualColumnRowKey]int
	columns map[int64]*schemapb.FieldData
	// scores are the values the sub-request ranked its rows by. ranks holds
	// each row's 1-based position inside its query's result. rewritten is
	// set when a function chain or a Boost scorer on the QueryNode replaced
	// the raw distance in scores.
	scores    []float32
	ranks     []int64
	rewritten bool
}

// newVirtualColumnStash returns nil when the request needs no stash: it has
// no virtual column computed on the QueryNodes and no per-sub-request column.
func newVirtualColumnStash(columnIDs []int64, subRequestColumns bool) *virtualColumnStash {
	if len(columnIDs) == 0 && !subRequestColumns {
		return nil
	}
	return &virtualColumnStash{columnIDs: columnIDs}
}

// capture records the virtual columns of the reduced results. It is called
// by the reduce operators, before any later node changes the results.
func (s *virtualColumnStash) capture(reduced []*milvuspb.SearchResults, scoreInfos []searchScoreInfo) {
	if s == nil {
		return
	}
	s.subResults = make([]*stashedSubResult, len(reduced))
	for r, sub := range reduced {
		data := sub.GetResults()
		elementLevel := data.GetElementIndices() != nil
		stashed := &stashedSubResult{
			identity:     snapshotRowIdentity(data),
			elementLevel: elementLevel,
			columns:      make(map[int64]*schemapb.FieldData),
			scores:       append(make([]float32, 0, len(data.GetScores())), data.GetScores()...),
			ranks:        make([]int64, 0, len(data.GetScores())),
		}
		if r < len(scoreInfos) {
			stashed.rewritten = scoreInfos[r].Rewritten
		}
		if r < len(s.boosted) && s.boosted[r] {
			stashed.rewritten = true
		}
		for _, topk := range data.GetTopks() {
			for rank := int64(1); rank <= topk; rank++ {
				stashed.ranks = append(stashed.ranks, rank)
			}
		}
		for _, fd := range data.GetFieldsData() {
			if lo.Contains(s.columnIDs, fd.GetFieldId()) {
				stashed.columns[fd.GetFieldId()] = fd
			}
		}
		s.subResults[r] = stashed
	}
}

// snapshotRowIdentity copies what identifies the rows of a Search result:
// ids, topks and element indices.
func snapshotRowIdentity(data *schemapb.SearchResultData) *schemapb.SearchResultData {
	out := &schemapb.SearchResultData{Topks: append([]int64(nil), data.GetTopks()...)}
	switch ids := data.GetIds().GetIdField().(type) {
	case *schemapb.IDs_IntId:
		out.Ids = &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: append([]int64(nil), ids.IntId.GetData()...)}}}
	case *schemapb.IDs_StrId:
		out.Ids = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: append([]string(nil), ids.StrId.GetData()...)}}}
	}
	if data.GetElementIndices() != nil {
		out.ElementIndices = &schemapb.LongArray{Data: append([]int64(nil), data.GetElementIndices().GetData()...)}
	}
	return out
}

// rowIndex returns the map from row key to row index, building it on first
// use.
func (sub *stashedSubResult) rowIndex() map[virtualColumnRowKey]int {
	if sub.rows != nil {
		return sub.rows
	}
	keys := searchRowKeys(sub.identity, sub.elementLevel)
	sub.rows = make(map[virtualColumnRowKey]int, len(keys))
	for row, key := range keys {
		if _, ok := sub.rows[key]; !ok {
			sub.rows[key] = row
		}
		if sub.elementLevel {
			rowKey := virtualColumnRowKey{query: key.query, pk: key.pk}
			if _, ok := sub.rows[rowKey]; !ok {
				sub.rows[rowKey] = row
			}
		}
	}
	return sub.rows
}

// sameRows reports whether result holds exactly the captured rows in the
// captured order, so that row i of result is row i of the captured columns.
func (sub *stashedSubResult) sameRows(result *schemapb.SearchResultData) bool {
	if (result.GetElementIndices() != nil) != sub.elementLevel ||
		!slices.Equal(result.GetTopks(), sub.identity.GetTopks()) ||
		!slices.Equal(result.GetElementIndices().GetData(), sub.identity.GetElementIndices().GetData()) {
		return false
	}
	switch ids := result.GetIds().GetIdField().(type) {
	case *schemapb.IDs_IntId:
		captured, ok := sub.identity.GetIds().GetIdField().(*schemapb.IDs_IntId)
		return ok && slices.Equal(ids.IntId.GetData(), captured.IntId.GetData())
	case *schemapb.IDs_StrId:
		captured, ok := sub.identity.GetIds().GetIdField().(*schemapb.IDs_StrId)
		return ok && slices.Equal(ids.StrId.GetData(), captured.StrId.GetData())
	}
	return false
}

// carry adds to result every stashed virtual column that it does not hold,
// reading the values by row key. A row is taken from the first reduced result
// that has both the column and the row; a row found in none fails the
// request.
func (s *virtualColumnStash) carry(result *schemapb.SearchResultData) error {
	if s == nil || result == nil || typeutil.GetSizeOfIDs(result.GetIds()) == 0 {
		return nil
	}
	present := make(map[int64]bool, len(result.GetFieldsData()))
	for _, fd := range result.GetFieldsData() {
		present[fd.GetFieldId()] = true
	}
	total := typeutil.GetSizeOfIDs(result.GetIds())
	// The keys of the result's rows, computed only when a column cannot be
	// matched by position.
	var rowKeys []virtualColumnRowKey
	sameRows := make(map[*stashedSubResult]bool, len(s.subResults))
	for _, id := range s.columnIDs {
		if present[id] {
			continue
		}
		var template *schemapb.FieldData
		var source *stashedSubResult
		for _, sub := range s.subResults {
			if fd := sub.columns[id]; fd != nil {
				template, source = fd, sub
				break
			}
		}
		if template == nil {
			// No reduced result carries the column; the presence check that
			// follows the pipeline reports it.
			continue
		}
		// The usual case of a plain Search: no node after the reduce
		// reordered or dropped rows, so the column is taken as it is.
		same, checked := sameRows[source]
		if !checked {
			same = source.sameRows(result)
			sameRows[source] = same
		}
		if same {
			if out := copyVirtualColumnPrefix(template, id, total); out != nil {
				result.FieldsData = append(result.FieldsData, out)
				continue
			}
		}
		if rowKeys == nil {
			rowKeys = searchRowKeys(result, result.GetElementIndices() != nil)
		}
		locate := func(i int, key virtualColumnRowKey) (*schemapb.FieldData, int, error) {
			for _, sub := range s.subResults {
				fd := sub.columns[id]
				if fd == nil {
					continue
				}
				if row, ok := sub.rowIndex()[key]; ok {
					return fd, row, nil
				}
			}
			return nil, 0, merr.WrapErrServiceInternalMsg("virtual column %d: result row %d is not in the reduced search result", id, i)
		}
		out := &schemapb.FieldData{Type: template.GetType(), FieldId: id}
		switch template.GetScalars().GetData().(type) {
		case *schemapb.ScalarField_LongData:
			values := make([]int64, len(rowKeys))
			for i, key := range rowKeys {
				fd, row, err := locate(i, key)
				if err != nil {
					return err
				}
				data := fd.GetScalars().GetLongData().GetData()
				if row >= len(data) {
					return merr.WrapErrServiceInternalMsg("virtual column %d holds %d values, row %d requested", id, len(data), row)
				}
				values[i] = data[row]
			}
			out.Field = &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}},
			}}
		case *schemapb.ScalarField_FloatData:
			values := make([]float32, len(rowKeys))
			for i, key := range rowKeys {
				fd, row, err := locate(i, key)
				if err != nil {
					return err
				}
				data := fd.GetScalars().GetFloatData().GetData()
				if row >= len(data) {
					return merr.WrapErrServiceInternalMsg("virtual column %d holds %d values, row %d requested", id, len(data), row)
				}
				values[i] = data[row]
			}
			out.Field = &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: values}},
			}}
		default:
			return merr.WrapErrServiceInternalMsg("virtual column %d has an unexpected column type %s", id, template.GetType().String())
		}
		result.FieldsData = append(result.FieldsData, out)
	}
	return nil
}

// copyVirtualColumnPrefix returns a column holding the first total values of
// column, or nil when column is shorter than that or not an Int64 or Float
// column.
func copyVirtualColumnPrefix(column *schemapb.FieldData, id int64, total int) *schemapb.FieldData {
	out := &schemapb.FieldData{Type: column.GetType(), FieldId: id}
	switch data := column.GetScalars().GetData().(type) {
	case *schemapb.ScalarField_LongData:
		values := data.LongData.GetData()
		if len(values) < total {
			return nil
		}
		out.Field = &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: append([]int64(nil), values[:total]...)}},
		}}
	case *schemapb.ScalarField_FloatData:
		values := data.FloatData.GetData()
		if len(values) < total {
			return nil
		}
		out.Field = &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: append([]float32(nil), values[:total]...)}},
		}}
	default:
		return nil
	}
	return out
}

// overwriteScoresWithDistance implements "$distance AS distance": the scores
// of the result, which every client shows as the built-in similarity value of
// a hit, are replaced by the raw distance column. The column itself stays in
// fields_data.
func (p *outputProjection) overwriteScoresWithDistance(result *schemapb.SearchResultData) {
	if p == nil || result == nil {
		return
	}
	for _, v := range p.virtualItems {
		if v.column != planparserv2.VirtualColumnDistance || v.argKind != planparserv2.VirtualColumnNoArg || v.name != searchBuiltinDistanceName {
			continue
		}
		for _, fd := range result.GetFieldsData() {
			if fd.GetFieldId() != v.id {
				continue
			}
			distances := fd.GetScalars().GetFloatData().GetData()
			if len(distances) == len(result.GetScores()) {
				result.Scores = append(make([]float32, 0, len(distances)), distances...)
			}
			return
		}
	}
}

// floatColumnIDs returns the output IDs of the $score and $distance columns of
// a single-vector Search.
func (p *outputProjection) floatColumnIDs() []int64 {
	if p == nil {
		return nil
	}
	var ids []int64
	for _, v := range p.virtualItems {
		if v.argKind != planparserv2.VirtualColumnNoArg {
			continue
		}
		if v.column == planparserv2.VirtualColumnScore || v.column == planparserv2.VirtualColumnDistance {
			ids = append(ids, v.id)
		}
	}
	return ids
}

// roundVirtualFloatColumns applies round_decimal to the Float virtual columns
// that came from the QueryNodes, as the end of the pipeline does for Scores.
func roundVirtualFloatColumns(result *schemapb.SearchResultData, columnIDs []int64, roundDecimal int64) {
	if result == nil || roundDecimal < 0 || len(columnIDs) == 0 {
		return
	}
	for _, fd := range result.GetFieldsData() {
		if !lo.Contains(columnIDs, fd.GetFieldId()) {
			continue
		}
		values := fd.GetScalars().GetFloatData().GetData()
		for i, value := range values {
			values[i] = roundScore(value, roundDecimal)
		}
	}
}

// hasSubRequestColumns reports whether the request has an argument form such
// as $score(x).
func (p *outputProjection) hasSubRequestColumns() bool {
	if p == nil {
		return false
	}
	for _, v := range p.virtualItems {
		if v.argKind != planparserv2.VirtualColumnNoArg {
			return true
		}
	}
	return false
}

// subRequestTarget describes one hybrid sub-request for argument resolution.
type subRequestTarget struct {
	annsField string
	isBM25    bool
}

// resolveSubRequests binds the argument of every argument form to a hybrid
// sub-request: a vector field name, which must be searched by exactly one
// sub-request, or a zero-based position.
func (p *outputProjection) resolveSubRequests(targets []subRequestTarget) error {
	if p == nil {
		return nil
	}
	for _, v := range p.virtualItems {
		switch v.argKind {
		case planparserv2.VirtualColumnNoArg:
			continue
		case planparserv2.VirtualColumnArgIndex:
			if v.argIndex >= int64(len(targets)) {
				return merr.WrapErrParameterInvalidMsg("virtual column %s: the request has %d sub-requests, positions start at 0", v.text(), len(targets))
			}
			v.subRequest = int(v.argIndex)
		case planparserv2.VirtualColumnArgField:
			match := -1
			for i, target := range targets {
				if target.annsField != v.argField {
					continue
				}
				if match >= 0 {
					return merr.WrapErrParameterInvalidMsg("virtual column %s: more than one sub-request searches field %s; select one by position, for example %s(%d)",
						v.text(), v.argField, v.column, match)
				}
				match = i
			}
			if match < 0 {
				return merr.WrapErrParameterInvalidMsg("virtual column %s: no sub-request searches field %s", v.text(), v.argField)
			}
			v.subRequest = match
		}
		if v.column == planparserv2.VirtualColumnDistance && targets[v.subRequest].isBM25 {
			return merr.WrapErrParameterInvalidMsg("virtual column %s is not available: sub-request %d is a full-text search, and BM25 is a relevance score, not a vector distance; use $score(%d)",
				v.text(), v.subRequest, v.subRequest)
		}
	}
	return nil
}

// resolveSingleSearchArguments handles argument forms in a Search with one
// vector field. $distance(x) is accepted when x is that field or position 0
// and then means $distance; the other argument forms need sub-requests.
func (p *outputProjection) resolveSingleSearchArguments(annsField string) error {
	if p == nil {
		return nil
	}
	for _, v := range p.virtualItems {
		if v.argKind == planparserv2.VirtualColumnNoArg {
			continue
		}
		if v.column != planparserv2.VirtualColumnDistance {
			return merr.WrapErrParameterInvalidMsg("virtual column %s is only available in hybrid search", v.text())
		}
		matches := (v.argKind == planparserv2.VirtualColumnArgIndex && v.argIndex == 0) ||
			(v.argKind == planparserv2.VirtualColumnArgField && v.argField == annsField)
		if !matches {
			return merr.WrapErrParameterInvalidMsg("virtual column %s: the request searches field %s only; use $distance, $distance(%s) or $distance(0)", v.text(), annsField, annsField)
		}
		v.argKind = planparserv2.VirtualColumnNoArg
	}
	// One vector field: the request's own $distance items carry the value.
	p.hiddenDistance = false
	return nil
}

// appendSubRequestColumns adds one nullable column per argument form of a
// hybrid search. A row that sub-request x did not return has NULL: the value
// is the one the sub-search produced and the fusion consumed, so there is
// none to report for such a row.
func (p *outputProjection) appendSubRequestColumns(result *schemapb.SearchResultData, stash *virtualColumnStash) error {
	if !p.hasSubRequestColumns() || result == nil {
		return nil
	}
	rowKeys := searchRowKeys(result, result.GetElementIndices() != nil)
	for _, v := range p.virtualItems {
		if v.argKind == planparserv2.VirtualColumnNoArg {
			continue
		}
		if stash == nil || v.subRequest >= len(stash.subResults) {
			if len(rowKeys) == 0 {
				result.FieldsData = append(result.FieldsData, emptyVirtualColumn(v))
				continue
			}
			return merr.WrapErrServiceInternalMsg("virtual column %s: sub-request %d has no reduced result", v.name, v.subRequest)
		}
		sub := stash.subResults[v.subRequest]
		rows := sub.rowIndex()
		valid := make([]bool, len(rowKeys))
		fd := &schemapb.FieldData{Type: v.dataType, FieldName: v.name, FieldId: v.id}
		if v.column == planparserv2.VirtualColumnRank {
			values := make([]int64, len(rowKeys))
			for i, key := range rowKeys {
				if row, ok := rows[key]; ok && row < len(sub.ranks) {
					values[i], valid[i] = sub.ranks[row], true
				}
			}
			fd.Field = &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}},
			}}
		} else {
			source := sub.scores
			if v.column == planparserv2.VirtualColumnDistance && sub.rewritten {
				// The sub-request's scores were rewritten on the QueryNode;
				// its raw distance travels in the hidden column.
				hidden := sub.columns[p.hiddenDistanceID()]
				if hidden == nil && len(sub.scores) > 0 {
					return merr.WrapErrServiceInternalMsg("virtual column %s: sub-request %d returned no raw distance", v.name, v.subRequest)
				}
				source = hidden.GetScalars().GetFloatData().GetData()
			}
			values := make([]float32, len(rowKeys))
			for i, key := range rowKeys {
				if row, ok := rows[key]; ok && row < len(source) {
					values[i], valid[i] = source[row], true
				}
			}
			fd.Field = &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: values}},
			}}
		}
		typeutil.SetFieldDataValidData(fd, valid)
		result.FieldsData = append(result.FieldsData, fd)
	}
	return nil
}
