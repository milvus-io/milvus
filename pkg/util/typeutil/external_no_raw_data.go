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

package typeutil

import (
	"cmp"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// PrepareNoRawDataCreationProperties validates the creation request and schema
// no-raw-data properties, enforces preserveFieldID compatibility, and
// canonicalizes the policy properties onto schema.
func PrepareNoRawDataCreationProperties(schema *schemapb.CollectionSchema, properties []*commonpb.KeyValuePair, preserveFieldID bool) (bool, error) {
	mode, err := common.GetExternalCollectionNoRawDataMode(properties)
	if err != nil {
		return false, err
	}
	schemaMode, err := common.GetExternalCollectionNoRawDataMode(schema.GetProperties())
	if err != nil {
		return false, err
	}
	reqFrozen, err := common.GetExternalCollectionNoRawDataFrozen(properties)
	if err != nil {
		return false, err
	}
	schemaFrozen, err := common.GetExternalCollectionNoRawDataFrozen(schema.GetProperties())
	if err != nil {
		return false, err
	}
	if reqFrozen != "" || schemaFrozen != "" {
		return false, merr.WrapErrParameterInvalidMsg("cannot set %s at collection creation; refresh data and build required indexes before freezing", common.ExternalCollectionNoRawDataFrozenKey)
	}
	if preserveFieldID && (mode == "true" || schemaMode == "true") {
		return false, merr.WrapErrParameterInvalidMsg("no-raw-data mode does not support preserving field IDs during snapshot restore")
	}
	if schemaMode != "" && (schemaMode == "true") != (mode == "true") {
		return false, merr.WrapErrParameterInvalidMsg("schema %s does not match the creation request", common.ExternalCollectionNoRawDataModeKey)
	}
	enabled := mode == "true"
	canonicalizeNoRawDataCreationProperties(schema, properties)
	return enabled, nil
}

// canonicalizeNoRawDataCreationProperties overlays the policy properties
// before normalization, leaving other schema properties to their usual checks.
func canonicalizeNoRawDataCreationProperties(schema *schemapb.CollectionSchema, properties []*commonpb.KeyValuePair) {
	if schema == nil {
		return
	}
	isPolicyProperty := func(property *commonpb.KeyValuePair) bool {
		return property.GetKey() == common.ExternalCollectionNoRawDataModeKey
	}
	schema.Properties = slices.DeleteFunc(slices.Clone(schema.GetProperties()), isPolicyProperty)
	for _, property := range properties {
		if isPolicyProperty(property) {
			schema.Properties = append(schema.Properties, property)
		}
	}
}

// IsExternalCollectionNoRawDataMode reads the creation policy from a validated schema.
func IsExternalCollectionNoRawDataMode(schema *schemapb.CollectionSchema) bool {
	mode, _ := common.GetExternalCollectionNoRawDataMode(schema.GetProperties())
	return mode == "true"
}

// IsExternalCollectionNoRawDataFrozen reports whether the no-raw-data
// collection has passed the Freeze gate and entered immutable serving state.
func IsExternalCollectionNoRawDataFrozen(schema *schemapb.CollectionSchema) bool {
	return common.IsExternalCollectionNoRawDataFrozenProps(schema.GetProperties())
}

// ValidateNoRawDataNotFrozen rejects mutating operations on a frozen
// no-raw-data collection.
func ValidateNoRawDataNotFrozen(schema *schemapb.CollectionSchema, op string) error {
	return common.ValidateNoRawDataPropsNotFrozen(schema.GetProperties(), op)
}

// ValidateNoRawDataFrozenForLoad requires a no-raw-data collection to be frozen
// before it can be loaded for serving.
func ValidateNoRawDataFrozenForLoad(schema *schemapb.CollectionSchema) error {
	if IsExternalCollectionNoRawDataMode(schema) && !IsExternalCollectionNoRawDataFrozen(schema) {
		return merr.WrapErrParameterInvalidMsg(
			"no-raw-data collection must be frozen (set %s=true via alter collection) before loading",
			common.ExternalCollectionNoRawDataFrozenKey,
		)
	}
	return nil
}

// IsSourceLocationField must not reinterpret an ordinary same-named field.
func IsSourceLocationField(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema) bool {
	if field.GetName() != common.SourceLocationFieldName || !IsExternalCollectionNoRawDataMode(schema) {
		return false
	}
	params := field.GetTypeParams()
	return field.GetDataType() == schemapb.DataType_VarChar && !field.GetNullable() &&
		field.GetExternalField() == "" && !field.GetIsPrimaryKey() && !field.GetAutoID() &&
		!field.GetIsPartitionKey() && !field.GetIsClusteringKey() && !field.GetIsDynamic() &&
		!field.GetIsFunctionOutput() && field.GetDefaultValue() == nil &&
		len(params) == 1 && params[0].GetKey() == common.MaxLengthKey &&
		params[0].GetValue() == strconv.Itoa(common.SourceLocationMaxLength)
}

// IsSourceLocationField identifies the builtin using this helper's schema.
func (helper *SchemaHelper) IsSourceLocationField(field *schemapb.FieldSchema) bool {
	return IsSourceLocationField(helper.schema, field)
}

// ValidateNoRawDataRefresh validates the effective source tuple the job will
// read, falling back to the collection schema when omitted.
func ValidateNoRawDataRefresh(schema *schemapb.CollectionSchema, source, spec string) error {
	if !IsExternalCollectionNoRawDataMode(schema) {
		return nil
	}
	source = cmp.Or(source, schema.GetExternalSource())
	spec = cmp.Or(spec, schema.GetExternalSpec())
	return ValidateNoRawDataExternalSourceAndSpec(source, spec)
}

// ValidateNoRawDataExternalSourceAndSpec checks the effective source tuple for
// no-raw-data mode. Credentials and endpoint resolution use the usual paths.
func ValidateNoRawDataExternalSourceAndSpec(source, externalSpec string) error {
	if source == "" || externalSpec == "" {
		return merr.WrapErrParameterInvalidMsg("no-raw-data mode requires an explicit Parquet external source and spec")
	}
	spec, err := specutil.ParseExternalSpec(externalSpec)
	if err != nil {
		return err
	}
	if spec.Format != specutil.FormatParquet {
		return merr.WrapErrParameterInvalidMsg("no-raw-data mode only supports Parquet external collections")
	}
	if err := externalspec.ValidateExternalSource(source); err != nil {
		return err
	}
	if strings.ContainsAny(source, "?#") {
		return merr.WrapErrParameterInvalidMsg("no-raw-data mode requires an external_source URI without a query or fragment")
	}
	if err := validateNoRawDataExternalURI(source); err != nil {
		return err
	}
	return nil
}

// validateNoRawDataExternalURI aligns Go admission with C++ arrow::util::Uri::Parse
// (RFC 3986 ASCII grammar) so persisted URIs cannot fail Segcore Schema::ParseFrom on load.
func validateNoRawDataExternalURI(source string) error {
	sep := strings.Index(source, "://")
	if sep < 0 {
		return merr.WrapErrParameterInvalidMsg("external_source must contain '://'")
	}
	hostBegin := sep + 3
	pathBegin := strings.IndexByte(source[hostBegin:], '/')
	authority := source[hostBegin:]
	path := ""
	if pathBegin >= 0 {
		authority = source[hostBegin : hostBegin+pathBegin]
		path = source[hostBegin+pathBegin:]
	}
	if authority == "" || strings.ContainsRune(authority, '@') {
		return merr.WrapErrParameterInvalidMsg("external_source has invalid authority")
	}
	// Reject authority forms accepted by Go's net/url.Parse for non-http(s)
	// schemes but rejected by C++ arrow::util::Uri::Parse (RFC 3986 uriparser):
	// multiple colons in reg-name, stray brackets, and RFC 6874 IPv6 zone IDs.
	if strings.HasPrefix(authority, "[") {
		closeBracket := strings.IndexByte(authority, ']')
		if closeBracket <= 1 || strings.Count(authority, "[") != 1 || strings.Count(authority, "]") != 1 {
			return merr.WrapErrParameterInvalidMsg("external_source has invalid bracketed host")
		}
		if strings.ContainsRune(authority[:closeBracket+1], '%') {
			return merr.WrapErrParameterInvalidMsg("external_source IPv6 literal must not contain zone ID or percent-encoding")
		}
		if addr, err := netip.ParseAddr(authority[1:closeBracket]); err != nil || !addr.Is6() {
			return merr.WrapErrParameterInvalidMsg("external_source has invalid bracketed host")
		}
		rest := authority[closeBracket+1:]
		if rest != "" && (!strings.HasPrefix(rest, ":") || strings.Count(rest, ":") != 1) {
			return merr.WrapErrParameterInvalidMsg("external_source has invalid port syntax after IPv6 literal")
		}
	} else {
		if strings.ContainsAny(authority, "[]") {
			return merr.WrapErrParameterInvalidMsg("external_source host contains unescaped bracket characters")
		}
		if strings.Count(authority, ":") > 1 {
			return merr.WrapErrParameterInvalidMsg("external_source authority contains multiple colons")
		}
	}
	parsed, err := url.Parse(source)
	if err != nil || parsed.User != nil || parsed.Hostname() == "" {
		return merr.WrapErrParameterInvalidMsg("external_source must contain a non-empty host")
	}
	if strings.HasSuffix(parsed.Host, ":") {
		return merr.WrapErrParameterInvalidMsg("external_source contains empty port")
	}
	if port := parsed.Port(); port != "" {
		portNumber, err := strconv.Atoi(port)
		if err != nil || portNumber < 1 || portNumber > 65535 {
			return merr.WrapErrParameterInvalidMsg("external_source contains invalid port %q", port)
		}
	}
	for i := 0; i < len(source); i++ {
		b := source[i]
		if b < 0x21 || b > 0x7E {
			return merr.WrapErrParameterInvalidMsg("external_source must contain only printable ASCII characters without spaces (percent-encode special or non-ASCII characters)")
		}
		switch b {
		case '<', '>', '"', '{', '}', '|', '\\', '^', '`':
			return merr.WrapErrParameterInvalidMsg("external_source contains disallowed RFC 3986 character %q (percent-encode it)", b)
		case '%':
			if i+2 >= len(source) || !isHexDigit(source[i+1]) || !isHexDigit(source[i+2]) {
				return merr.WrapErrParameterInvalidMsg("external_source contains invalid percent-encoding at offset %d", i)
			}
		}
	}
	if strings.ContainsAny(path, "[]") {
		return merr.WrapErrParameterInvalidMsg("external_source path contains unescaped bracket characters")
	}
	return nil
}

func isHexDigit(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

// ValidateNoRawDataCollectionSchema validates the policy before external normalization mutates fields.
func ValidateNoRawDataCollectionSchema(schema *schemapb.CollectionSchema) error {
	mode, err := common.GetExternalCollectionNoRawDataMode(schema.GetProperties())
	if err != nil || mode != "true" {
		return err
	}
	if !IsExternalCollection(schema) {
		return merr.WrapErrParameterInvalidMsg("no-raw-data mode requires an external collection with mapped fields")
	}
	if err := ValidateNoRawDataExternalSourceAndSpec(schema.GetExternalSource(), schema.GetExternalSpec()); err != nil {
		return err
	}
	if schema.GetEnableDynamicField() {
		return merr.WrapErrParameterInvalidMsg("no-raw-data mode does not support dynamic fields")
	}
	if len(schema.GetStructArrayFields()) > 0 {
		return merr.WrapErrParameterInvalidMsg("no-raw-data mode does not support struct array fields")
	}
	var builtin *schemapb.FieldSchema
	for _, field := range schema.GetFields() {
		if field.GetDataType() == schemapb.DataType_SparseFloatVector || field.GetDataType() == schemapb.DataType_ArrayOfVector {
			return merr.WrapErrParameterInvalidMsg("no-raw-data mode does not support vector field %q of type %s", field.GetName(), field.GetDataType().String())
		}
		if field.GetName() != common.SourceLocationFieldName {
			continue
		}
		if builtin != nil || !IsSourceLocationField(schema, field) {
			return merr.WrapErrParameterInvalidMsg("invalid %s builtin definition", common.SourceLocationFieldName)
		}
		builtin = field
	}
	if builtin == nil {
		return merr.WrapErrParameterInvalidMsg("no-raw-data mode requires the %s builtin", common.SourceLocationFieldName)
	}
	id := builtin.GetFieldID()
	for _, fn := range schema.GetFunctions() {
		if slices.Contains(fn.GetInputFieldNames(), common.SourceLocationFieldName) ||
			slices.Contains(fn.GetOutputFieldNames(), common.SourceLocationFieldName) ||
			(id != 0 && (slices.Contains(fn.GetInputFieldIds(), id) || slices.Contains(fn.GetOutputFieldIds(), id))) {
			return merr.WrapErrParameterInvalidMsg("function %q cannot reference the %s builtin", fn.GetName(), common.SourceLocationFieldName)
		}
	}
	return nil
}
