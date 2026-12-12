package frontend

import (
	"fmt"
	"strconv"

	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/model"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type PKRead struct {
	Query      *milvuspb.QueryRequest
	search     *milvuspb.SearchRequest
	meta       *model.CollectionMeta
	inputCount int
	field      string
	pk         *schemapb.FieldSchema
	bm25       bool
}

type PackedSearch struct {
	Request   *milvuspb.SearchRequest
	ValidData []bool
}

func validateIDsType(pkField *schemapb.FieldSchema, ids *schemapb.IDs) error {
	if ids == nil {
		return nil
	}

	pkType := pkField.GetDataType()
	switch pkType {
	case schemapb.DataType_Int64:
		if ids.GetIntId() == nil {
			return merr.WrapErrParameterInvalid("int64 IDs", "got other type",
				"primary key is int64, but IDs type mismatch")
		}
	case schemapb.DataType_VarChar:
		if ids.GetStrId() == nil {
			return merr.WrapErrParameterInvalid("string IDs", "got other type",
				"primary key is varchar, but IDs type mismatch")
		}
	default:
		return merr.WrapErrParameterInvalid("int64 or varchar", pkType.String(),
			fmt.Sprintf("unsupported primary key type: %s", pkType.String()))
	}

	return nil
}

func PlanSearchByPK(src *milvuspb.SearchRequest, collectionInfo *model.CollectionMeta) (*PKRead, error) {
	request := proto.CloneOf(src)
	ids := request.GetIds()
	if err := common.CheckNamespaceUnsupported(request.Namespace); err != nil {
		return nil, err
	}
	if len(request.SubReqs) > 0 {
		return nil, merr.WrapErrParameterInvalidMsg("search by IDs is not supported for hybrid search")
	}
	if requestedCollectionID, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(CollectionID, request.SearchParams); ok {
		requestedID, err := strconv.ParseInt(requestedCollectionID, 0, 64)
		if err != nil {
			return nil, merr.WrapErrParameterInvalid("int value for collection_id", requestedCollectionID,
				"value for collection id is invalid")
		}
		if requestedID != collectionInfo.CollectionID {
			return nil, merr.WrapErrParameterInvalidMsg(
				"collection id %d is not consistent with resolved collection %d", requestedID, collectionInfo.CollectionID)
		}
	}
	// Keep the internal Query and final Search on the collection resolved during
	// preflight, even if the input alias is repointed.
	collectionID := strconv.FormatInt(collectionInfo.CollectionID, 10)
	if _, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(CollectionID, request.SearchParams); !ok {
		request.SearchParams = append(request.SearchParams, &commonpb.KeyValuePair{Key: CollectionID, Value: collectionID})
	}
	if collectionInfo.DBName != "" {
		request.DbName = collectionInfo.DBName
	}
	request.CollectionName = collectionInfo.Schema.GetName()

	// Check for duplicate IDs (fail fast before query)
	inputIDsCount := typeutil.GetSizeOfIDs(ids)
	checker, err := typeutil.NewIDsChecker(ids)
	if err != nil {
		return nil, err
	}
	if checker.Size() != inputIDsCount {
		return nil, merr.WrapErrParameterInvalidMsg("duplicate IDs found in search request")
	}

	// Get anns_field from search params, or infer from schema if only one vector field exists
	annsFieldName, err := funcutil.GetAttrByKeyFromRepeatedKV(AnnsFieldKey, request.SearchParams)
	if err != nil || annsFieldName == "" {
		vecFields := typeutil.GetVectorFieldSchemas(collectionInfo.Schema.CollectionSchema)
		if len(vecFields) == 0 {
			return nil, merr.WrapErrParameterInvalidMsg("collection %s has no vector field, search is not supported", request.GetCollectionName())
		}
		if enableMultipleVectorFields && len(vecFields) > 1 {
			return nil, merr.WrapErrParameterInvalid("valid anns_field in search_params", "missing",
				"multiple vector fields exist, please specify anns_field in search_params")
		}
		annsFieldName = vecFields[0].Name
	}

	annField := typeutil.GetFieldByName(collectionInfo.Schema.CollectionSchema, annsFieldName)
	if annField == nil {
		// annsFieldName comes from the user's search request; a missing field is
		// the user's input error.
		return nil, merr.WrapErrAsInputError(merr.WrapErrFieldNotFound(annsFieldName, "vector field not found in schema"))
	}

	if annField.GetDataType() == schemapb.DataType_ArrayOfVector {
		return nil, merr.WrapErrParameterInvalidMsg("array of vector is not supported for search by IDs")
	}

	// Check if this is a BM25 function-based search
	bm25Function, isBM25Search := GetBM25FunctionOfAnnsField(annField.GetFieldID(), collectionInfo.Schema.Functions)

	// For BM25 search, we need to fetch text field; for vector search, we need vector field
	var fieldToFetch string
	if isBM25Search {
		// BM25 search: fetch the input text field of the BM25 function
		if len(bm25Function.InputFieldNames) == 0 {
			return nil, merr.WrapErrParameterInvalidMsg("BM25 function has no input field")
		}
		fieldToFetch = bm25Function.InputFieldNames[0]
	} else {
		// Vector search: validate and fetch the vector field
		if !typeutil.IsVectorType(annField.GetDataType()) {
			return nil, merr.WrapErrParameterInvalidMsg("field (%s) to search is not of vector data type", annsFieldName)
		}
		fieldToFetch = annsFieldName
	}

	// Get primary key field
	pkField, err := collectionInfo.Schema.GetPkField()
	if err != nil {
		return nil, err
	}

	// Validate IDs type matches primary key type
	if err := validateIDsType(pkField, ids); err != nil {
		return nil, err
	}

	queryReq := &milvuspb.QueryRequest{
		Base:                  request.Base,
		DbName:                request.DbName,
		CollectionName:        request.CollectionName,
		QueryParams:           []*commonpb.KeyValuePair{{Key: CollectionID, Value: collectionID}},
		OutputFields:          []string{pkField.GetName(), fieldToFetch},
		PartitionNames:        request.PartitionNames,
		TravelTimestamp:       request.TravelTimestamp,
		GuaranteeTimestamp:    request.GuaranteeTimestamp,
		ConsistencyLevel:      request.ConsistencyLevel,
		UseDefaultConsistency: request.UseDefaultConsistency,
	}

	return &PKRead{Query: queryReq, search: request, meta: collectionInfo, inputCount: inputIDsCount, field: fieldToFetch, pk: pkField, bm25: isBM25Search}, nil
}

func (p *PKRead) Pack(queryResult *milvuspb.QueryResults) (*PackedSearch, error) {
	request := proto.CloneOf(p.search)
	pkField, inputIDsCount, ids, collectionInfo, fieldToFetch, isBM25Search := p.pk, p.inputCount, p.search.GetIds(), p.meta, p.field, p.bm25
	// Extract primary key field to check result count
	pkFieldData := lo.FindOrElse(queryResult.GetFieldsData(), nil, func(f *schemapb.FieldData) bool {
		return f.GetFieldName() == pkField.GetName()
	})

	if pkFieldData == nil {
		return nil, merr.WrapErrFieldNotFound(pkField.GetName(), "primary key field not found in query result")
	}

	// Check if the returned pk count matches the input IDs count
	returnedPKCount := typeutil.GetPKSize(pkFieldData)
	if returnedPKCount != inputIDsCount {
		// Find which IDs are missing
		returnedPKSet := make(map[interface{}]struct{})
		switch pkFieldData.GetType() {
		case schemapb.DataType_Int64:
			for _, pk := range pkFieldData.GetScalars().GetLongData().GetData() {
				returnedPKSet[pk] = struct{}{}
			}
		case schemapb.DataType_VarChar:
			for _, pk := range pkFieldData.GetScalars().GetStringData().GetData() {
				returnedPKSet[pk] = struct{}{}
			}
		}

		var missingIDs []interface{}
		switch ids.GetIdField().(type) {
		case *schemapb.IDs_IntId:
			for _, id := range ids.GetIntId().GetData() {
				if _, exists := returnedPKSet[id]; !exists {
					missingIDs = append(missingIDs, id)
				}
			}
		case *schemapb.IDs_StrId:
			for _, id := range ids.GetStrId().GetData() {
				if _, exists := returnedPKSet[id]; !exists {
					missingIDs = append(missingIDs, id)
				}
			}
		}

		return nil, merr.WrapErrParameterInvalidMsg(
			"some of the provided primary key IDs do not exist: missing IDs = %v", missingIDs)
	}

	// The query pipeline merges per-segment results by primary key ascending
	// (queryutil.NewSortAndCheckPKOperator), while search treats the Nq
	// dimension positionally: result block N belongs to ids[N]. Reorder the
	// rows into the requested ID order first, so both the vectors packed into
	// the placeholder group and the validData returned below follow it.
	pkOffset := make(map[any]int, returnedPKCount)
	pkItr := typeutil.GetDataIterator(pkFieldData)
	for i := 0; i < returnedPKCount; i++ {
		pkOffset[pkItr(i)] = i
	}
	orderedFieldsData, err := PickFieldData(ids, pkOffset, queryResult.GetFieldsData(),
		collectionInfo.Schema.CollectionSchema, collectionInfo.CollectionID)
	if err != nil {
		return nil, err
	}

	// Extract the field data from query result
	// For BM25: extract text field; for vector search: extract vector field
	fieldData := lo.FindOrElse(orderedFieldsData, nil, func(f *schemapb.FieldData) bool {
		return f.GetFieldName() == fieldToFetch || f.GetType() == schemapb.DataType_ArrayOfStruct
	})

	if fieldData == nil {
		return nil, merr.WrapErrFieldNotFound(fieldToFetch, "field not found in query result")
	}

	// validData is per requested ID: one entry per row, in request order.
	validData := typeutil.GetFieldDataValidData(fieldData)

	// The placeholder group must hold only the rows that can be searched, one
	// per true entry of validData, since adjustSearchResultsForNullVectors
	// re-expands the result blocks from that count. A nullable vector column
	// already carries no payload for a null row, but a nullable scalar column
	// keeps a zero-value slot for it, so the BM25 text has to be compacted here
	// or a null row would be searched as an empty string and shift every
	// following result block by one.
	if isBM25Search && len(validData) > 0 {
		strs := fieldData.GetScalars().GetStringData().GetData()
		compact := make([]string, 0, len(strs))
		for i, str := range strs {
			if validData[i] {
				compact = append(compact, str)
			}
		}
		fieldData = &schemapb.FieldData{
			FieldName: fieldData.GetFieldName(),
			FieldId:   fieldData.GetFieldId(),
			Type:      fieldData.GetType(),
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{Data: compact},
					},
				},
			},
		}
	}

	// For BM25: converts VarChar to VarChar placeholder (text input for BM25 function)
	// For vector search: converts vector to vector placeholder
	placeholderBytes, vectorCount, err := funcutil.FieldDataToPlaceholderGroupBytesWithCount(fieldData)
	if err != nil {
		return nil, err
	}

	request.Nq = int64(vectorCount)

	// Transform request: replace IDs with PlaceholderGroup
	// Now the request is ready for normal search pipeline
	request.SearchInput = &milvuspb.SearchRequest_PlaceholderGroup{
		PlaceholderGroup: placeholderBytes,
	}

	return &PackedSearch{Request: request, ValidData: validData}, nil
}

func RestoreNullVectors(results *milvuspb.SearchResults, validData []bool) {
	resultData := results.Results
	count := int64(len(validData))
	resultData.NumQueries = count

	newTopks := make([]int64, count)
	resultIdx := 0
	for i, isValid := range validData {
		if !isValid {
			newTopks[i] = 0
		} else {
			newTopks[i] = resultData.Topks[resultIdx]
			resultIdx++
		}
	}
	resultData.Topks = newTopks
}
