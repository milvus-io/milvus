package frontend

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/fieldvalidator"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

func (t *SearchPlan) finalize(ctx context.Context, result *milvuspb.SearchResults, metricType string) error {
	var err error
	log := mlog.With(mlog.Int64("nq", t.Nq))
	result.Results.OutputFields = t.userOutputFields
	ReconstructStructFieldDataForSearch(result, t.schema.CollectionSchema)
	result.CollectionName = t.request.GetCollectionName()

	primaryFieldSchema, _ := t.schema.GetPkField()
	if t.userRequestedPkFieldExplicitly {
		result.Results.OutputFields = append(result.Results.OutputFields, primaryFieldSchema.GetName())
		var scalars *schemapb.ScalarField
		if primaryFieldSchema.GetDataType() == schemapb.DataType_Int64 {
			scalars = &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{
					LongData: result.Results.Ids.GetIntId(),
				},
			}
		} else {
			scalars = &schemapb.ScalarField{
				Data: &schemapb.ScalarField_StringData{
					StringData: result.Results.Ids.GetStrId(),
				},
			}
		}
		pkFieldData := &schemapb.FieldData{
			FieldName: primaryFieldSchema.GetName(),
			FieldId:   primaryFieldSchema.GetFieldID(),
			Type:      primaryFieldSchema.GetDataType(),
			IsDynamic: false,
			Field: &schemapb.FieldData_Scalars{
				Scalars: scalars,
			},
		}
		result.Results.FieldsData = append(result.Results.FieldsData, pkFieldData)
	}
	result.Results.PrimaryFieldName = primaryFieldSchema.GetName()
	if t.isIterator && len(t.queryInfos) == 1 && t.queryInfos[0] != nil {
		if iterInfo := t.queryInfos[0].GetSearchIteratorV2Info(); iterInfo != nil {
			bound := getLastBound(result, iterInfo.LastBound, metricType)
			hasPK, pkBytes, elemIdx := lastPageCursorState(result.Results)
			result.Results.SearchIteratorV2Results = &schemapb.SearchIteratorV2Results{
				Token:     iterInfo.GetToken(),
				LastBound: bound,
				Cursor: encodeSearchIterCursor(
					bound,
					primaryFieldSchema.GetDataType(),
					hasPK,
					pkBytes,
					elemIdx,
				),
			}
		}
	}
	if t.isIterator && !t.GetIsAdvanced() && len(t.queryInfos) > 0 && t.queryInfos[0] != nil {
		roundSearchScores(result.GetResults(), t.queryInfos[0].GetRoundDecimal())
	}

	fieldsData := result.GetResults().GetFieldsData()
	for i, fieldData := range fieldsData {
		if fieldData.Type == schemapb.DataType_Geometry {
			if err := fieldvalidator.ValidateGeometryFieldSearchResult(&fieldsData[i]); err != nil {
				log.Warn(ctx, "fail to validate geometry field search result", mlog.Err(err))
				return err
			}
		}
	}
	// Validate Geometry on all group-by columns. All internal pipeline
	// stages emit plural; runs before the legacy-wire downgrade below.
	for i, gbv := range result.GetResults().GetGroupByFieldValues() {
		if gbv != nil && gbv.GetType() == schemapb.DataType_Geometry {
			if err := fieldvalidator.ValidateGeometryFieldSearchResult(&result.Results.GroupByFieldValues[i]); err != nil {
				log.Warn(ctx, "fail to validate geometry field search result", mlog.Err(err))
				return err
			}
		}
	}

	if t.isIterator && t.request.GetGuaranteeTimestamp() == 0 {
		// first page for iteration, need to set up sessionTs for iterator
		result.SessionTs = t.MvccTimestamp
	}

	timeFields := parseTimeFields(t.request.SearchParams)
	if timeFields != nil {
		log.Debug(ctx, "extracting fields for timestamptz", mlog.Strings("fields", timeFields))
		err = ExtractFieldsFromResults(result.GetResults().GetFieldsData(), t.resolvedTimezoneStr, timeFields)
		if err != nil {
			log.Warn(ctx, "fail to extract fields for timestamptz", mlog.Err(err))
			return err
		}
	} else {
		err = TimestamptzUTC2IsoStr(result.GetResults().GetFieldsData(), t.resolvedTimezoneStr)
		if err != nil {
			log.Warn(ctx, "fail to translate timestamp", mlog.Err(err))
			return err
		}
	}

	// Legacy-wire downgrade: the old SDK only reads the singular channel
	// (GroupByFieldValue). All internal pipeline stages emit to the plural
	// channel; this is the single boundary that moves the 1-element plural
	// column back into the singular channel so old clients see the group-by
	// result. New-SDK requests leave the plural channel as-is.
	if t.legacyGroupByWire {
		if rd := result.GetResults(); rd != nil && len(rd.GetGroupByFieldValues()) == 1 {
			rd.GroupByFieldValue = rd.GroupByFieldValues[0]
			rd.GroupByFieldValues = nil
		}
	}

	log.Debug(ctx, "Search post execute done",
		mlog.Int64("collection", t.GetCollectionID()),
		mlog.Int64s("partitionIDs", t.GetPartitionIDs()))
	return nil
}
