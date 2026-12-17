package dql

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func countPlaceholderGroupNQ(placeholderGroup []byte, malformedMsg string) (int64, error) {
	rows, err := funcutil.CountPlaceholderGroupValues(placeholderGroup)
	if err != nil {
		// Let the decoder name what is wrong with the bytes. Should it accept
		// them after all, its count stands.
		group := &commonpb.PlaceholderGroup{}
		if err := proto.Unmarshal(placeholderGroup, group); err != nil {
			return 0, merr.WrapErrParameterInvalidErr(err, "%s", malformedMsg)
		}
		rows = 0
		for _, placeholder := range group.GetPlaceholders() {
			rows += int64(len(placeholder.GetValues()))
		}
	}
	return rows, nil
}

func validateDeclaredNq(declared, rows int64) error {
	if declared != 0 && declared != rows {
		return merr.WrapErrParameterInvalidMsg(
			"nq %d does not match the %d query rows in the placeholder group", declared, rows)
	}
	return nil
}

// NormalizeExecuteDQLNQ validates a plain Search and sets its quota cost
// from the actual input before any attempt enters the Search path.
func NormalizeExecuteDQLNQ(request *milvuspb.SearchRequest) error {
	if len(request.GetSubReqs()) != 0 {
		return merr.WrapErrParameterInvalidMsg("ExecuteDQL supports only ordinary Search requests")
	}
	declared := request.GetNq()
	if declared < 0 {
		return merr.WrapErrParameterInvalidMsg("nq must be nonnegative, got %d", declared)
	}
	if input, ok := request.GetSearchInput().(*milvuspb.SearchRequest_Ids); ok {
		// Charge input IDs before Search resolves them into vectors.
		nq := int64(typeutil.GetSizeOfIDs(input.Ids))
		if nq == 0 {
			return merr.WrapErrParameterInvalidMsg("search by primary key requires at least one ID")
		}
		if err := validateNQLimit(nq); err != nil {
			return err
		}
		request.Nq = nq
		return nil
	}
	nq, err := countPlaceholderGroupNQ(request.GetPlaceholderGroup(), "failed to unmarshal placeholder group")
	if err != nil {
		return err
	}
	if err := validateNQLimit(nq); err != nil {
		return err
	}
	if err := validateDeclaredNq(declared, nq); err != nil {
		return err
	}
	request.Nq = nq
	return nil
}

func GetPartitionIDs(ctx context.Context, metaCache Cache, dbName string, collectionName string, partitionNames []string) (partitionIDs []UniqueID, err error) {
	for _, tag := range partitionNames {
		if err := ValidatePartitionTag(tag, false); err != nil {
			return nil, err
		}
	}

	partitionsMap, err := metaCache.GetPartitions(ctx, dbName, collectionName)
	if err != nil {
		return nil, err
	}

	useRegexp := paramtable.Get().ProxyCfg.PartitionNameRegexp.GetAsBool()

	partitionsSet := typeutil.NewUniqueSet()
	for _, partitionName := range partitionNames {
		if useRegexp {
			// Legacy feature, use partition name as regexp
			pattern := fmt.Sprintf("^%s$", partitionName)
			re, err := regexp.Compile(pattern)
			if err != nil {
				return nil, merr.WrapErrParameterInvalidMsg("invalid partition: %s", partitionName)
			}
			var found bool
			for name, pID := range partitionsMap {
				if re.MatchString(name) {
					partitionsSet.Insert(pID)
					found = true
				}
			}
			if !found {
				return nil, merr.WrapErrParameterInvalidMsg("partition name %s not found", partitionName)
			}
		} else {
			partitionID, found := partitionsMap[partitionName]
			if !found {
				// TODO change after testcase updated: return nil, merr.WrapErrPartitionNotFound(partitionName)
				return nil, merr.WrapErrParameterInvalidMsg("partition name %s not found", partitionName)
			}
			partitionsSet.Insert(partitionID)
		}
	}
	return partitionsSet.Collect(), nil
}

func parseTimeFields(params []*commonpb.KeyValuePair) []string {
	timeFields, err := funcutil.GetAttrByKeyFromRepeatedKV(TimefieldsKey, params)
	if err != nil {
		return nil
	}
	return strings.FieldsFunc(timeFields, func(r rune) bool {
		return r == ',' || r == ' '
	})
}

type hybridSubSearch struct {
	request       *milvuspb.SubSearchRequest
	functionScore *schemapb.FunctionScore
}

// ConvertHybridSearchToSearch folds a HybridSearchRequest into the advanced
// SearchRequest shape. It drops each sub-request's function_score, which
// SubSearchRequest cannot carry; NewHybridSearchTask keeps it.
func ConvertHybridSearchToSearch(req *milvuspb.HybridSearchRequest) *milvuspb.SearchRequest {
	ret, _ := convertHybridSearch(req)
	return ret
}

func convertHybridSearch(req *milvuspb.HybridSearchRequest) (*milvuspb.SearchRequest, []hybridSubSearch) {
	ret := &milvuspb.SearchRequest{
		Base:                  req.GetBase(),
		DbName:                req.GetDbName(),
		CollectionName:        req.GetCollectionName(),
		PartitionNames:        req.GetPartitionNames(),
		OutputFields:          req.GetOutputFields(),
		SearchParams:          req.GetRankParams(),
		Namespace:             req.Namespace,
		TravelTimestamp:       req.GetTravelTimestamp(),
		GuaranteeTimestamp:    req.GetGuaranteeTimestamp(),
		Nq:                    0,
		NotReturnAllMeta:      req.GetNotReturnAllMeta(),
		ConsistencyLevel:      req.GetConsistencyLevel(),
		UseDefaultConsistency: req.GetUseDefaultConsistency(),
		SearchByPrimaryKeys:   false,
		SubReqs:               nil,
		FunctionScore:         req.FunctionScore,
		FunctionChains:        req.GetFunctionChains(),
	}

	subSearches := make([]hybridSubSearch, 0, len(req.GetRequests()))
	for _, sub := range req.GetRequests() {
		if sub == nil {
			ret.SubReqs = append(ret.SubReqs, nil)
			continue
		}
		subReq := &milvuspb.SubSearchRequest{
			Dsl:                sub.GetDsl(),
			PlaceholderGroup:   sub.GetPlaceholderGroup(),
			DslType:            sub.GetDslType(),
			SearchParams:       sub.GetSearchParams(),
			Nq:                 sub.GetNq(),
			ExprTemplateValues: sub.GetExprTemplateValues(),
			Namespace:          sub.Namespace,
			FunctionChains:     sub.GetFunctionChains(),
		}
		ret.SubReqs = append(ret.SubReqs, subReq)
		subSearches = append(subSearches, hybridSubSearch{
			request:       subReq,
			functionScore: sub.GetFunctionScore(),
		})
	}
	return ret, subSearches
}

func isIgnoreGrowing(params []*commonpb.KeyValuePair) (bool, error) {
	for _, kv := range params {
		if kv.GetKey() == IgnoreGrowingKey {
			ignoreGrowing, err := strconv.ParseBool(kv.GetValue())
			if err != nil {
				return false, merr.WrapErrParameterInvalidMsg("parse ignore growing field failed")
			}
			return ignoreGrowing, nil
		}
	}
	return false, nil
}

func MatchCountRule(outputs []string) bool {
	return len(outputs) == 1 && strings.ToLower(strings.TrimSpace(outputs[0])) == "count(*)"
}
