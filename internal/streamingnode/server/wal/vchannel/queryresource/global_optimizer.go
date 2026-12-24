package queryresource

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clusterquery"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	sharedviewquery "github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
)

type idfOracle interface {
	BuildIDFBatch(context.Context, []IDFRequest) ([]IDFResult, error)
}

type globalOptimizer struct {
	resources         *viewResources
	schema            *schemapb.CollectionSchema
	readSchema        *readSchema
	indexInfos        []*indexpb.IndexInfo
	partitionStats    map[int64]*storage.PartitionStatsSnapshot
	clusterView       *clusterquery.PinnedClusterView
	idf               idfOracle
	functionRunnerKey string
}

func (o globalOptimizer) fieldIndexType(fieldID int64) string {
	if fieldID <= 0 {
		return ""
	}
	if len(o.indexInfos) > 0 {
		return resolveSingleFieldIndexType(o.indexInfos, fieldID)
	}
	if o.readSchema != nil {
		return o.readSchema.fieldIndexType(fieldID)
	}
	return ""
}

func (o globalOptimizer) OptimizeSearch(ctx context.Context, req *internalpb.SearchRequest) (optimizer.SearchOptimization, error) {
	if o.resources != nil {
		workCtx, end, err := o.resources.begin(ctx)
		if err != nil {
			return optimizer.SearchOptimization{}, err
		}
		defer end()
		ctx = workCtx
	}
	if req == nil {
		return optimizer.SearchOptimization{}, merr.WrapErrParameterInvalid("search request", "nil")
	}
	if req.GetIsAdvanced() {
		return o.optimizeAdvancedSearch(ctx, req)
	}
	return optimizer.SearchOptimization{}, o.optimizeRequests(ctx, []*internalpb.SearchRequest{req})
}

// IDFRequest/IDFResult batch all BM25 subqueries against one aggregate state.
type IDFRequest struct {
	FieldID int64
	TFs     *schemapb.SparseFloatArray
}
type IDFResult struct {
	Vectors [][]byte
	Avgdl   float64
}

func (o globalOptimizer) optimizeAdvancedSearch(ctx context.Context, req *internalpb.SearchRequest) (optimizer.SearchOptimization, error) {
	requests, err := sharedviewquery.BuildSubSearchRequests(req)
	if err != nil {
		return optimizer.SearchOptimization{}, err
	}
	// Compact in order without losing the skipped positions in the parent.
	active := requests[:0]
	for i, sub := range req.GetSubReqs() {
		if !sub.GetSkip() {
			active = append(active, requests[i])
		}
	}
	if len(active) == 0 {
		return optimizer.SearchOptimization{Skip: true}, nil
	}
	if err := o.optimizeRequests(ctx, active); err != nil {
		return optimizer.SearchOptimization{}, err
	}
	for _, sub := range req.GetSubReqs() {
		if sub.GetSkip() {
			continue
		}
		if err := sharedviewquery.UpdateSubSearchRequest(sub, active[0], false); err != nil {
			return optimizer.SearchOptimization{}, err
		}
		active = active[1:]
	}
	return optimizer.SearchOptimization{}, nil
}

func (globalOptimizer) OptimizeRetrieve(context.Context, *internalpb.RetrieveRequest) error {
	return nil
}

func (o globalOptimizer) optimizeRequests(ctx context.Context, requests []*internalpb.SearchRequest) error {
	inputs := make([]IDFRequest, 0, len(requests))
	bm25Requests := make([]*internalpb.SearchRequest, 0, len(requests))
	for _, req := range requests {
		optimized := false
		_, err := function.GetManager().RunWithRunner(ctx, req.GetCollectionID(), o.functionRunnerKey, req.GetFieldId(), func(runner function.FunctionRunner) error {
			if runner.GetSchema().GetType() == schemapb.FunctionType_MinHash {
				if req.GetMetricType() != metric.MHJACCARD && req.GetMetricType() != metric.EMPTY {
					return merr.WrapErrParameterInvalid("MHJACCARD", req.GetMetricType(), "must use MHJACCARD metric type when searching against MinHash Function output field")
				}
				placeholder, err := function.MinHashSearchPlaceholder(req.GetPlaceholderGroup(), runner)
				if err != nil {
					return err
				}
				req.PlaceholderGroup = placeholder
				return nil
			}
			if runner.GetSchema().GetType() != schemapb.FunctionType_BM25 {
				return nil
			}
			if req.GetMetricType() != metric.BM25 && req.GetMetricType() != metric.EMPTY {
				return merr.WrapErrParameterInvalid("BM25", req.GetMetricType(), "must use BM25 metric type when searching against BM25 Function output field")
			}
			holder, err := parseBM25Placeholder(req)
			if err != nil {
				return err
			}
			tfs, err := buildBM25TermFrequency(ctx, req, holder, runner)
			if err != nil {
				return err
			}
			inputs = append(inputs, IDFRequest{FieldID: req.GetFieldId(), TFs: tfs})
			bm25Requests = append(bm25Requests, req)
			optimized = true
			return nil
		})
		if err != nil {
			return err
		}
		if !optimized && req.GetMetricType() == metric.BM25 {
			return merr.WrapErrServiceInternalMsg("BM25 function runner is not initialized for field: %d", req.GetFieldId())
		}
	}
	if len(inputs) == 0 {
		return nil
	}
	if o.idf == nil {
		return merr.WrapErrServiceInternalMsg("BM25 IDF oracle is not initialized")
	}
	results, err := o.idf.BuildIDFBatch(ctx, inputs)
	if err != nil {
		if ctx.Err() != nil {
			return merr.Wrap(ctx.Err(), "build BM25 IDF")
		}
		// Only resource failures invalidate this planning attempt. Keep unrelated
		// execution errors and caller cancellation out of the view retry path.
		if merr.IsRetryableErr(err) || status.Code(err) == codes.Unavailable || status.Code(err) == codes.DeadlineExceeded {
			err = viewerror.NewViewInvalidated("BM25 IDF resources temporarily unavailable: %s", err)
		}
		return merr.Wrap(err, "build BM25 IDF")
	}
	for i, req := range bm25Requests {
		if err := setBM25Params(req, results[i].Avgdl); err != nil {
			return err
		}
		req.PlaceholderGroup = funcutil.SparseVectorDataToPlaceholderGroupBytes(results[i].Vectors)
	}
	return nil
}

func parseBM25Placeholder(req *internalpb.SearchRequest) (*commonpb.PlaceholderValue, error) {
	pb := &commonpb.PlaceholderGroup{}
	if err := proto.Unmarshal(req.GetPlaceholderGroup(), pb); err != nil {
		return nil, merr.WrapErrParameterInvalidMsg("failed to unmarshal BM25 IDF placeholder group: %v", err)
	}
	if len(pb.Placeholders) != 1 || len(pb.Placeholders[0].Values) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("please provide varchar/text for BM25 Function based search")
	}
	holder := pb.Placeholders[0]
	if holder.Type != commonpb.PlaceholderType_VarChar {
		return nil, merr.WrapErrParameterInvalidMsg("please provide varchar/text for BM25 Function based search, got %s", holder.Type.String())
	}
	return holder, nil
}

func buildBM25TermFrequency(ctx context.Context, req *internalpb.SearchRequest, holder *commonpb.PlaceholderValue, functionRunner function.FunctionRunner) (*schemapb.SparseFloatArray, error) {
	texts := funcutil.GetVarCharFromPlaceholder(holder)
	datas := []any{texts}
	if len(functionRunner.GetInputFields()) == 2 {
		analyzerName := "default"
		if name := req.GetAnalyzerName(); name != "" {
			analyzerName = name
		}
		analyzers := make([]string, len(texts))
		for i := range texts {
			analyzers[i] = analyzerName
		}
		datas = append(datas, analyzers)
	}
	output, err := functionRunner.BatchRun(datas...)
	if err != nil {
		return nil, merr.WrapErrFunctionFailed(err, "BM25 embedding failed")
	}
	if len(output) == 0 {
		return nil, merr.WrapErrFunctionFailedMsg("BM25 embedding failed: runner returned empty output")
	}
	tfArray, ok := output[0].(*schemapb.SparseFloatArray)
	if !ok {
		return nil, merr.WrapErrFunctionFailedMsg("functionRunner return unknown data")
	}
	return tfArray, nil
}

func setBM25Params(req *internalpb.SearchRequest, avgdl float64) error {
	serializedPlan := req.GetSerializedExprPlan()
	if serializedPlan == nil {
		return merr.WrapErrParameterInvalid("serialized search plan", "nil")
	}
	plan := planpb.PlanNode{}
	if err := proto.Unmarshal(serializedPlan, &plan); err != nil {
		return merr.WrapErrParameterInvalid("valid serialized search plan", "no unmarshalable one", err.Error())
	}
	switch plan.GetNode().(type) {
	case *planpb.PlanNode_VectorAnns:
		plan.GetVectorAnns().GetQueryInfo().Bm25Avgdl = avgdl
		serializedExprPlan, err := proto.Marshal(&plan)
		if err != nil {
			return merr.WrapErrParameterInvalid("marshalable search plan", "plan with marshal error", err.Error())
		}
		req.SerializedExprPlan = serializedExprPlan
	}
	return nil
}
