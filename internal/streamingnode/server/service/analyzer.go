package service

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/util/analyzer"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type analyzerProvider interface {
	RunAnalyzer(context.Context, *streamingpb.StreamingNodeRunAnalyzerRequest) (*streamingpb.StreamingNodeRunAnalyzerResponse, error)
}

func (hs *handlerServiceImpl) RunAnalyzer(ctx context.Context, req *streamingpb.StreamingNodeRunAnalyzerRequest) (*streamingpb.StreamingNodeRunAnalyzerResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch source := req.GetSource().(type) {
	case *streamingpb.StreamingNodeRunAnalyzerRequest_InlineAnalyzer:
		return analyzer.RunOperation(ctx, req, func(use func(analyzer.BatchRun, []string) error) error {
			params, err := typeutil.ExpandBuiltinAnalyzer(source.InlineAnalyzer.GetAnalyzerParams(), false)
			if err != nil {
				return err
			}
			resources, err := fileresource.Acquire(ctx, nil, params)
			if err != nil {
				return err
			}
			defer resources.Close()
			extra, err := analyzer.WithFileAccessCheck(resources.ExtraInfo())
			if err != nil {
				return err
			}
			tokenizer, err := analyzer.NewAnalyzer(params, extra)
			if err != nil {
				return err
			}
			defer tokenizer.Destroy()
			return use(func(texts [][]byte, withDetail, withHash bool, _ []string) ([]*milvuspb.AnalyzerResult, error) {
				return analyzer.RunWithAnalyzer(ctx, tokenizer, texts, withDetail, withHash)
			}, nil)
		}), nil
	case *streamingpb.StreamingNodeRunAnalyzerRequest_FieldAnalyzer:
		field := source.FieldAnalyzer
		if field.GetCollectionId() == 0 || field.GetVchannel() == "" || field.GetPchannel() == nil || field.GetPchannel().GetName() != funcutil.ToPhysicalChannel(field.GetVchannel()) {
			return nil, status.NewInvalidArgument("field analyzer requires collection, vchannel and matching pchannel")
		}
		raw, err := hs.walManager.GetAvailableWAL(types.NewPChannelInfoFromProto(field.GetPchannel()))
		if err != nil {
			return nil, err
		}
		provider, ok := wal.Unwrap(raw).(analyzerProvider)
		if !ok {
			return nil, status.NewUnrecoverableError("WAL does not support analyzer execution")
		}
		return provider.RunAnalyzer(ctx, req)
	default:
		return nil, status.NewInvalidArgument("analyzer source is required")
	}
}

// ValidateAnalyzer pins bindings for the batch and returns the IDs used by native construction.
// No collection, WAL ownership, QueryView or loaded segments are required.
func (hs *handlerServiceImpl) ValidateAnalyzer(ctx context.Context, req *streamingpb.StreamingNodeValidateAnalyzerRequest) (*streamingpb.StreamingNodeValidateAnalyzerResponse, error) {
	ids, err := validateAnalyzers(ctx, req)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return &streamingpb.StreamingNodeValidateAnalyzerResponse{Status: merr.Status(err), ResourceIds: ids}, nil
}

func validateAnalyzers(ctx context.Context, req *streamingpb.StreamingNodeValidateAnalyzerRequest) ([]int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	params := make([]string, 0, len(req.GetAnalyzerInfos()))
	for _, info := range req.GetAnalyzerInfos() {
		if !info.GetPreviouslyAdmitted() {
			params = append(params, info.GetParams())
		}
	}
	var fresh, stored *fileresource.Resources
	var err error
	if len(params) > 0 {
		fresh, err = fileresource.Acquire(ctx, nil, params...)
		if err != nil {
			return nil, err
		}
		defer fresh.Close()
	}
	if len(params) < len(req.GetAnalyzerInfos()) {
		stored, err = fileresource.AcquireAdmitted(ctx, req.GetAdmittedResources())
		if err != nil {
			return nil, err
		}
		defer stored.Close()
	}
	resourceIDs := typeutil.NewSet[int64]()
	for _, info := range req.GetAnalyzerInfos() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if info.GetParams() != "" {
			var params map[string]json.RawMessage
			if err := json.Unmarshal([]byte(info.GetParams()), &params); err != nil || params == nil {
				return nil, merr.WrapErrParameterInvalidMsg("analyzer parameters must be a JSON object for field: %s, name: %s", info.GetField(), info.GetName())
			}
		}
		resources := fresh
		if info.GetPreviouslyAdmitted() {
			resources = stored
		}
		ids, err := resources.ValidateAnalyzer(info.GetParams())
		if err != nil {
			return nil, merr.Wrapf(err, "validate analyzer failed for field: %s, name: %s", info.GetField(), info.GetName())
		}
		resourceIDs.Insert(ids...)
	}
	return resourceIDs.Collect(), nil
}
