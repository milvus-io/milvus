//go:build test && dynamic

package mocks

import (
	"context"

	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// These interface adapters are patched with mockey in tests of the new RPCs.
// generate-mockery-types filters their generated counterparts and EXPECT helpers
// with scripts/mockery_adapter_filter, keeping these methods authoritative.
func (*MixCoord) CreateAllSnapshots(context.Context, *datapb.CreateAllSnapshotsRequest) (*datapb.CreateAllSnapshotsResponse, error) {
	return nil, merr.Wrap(merr.ErrServiceUnimplemented, "CreateAllSnapshots is not configured by this test")
}

func (*MixCoord) GetCreateAllSnapshotsState(context.Context, *datapb.GetCreateAllSnapshotsStateRequest) (*datapb.GetCreateAllSnapshotsStateResponse, error) {
	return nil, merr.Wrap(merr.ErrServiceUnimplemented, "GetCreateAllSnapshotsState is not configured by this test")
}

func (*MockDataCoord) CreateAllSnapshots(context.Context, *datapb.CreateAllSnapshotsRequest) (*datapb.CreateAllSnapshotsResponse, error) {
	return nil, merr.Wrap(merr.ErrServiceUnimplemented, "CreateAllSnapshots is not configured by this test")
}

func (*MockDataCoord) GetCreateAllSnapshotsState(context.Context, *datapb.GetCreateAllSnapshotsStateRequest) (*datapb.GetCreateAllSnapshotsStateResponse, error) {
	return nil, merr.Wrap(merr.ErrServiceUnimplemented, "GetCreateAllSnapshotsState is not configured by this test")
}

func (*MockMixCoordClient) CreateAllSnapshots(context.Context, *datapb.CreateAllSnapshotsRequest, ...grpc.CallOption) (*datapb.CreateAllSnapshotsResponse, error) {
	return nil, merr.Wrap(merr.ErrServiceUnimplemented, "CreateAllSnapshots is not configured by this test")
}

func (*MockMixCoordClient) GetCreateAllSnapshotsState(context.Context, *datapb.GetCreateAllSnapshotsStateRequest, ...grpc.CallOption) (*datapb.GetCreateAllSnapshotsStateResponse, error) {
	return nil, merr.Wrap(merr.ErrServiceUnimplemented, "GetCreateAllSnapshotsState is not configured by this test")
}

func (*MockDataCoordClient) CreateAllSnapshots(context.Context, *datapb.CreateAllSnapshotsRequest, ...grpc.CallOption) (*datapb.CreateAllSnapshotsResponse, error) {
	return nil, merr.Wrap(merr.ErrServiceUnimplemented, "CreateAllSnapshots is not configured by this test")
}

func (*MockDataCoordClient) GetCreateAllSnapshotsState(context.Context, *datapb.GetCreateAllSnapshotsStateRequest, ...grpc.CallOption) (*datapb.GetCreateAllSnapshotsStateResponse, error) {
	return nil, merr.Wrap(merr.ErrServiceUnimplemented, "GetCreateAllSnapshotsState is not configured by this test")
}

func (*MockProxy) CreateAllSnapshots(context.Context, *milvuspb.CreateAllSnapshotsRequest) (*milvuspb.CreateAllSnapshotsResponse, error) {
	return nil, merr.Wrap(merr.ErrServiceUnimplemented, "CreateAllSnapshots is not configured by this test")
}

func (*MockProxy) GetCreateAllSnapshotsState(context.Context, *milvuspb.GetCreateAllSnapshotsStateRequest) (*milvuspb.GetCreateAllSnapshotsStateResponse, error) {
	return nil, merr.Wrap(merr.ErrServiceUnimplemented, "GetCreateAllSnapshotsState is not configured by this test")
}
