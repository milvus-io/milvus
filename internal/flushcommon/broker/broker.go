package broker

import (
	"context"

	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// Broker is the interface for datanode to interact with other components.
//
//go:generate mockery --name=Broker --structname=MockBroker --output=./  --filename=mock_broker.go --with-expecter --inpackage
type Broker interface {
	DataCoord
}

type coordBroker struct {
	*dataCoordBroker
}

func NewCoordBroker(mixc types.MixCoordClient, serverID int64) Broker {
	return &coordBroker{
		dataCoordBroker: &dataCoordBroker{
			client:   mixc,
			serverID: serverID,
		},
	}
}

// DataCoord is the interface wraps `DataCoord` grpc call
type DataCoord interface {
	SaveBinlogPaths(ctx context.Context, req *datapb.SaveBinlogPathsRequest) error
	DropVirtualChannel(ctx context.Context, req *datapb.DropVirtualChannelRequest) (*datapb.DropVirtualChannelResponse, error)
}
