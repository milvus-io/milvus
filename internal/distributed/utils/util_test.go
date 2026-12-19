package utils

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestGracefulStopGrpcServer(t *testing.T) {
	paramtable.Init()

	// expected close by gracefulStop
	s1 := grpc.NewServer()
	GracefulStopGRPCServer(s1)

	// expected not panic
	GracefulStopGRPCServer(nil)
}

func TestEnableInternalTLSPanicsOnUnknownServerMode(t *testing.T) {
	// Arrange
	givenInternalTLSServerMode(t, "unknown")

	// Act & Assert
	assert.Panics(t, func() { EnableInternalTLS("QueryNode") })
}

func givenInternalTLSServerMode(t *testing.T, serverMode string) {
	paramtable.Init()
	serverModeKey := paramtable.Get().InternalTLSCfg.InternalTLSServerMode.Key
	paramtable.Get().Save(serverModeKey, serverMode)
	t.Cleanup(func() { paramtable.Get().Reset(serverModeKey) })
}
