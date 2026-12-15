package adaptor

import (
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
)

var UnmashalerDispatcher = (&msgstream.ProtoUDFactory{}).NewUnmarshalDispatcher()
