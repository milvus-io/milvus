package common

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
)

func TestGetMsgTypeFromRaw(t *testing.T) {
	t.Run("Test with properties", func(t *testing.T) {
		properties := map[string]string{
			MsgTypeKey: "Insert",
		}
		msgType, err := GetMsgTypeFromRaw(nil, properties)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.MsgType_Insert, msgType)
	})

	t.Run("Test with payload", func(t *testing.T) {
		header := &commonpb.MsgHeader{
			Base: &commonpb.MsgBase{
				MsgType: commonpb.MsgType_Insert,
			},
		}
		payload, err := proto.Marshal(header)
		assert.NoError(t, err)

		msgType, err := GetMsgTypeFromRaw(payload, nil)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.MsgType_Insert, msgType)
	})

	t.Run("Test with empty payload and properties", func(t *testing.T) {
		msgType, err := GetMsgTypeFromRaw(nil, nil)
		assert.Error(t, err)
		assert.Equal(t, commonpb.MsgType_Undefined, msgType)
	})
}
