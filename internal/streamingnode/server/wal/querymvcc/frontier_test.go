package querymvcc

import (
	"strconv"
	"testing"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func TestAdvance(t *testing.T) {
	for _, tc := range []struct {
		kind       message.MessageType
		insertOnly bool
		want       Frontier
	}{
		{message.MessageTypeCreateCollection, false, Frontier{20, 20}},
		{message.MessageTypeRestoreSnapshot, false, Frontier{20, 20}},
		{message.MessageTypeInsert, false, Frontier{20, 8}},
		{message.MessageTypeCommitTxn, true, Frontier{20, 8}},
		{message.MessageTypeCommitTxn, false, Frontier{20, 20}},
		{message.MessageTypeUpdate, false, Frontier{20, 20}},
		{message.MessageTypeDelete, false, Frontier{20, 20}},
		{message.MessageTypeFlush, false, Frontier{10, 20}},
		{message.MessageTypeTimeTick, false, Frontier{10, 8}},
	} {
		msg := message.NewMutableMessageBeforeAppend(nil, map[string]string{"_vc": "v", "_t": strconv.Itoa(int(tc.kind))}).WithTimeTick(20).IntoImmutableMessage(nil)
		current := Frontier{10, 8}
		next, changed := Advance(current, msg, tc.insertOnly)
		if next != tc.want || changed != (current != tc.want) {
			t.Errorf("advance %v (insertOnly=%v) got %v, %v, want %v", tc.kind, tc.insertOnly, next, changed, tc.want)
		}
		if _, changed = Advance(next, msg, tc.insertOnly); changed {
			t.Errorf("repeated %v changed the frontier", tc.kind)
		}
	}
}
