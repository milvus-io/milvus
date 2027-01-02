package ddlrequest

import (
	"context"
	"encoding/base64"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type operationKey struct{}

// Operation belongs to the synchronous handler. Only the immutable binding
// crosses the handoff to the asynchronous broadcast scheduler.
type Operation struct {
	previous          string
	CollectionID      int64
	PinID, SnapshotID int64
	Saved, Uncertain  bool
	Identity
	Mode        Mode
	Method      string
	Prepared    []byte
	Registered  bool
	Interrupted bool
}

func Attach(ctx context.Context, op *Operation) context.Context {
	return context.WithValue(ctx, operationKey{}, op)
}

func Current(ctx context.Context) *Operation {
	op, _ := ctx.Value(operationKey{}).(*Operation)
	return op
}

// Prepare captures response fields that cannot be derived from the message
// or its ACKs. The pending task persists them before its first WAL append.
func Prepare(ctx context.Context, response proto.Message) error {
	if op := Current(ctx); op != nil {
		data, err := proto.Marshal(response)
		if err != nil {
			return merr.Wrap(err, "encode DDL response")
		}
		op.Prepared = data
	}
	return nil
}

// Binding is local catalog data. The message properties on the WAL, including
// any existing collection-scoped _ik, remain unchanged.
func (op *Operation) Binding() string {
	return op.Key + ":" + op.Digest + ":" + base64.RawStdEncoding.EncodeToString(op.Prepared)
}

func ParseBinding(value string) (Identity, []byte, error) {
	key, tail, _ := strings.Cut(value, ":")
	digest, encoded, ok := strings.Cut(tail, ":")
	id := Identity{Key: key, Digest: digest}
	if !ok || !id.Valid() {
		return Identity{}, nil, merr.WrapErrServiceInternalMsg("invalid DDL broadcast identity")
	}
	data, err := base64.RawStdEncoding.DecodeString(encoded)
	if err != nil {
		return Identity{}, nil, merr.Wrap(err, "decode DDL response")
	}
	return id, data, nil
}
