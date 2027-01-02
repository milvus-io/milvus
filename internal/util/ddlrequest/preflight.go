package ddlrequest

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/requestutil"
)

// These requests share the identity and admission lock of the write, but
// never enter its handler. Only final, status-only results can be queried.
type Mode string

const (
	LookupOnly      Mode = "lookup"
	RecordNoop      Mode = "noop"
	preflightResult      = "milvus.ddl-preflight"
)

func (mode Mode) Allowed(method string) bool {
	switch mode {
	case LookupOnly:
		return methods[method].lookup
	case RecordNoop:
		return methods[method].recordNoop
	}
	return false
}

func RequestMode(ctx context.Context) Mode {
	r, _ := ctx.Value(rootKey{}).(root)
	return r.mode
}

func LookupMiss() *commonpb.Status {
	st := merr.Success()
	st.ExtraInfo = map[string]string{preflightResult: "miss"}
	return st
}

// Confirm only after the receipt is durable. A plain success from a peer
// that did not handle the preflight is not proof of either outcome.
func (mode Mode) Confirm(st *commonpb.Status) {
	if st.ExtraInfo == nil {
		st.ExtraInfo = make(map[string]string)
	}
	if st.ExtraInfo[preflightResult] != "miss" {
		st.ExtraInfo[preflightResult] = string(mode)
	}
}

func (mode Mode) CheckReply(reply any) error {
	st, ok := requestutil.GetStatusFromResponse(reply)
	if !ok {
		return merr.WrapErrDataIntegrityMsg("missing DDL preflight status")
	}
	value := st.GetExtraInfo()[preflightResult]
	if !merr.Ok(st) || (mode == LookupOnly && value == "miss") {
		return nil
	}
	if value != string(mode) {
		return merr.WrapErrDataIntegrityMsg("unconfirmed DDL preflight result")
	}
	delete(st.ExtraInfo, preflightResult)
	return nil
}

// Lookup runs after authorization, before validation against mutable state.
// Only the explicit miss allows validation and a possible new write.
func Lookup(ctx context.Context, call func(context.Context) (*commonpb.Status, error)) *commonpb.Status {
	r, _ := ctx.Value(rootKey{}).(root)
	if r.digest == "" {
		return nil
	}
	r.mode = LookupOnly
	st, err := call(context.WithValue(ctx, rootKey{}, r))
	if err != nil {
		return merr.Status(err)
	}
	if st == nil {
		return merr.Status(merr.WrapErrServiceInternalMsg("missing DDL lookup status"))
	}
	if merr.Ok(st) && st.GetExtraInfo()[preflightResult] == "miss" {
		return nil
	}
	return st
}

func DropIndexNoop(ctx context.Context) (context.Context, bool) {
	r, _ := ctx.Value(rootKey{}).(root)
	if r.digest == "" {
		return ctx, false
	}
	r.mode = RecordNoop
	return context.WithValue(ctx, rootKey{}, r), true
}
