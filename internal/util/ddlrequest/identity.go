package ddlrequest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/interceptor"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/requestutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Keep the first attempt and every transport retry inside the minimum
// retention period, including some margin for clock skew between coordinators.
const (
	// CapabilityLabel is advertised by MixCoord in the existing session.
	CapabilityLabel     = "milvus.ddl-replay-v1"
	CreatedCollectionID = "milvus.created-collection-id"
	Window              = 5 * time.Minute
	clockSkew           = time.Minute
	// A caller can resubmit its own key just before Window expires. Leave
	// time for all transport retries of that last accepted submission.
	Retention       = 2*Window + clockSkew
	header          = "milvus-internal-ddl-v1"
	transportHeader = header + "-transport-only"
)

type rootKey struct{}

type root struct {
	key, digest, step string
	attempts          *typeutil.ConcurrentMap[string, firstAttempt]
	created           *atomic.Int64
	mode              Mode
	generated         bool
	err               error
}

// Pin the transport budget and capability per logical RPC. A later step
// (another index, collection or method) can start on a different leader.
type firstAttempt struct {
	issued int64
	replay bool
}

// Length delimit inputs, including names and caller keys that contain separators.
func hash(parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		h.Write([]byte(strconv.Itoa(len(part)) + ":"))
		h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Scope a key to the database used by the handler. A connection default
// cannot change an explicit target or a cluster-wide operation.
func requestDatabase(ctx context.Context, name string, req any) string {
	switch name {
	case "CreateRole", "AlterRole", "DropRole", "FlushAll":
		// REST role requests and gRPC FlushAll expose DbName, but their
		// handlers operate on the whole cluster.
		return util.DefaultDBName
	}
	if grant, ok := req.(*milvuspb.OperatePrivilegeRequest); ok {
		req = grant.GetEntity()
	}
	if v, ok := req.(requestutil.DBNameGetter); ok {
		if db := v.GetDbName(); db != "" {
			return db
		}
		if values := metadata.ValueFromIncomingContext(ctx, util.HeaderDBName); len(values) > 0 && values[0] != "" {
			return values[0]
		}
	}
	return util.DefaultDBName
}

// Ingress runs after authentication, before Proxy fills Base, hashes passwords,
// resolves names, or assigns IDs. Caller keys survive a new user request.
// Generated keys live only on this request's context.
func Ingress(ctx context.Context, method string, req any) context.Context {
	name := shortName(method)
	if !entryPoints[name] {
		return ctx
	}
	r := root{attempts: typeutil.NewConcurrentMap[string, firstAttempt]()}
	if name == "CreateCollection" {
		r.created = new(atomic.Int64)
	}
	if key := interceptor.IdempotencyKeyFromContext(ctx); key != "" {
		user, _ := contextutil.GetCurUserFromContext(ctx)
		if name == "Import" || name == "ImportV2" {
			// The existing Import contract follows a collection across
			// renames. Bind to its resolved ID below on both REST and gRPC.
			r.key = hash("user", user, "Import", key)
			return context.WithValue(ctx, rootKey{}, r)
		}
		r.key = hash("user", user, requestDatabase(ctx, name, req), method, key)
		var data []byte
		if msg, ok := req.(proto.Message); ok {
			copy := proto.Clone(msg)
			reflection := copy.ProtoReflect()
			if fd := reflection.Descriptor().Fields().ByName("base"); fd != nil {
				reflection.Clear(fd)
			}
			data, r.err = proto.MarshalOptions{Deterministic: true}.Marshal(copy)
		} else {
			data, r.err = json.Marshal(req)
		}
		r.digest = hash(r.key, string(data))
	} else {
		r.key = hash("internal", uuid.NewString())
		r.generated = true
	}
	return context.WithValue(ctx, rootKey{}, r)
}

func ProxyInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	return handler(Ingress(ctx, info.FullMethod, req), req)
}

// BindCreatedCollection consumes the internal result before returning it to
// the caller. REST may schedule more tasks, including previously unissued
// steps, after replaying this create.
func BindCreatedCollection(ctx context.Context, st *commonpb.Status) error {
	if st == nil {
		return merr.WrapErrDataIntegrityMsg("missing create collection status")
	}
	value := st.GetExtraInfo()[CreatedCollectionID]
	delete(st.ExtraInfo, CreatedCollectionID)
	r, _ := ctx.Value(rootKey{}).(root)
	if r.created == nil {
		return nil
	}
	first, _ := r.attempts.Get(rootcoordpb.RootCoord_CreateCollection_FullMethodName + r.step)
	if value == "" && !first.replay {
		return nil
	}
	id, err := strconv.ParseInt(value, 10, 64)
	if err != nil || id <= 0 {
		return merr.WrapErrDataIntegrityMsg("missing original collection ID")
	}
	r.created.Store(id)
	return nil
}

func CheckCreatedCollection(ctx context.Context, actual int64) error {
	r, _ := ctx.Value(rootKey{}).(root)
	if r.created != nil {
		if id := r.created.Load(); id != 0 && id != actual {
			return Conflict()
		}
	}
	return nil
}

// WithStep distinguishes multiple invocations of the same RPC in one request.
// A transport retry always sees the same step.
func WithStep(ctx context.Context, name string) context.Context {
	r, ok := ctx.Value(rootKey{}).(root)
	if !ok {
		return ctx
	}
	r.step = hash(r.step, name)
	return context.WithValue(ctx, rootKey{}, r)
}

// WithFlushTargets binds the ordered name-to-ID mapping before the first
// write. If two aliases used to refer to the same collection, a retry must
// not introduce a new step just because one alias was reassigned.
func WithFlushTargets(ctx context.Context, ids []int64) context.Context {
	r, ok := ctx.Value(rootKey{}).(root)
	if !ok || r.digest == "" || len(ids) < 2 {
		return ctx
	}
	var targets []byte
	for _, id := range ids {
		targets = strconv.AppendInt(append(targets, ':'), id, 10)
	}
	r.digest = hash(r.digest, string(targets))
	return context.WithValue(ctx, rootKey{}, r)
}

func target(req any) string {
	var id int64
	switch v := req.(type) {
	case *milvuspb.OperatePrivilegeRequest:
		// Proxy resolves collection aliases after ingress. Related grants
		// must never follow a reassigned alias after the primary grant.
		return hash(v.GetEntity().GetDbName(), v.GetEntity().GetObjectName())
	case interface{ GetCollectionID() int64 }:
		id = v.GetCollectionID()
	case interface{ GetCollectionId() int64 }:
		id = v.GetCollectionId()
	case interface{ GetSourceCollectionId() int64 }:
		id = v.GetSourceCollectionId()
	default:
		return ""
	}
	target := strconv.AppendInt(nil, id, 10)
	if f, ok := req.(interface{ GetFieldID() int64 }); ok {
		// A dropped field may be recreated under the same name.
		target = strconv.AppendInt(append(target, ':'), f.GetFieldID(), 10)
	}
	if p, ok := req.(interface{ GetPartitionIDs() []int64 }); ok {
		partitions := slices.Clone(p.GetPartitionIDs())
		slices.Sort(partitions)
		for _, partition := range partitions {
			target = strconv.AppendInt(append(target, ':'), partition, 10)
		}
	}
	return string(target)
}

// Discard the current collection name, schema and channel layout. They are
// supplied by Proxy and can change after the original job was submitted.
func importIdentity(r root, req *internalpb.ImportRequestInternal) (Identity, error) {
	scope := hash(r.key, datapb.DataCoord_ImportV2_FullMethodName, r.step, strconv.FormatInt(req.GetCollectionID(), 10))
	input := &internalpb.ImportRequestInternal{
		PartitionIDs: slices.Clone(req.GetPartitionIDs()),
		Files:        req.GetFiles(),
		Options:      slices.Clone(req.GetOptions()),
	}
	slices.Sort(input.PartitionIDs)
	// REST constructs this list from a map. Preserve order among duplicate keys.
	slices.SortStableFunc(input.Options, func(a, b *commonpb.KeyValuePair) int { return strings.Compare(a.GetKey(), b.GetKey()) })
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(input)
	if err != nil {
		return Identity{}, merr.Wrap(err, "fingerprint Import")
	}
	return Identity{Key: scope, Digest: hash(scope, string(data))}, nil
}

// Outgoing binds the RPC to the capability of the actual connection used
// by this attempt. A legacy peer neither writes nor reads DDL bindings. An
// ambiguous write must never be retried across that boundary in either direction.
func Outgoing(ctx context.Context, method string, req any, supportsReplay bool) (context.Context, error) {
	r, ok := ctx.Value(rootKey{}).(root)
	if !ok || !IsWrite(method) {
		return ctx, nil
	}
	if r.err != nil {
		return nil, merr.Wrap(r.err, "fingerprint DDL request")
	}
	// A legacy lookup is answered locally. It cannot consume the first
	// attempt budget or bind a future write to a peer it never contacted.
	// Keep the fence if an earlier attempt actually used a replay peer.
	if r.mode == LookupOnly && !supportsReplay {
		if _, attempted := r.attempts.Get(method + r.step); !attempted {
			return ctx, nil
		}
	}
	first, _ := r.attempts.GetOrInsert(method+r.step, firstAttempt{issued: time.Now().UnixMilli(), replay: supportsReplay})
	if time.Since(time.UnixMilli(first.issued)) >= Window {
		return nil, Expired()
	}
	if first.replay != supportsReplay {
		return nil, merr.WrapErrServiceInternalMsg("MixCoord DDL replay capability changed, check the original operation before retrying")
	}
	if !supportsReplay {
		return ctx, nil
	}

	id := Identity{Key: hash(r.key, method, r.step), Digest: hash(r.digest, method, target(req))}
	if input, ok := req.(*internalpb.ImportRequestInternal); ok && method == datapb.DataCoord_ImportV2_FullMethodName {
		var err error
		id, err = importIdentity(r, input)
		if err != nil {
			return nil, err
		}
	}
	value := strings.Join([]string{id.Key, id.Digest, strconv.FormatInt(first.issued, 10)}, ":")
	if r.mode != "" {
		value += ":" + string(r.mode)
	}
	if r.generated {
		ctx = metadata.AppendToOutgoingContext(ctx, transportHeader, id.Key)
	}
	return metadata.AppendToOutgoingContext(ctx, header, value), nil
}

// Identity stores only opaque hashes. The timestamp belongs to the current
// transport retry budget, never to the parameter comparison.
type Identity struct {
	Key    string
	Digest string
}

func (i Identity) Valid() bool {
	for _, s := range []string{i.Key, i.Digest} {
		if len(s) != 2*sha256.Size {
			return false
		}
		if _, err := hex.DecodeString(s); err != nil {
			return false
		}
	}
	return true
}

func Conflict() error {
	return merr.WrapErrParameterInvalidMsg("idempotency key already used for a different DDL request")
}

func Expired() error {
	return merr.WrapErrServiceInternalMsg("DDL retry window expired, check the original operation before retrying")
}

func Incoming(ctx context.Context) (Identity, Mode, error) {
	values := metadata.ValueFromIncomingContext(ctx, header)
	if len(values) == 0 {
		return Identity{}, "", nil
	}
	parts := strings.Split(values[0], ":")
	var mode Mode
	if len(parts) == 4 && parts[3] != "" {
		mode = Mode(parts[3])
		parts = parts[:3]
	}
	if len(values) != 1 || len(parts) != 3 {
		return Identity{}, "", merr.WrapErrServiceInternalMsg("malformed DDL identity")
	}
	id := Identity{Key: parts[0], Digest: parts[1]}
	issued, err := strconv.ParseInt(parts[2], 10, 64)
	if !id.Valid() || err != nil {
		return Identity{}, "", merr.WrapErrServiceInternalMsg("invalid DDL identity")
	}
	if age := time.Since(time.UnixMilli(issued)); age >= Window || age < -clockSkew {
		return Identity{}, "", Expired()
	}
	return id, mode, nil
}
