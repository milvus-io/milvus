package streaming

import (
	"context"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/internal/distributed/streaming/internal/consumer"
	"github.com/milvus-io/milvus/internal/distributed/streaming/internal/producer"
	resumablereplicas "github.com/milvus-io/milvus/internal/distributed/streaming/internal/replicadiscovery"
	"github.com/milvus-io/milvus/internal/streamingcoord/client"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var ErrWALAccesserClosed = status.NewOnShutdownError("wal accesser closed")

// newWALAccesser creates a new wal accesser.
func newWALAccesser(c *clientv3.Client) *walAccesserImpl {
	// Create a new streaming coord client.
	streamingCoordClient := client.NewClient(c)
	// Create a new streamingnode handler client.
	handlerClient := handler.NewHandlerClient(streamingCoordClient.Assignment())
	ctx, cancel := context.WithCancel(context.Background())
	w := &walAccesserImpl{
		ctx:                  ctx,
		cancel:               cancel,
		lifetime:             typeutil.NewLifetime(),
		clusterID:            paramtable.Get().CommonCfg.ClusterPrefix.GetValue(),
		streamingCoordClient: streamingCoordClient,
		handlerClient:        handlerClient,
		schemaClient:         newSchemaClient(handlerClient, paramtable.Get().StreamingCfg.SchemaCacheTTL.GetAsDuration(time.Second)),
		replicaClient:        resumablereplicas.NewResumingClient(handlerClient.AcquireReplicaWatchStream),
		producerMutex:        sync.Mutex{},
		producers:            make(map[string]*producer.ResumableProducer),

		// TODO: optimize the pool size, use the streaming api but not goroutines.
		appendExecutionPool:   conc.NewPool[struct{}](0),
		dispatchExecutionPool: conc.NewPool[struct{}](0),
	}
	w.SetLogger(mlog.With(mlog.FieldComponent("wal-accesser")))
	return w
}

// walAccesserImpl is the implementation of WALAccesser.
type walAccesserImpl struct {
	mlog.Binder
	ctx       context.Context
	cancel    context.CancelFunc
	lifetime  *typeutil.Lifetime
	clusterID string

	// All services
	streamingCoordClient client.Client
	handlerClient        handler.HandlerClient
	schemaClient         *schemaClient
	replicaClient        *resumablereplicas.Client

	producerMutex         sync.Mutex
	producers             map[string]*producer.ResumableProducer
	appendExecutionPool   *conc.Pool[struct{}]
	dispatchExecutionPool *conc.Pool[struct{}]
}

func (w *walAccesserImpl) Replicate() ReplicateService {
	return replicateService{
		walAccesserImpl:  w,
		skipMessageTypes: buildSkipMessageTypes(paramtable.Get().StreamingCfg.ReplicationSkipMessageTypes.GetAsStrings()),
	}
}

func (w *walAccesserImpl) Balancer() Balancer {
	return balancerImpl{w}
}

func (w *walAccesserImpl) Local() Local {
	return localServiceImpl{w}
}

// ControlChannel returns the control channel name of the wal.
func (w *walAccesserImpl) ControlChannel() string {
	name, err := w.getControlChannel(context.Background())
	if err != nil {
		panic(err)
	}
	return name
}

// RawAppend writes a record to the log.
func (w *walAccesserImpl) RawAppend(ctx context.Context, msg message.MutableMessage, opts ...AppendOption) (*types.AppendResult, error) {
	assertValidMessage(msg)

	resp := w.AppendMessagesWithOptions(ctx, []message.MutableMessage{msg}, opts...)
	return resp.Responses[0].AppendResult, resp.Responses[0].Error
}

// Read returns a scanner for reading records from the wal.
func (w *walAccesserImpl) Read(ctx context.Context, opts ReadOption) Scanner {
	if _, latest := opts.DeliverPolicy.GetPolicy().(*streamingpb.DeliverPolicy_Latest); latest {
		return newErrScanner(status.NewInvalidArgument("latest delivery policy is deprecated; use All, StartFrom or StartAfter"))
	}
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return newErrScanner(ErrWALAccesserClosed)
	}
	defer w.lifetime.Done()

	if opts.VChannel == "" && opts.PChannel == "" {
		panic("pchannel is required if vchannel is not set")
	}

	if opts.VChannel != "" {
		pchannel := funcutil.ToPhysicalChannel(opts.VChannel)
		if opts.PChannel != "" && opts.PChannel != pchannel {
			panic("pchannel is not match with vchannel")
		}
		opts.PChannel = pchannel
	}
	// TODO: optimize the consumer into pchannel level.
	rc := consumer.NewResumableConsumer(w.handlerClient.CreateConsumer, &consumer.ConsumerOptions{
		PChannel:               opts.PChannel,
		VChannel:               opts.VChannel,
		DeliverPolicy:          opts.DeliverPolicy,
		DeliverFilters:         opts.DeliverFilters,
		MessageHandler:         opts.MessageHandler,
		IgnorePauseConsumption: opts.IgnorePauseConsumption,
	})
	return rc
}

// ResolvePChannelInfo returns the current pchannel assignment for the vchannel.
func (w *walAccesserImpl) ResolvePChannelInfo(ctx context.Context, vchannel string) (types.PChannelInfo, error) {
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return types.PChannelInfo{}, ErrWALAccesserClosed
	}
	defer w.lifetime.Done()

	pchannel := funcutil.ToPhysicalChannel(vchannel)
	assignments, err := w.streamingCoordClient.Assignment().GetLatestAssignments(ctx)
	if err != nil {
		return types.PChannelInfo{}, err
	}
	if info, ok := lookupPChannel(assignments, pchannel); ok {
		return info, nil
	}
	return types.PChannelInfo{}, status.NewChannelNotExist(pchannel)
}

func lookupPChannel(assignments *types.VersionedStreamingNodeAssignments, pchannel string) (types.PChannelInfo, bool) {
	for _, assignment := range assignments.Assignments {
		if info, ok := assignment.Channels[pchannel]; ok {
			return info, true
		}
	}
	return types.PChannelInfo{}, false
}

var errWritersReady = errors.New("all requested pchannel writers are ready")

func (w *walAccesserImpl) WaitForPChannelInfo(ctx context.Context, pchannels []string, suspend AssignmentWait) (map[string]types.PChannelInfo, error) {
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, ErrWALAccesserClosed
	}
	defer w.lifetime.Done()

	// Close waits for our lifetime before closing the assignment client.
	ctx, cancel := contextutil.MergeContext(ctx, w.ctx)
	defer cancel()

	service := w.streamingCoordClient.Assignment()
	infos := make(map[string]types.PChannelInfo, len(pchannels))
	collect := func(snapshot *types.VersionedStreamingNodeAssignments) bool {
		// A writer seen before a handoff may itself have moved while we
		// waited for another channel. Rebuild the whole set on each update.
		for _, name := range pchannels {
			info, ok := lookupPChannel(snapshot, name)
			if !ok {
				return false
			}
			infos[name] = info
		}
		return true
	}
	wait := func(ctx context.Context) error {
		// Discovery checks the latest snapshot under the watcher lock before
		// waiting. Return from the callback before trying to reacquire a slot.
		err := service.AssignmentDiscover(ctx, func(snapshot *types.VersionedStreamingNodeAssignments) error {
			if collect(snapshot) {
				return errWritersReady
			}
			return nil
		})
		if errors.Is(err, errWritersReady) {
			return nil
		}
		if err == nil {
			return status.NewOnShutdownError("assignment discovery stopped before writers were ready")
		}
		return err
	}
	for {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		current, err := service.TryGetLatestAssignments()
		if err != nil {
			return nil, err
		}
		if current != nil && collect(current) {
			if err := context.Cause(ctx); err != nil {
				return nil, err
			}
			return infos, nil
		}
		if suspend == nil {
			if err := wait(ctx); err != nil {
				return nil, err
			}
		} else if err := suspend(ctx, wait); err != nil {
			return nil, err
		}
		// A writer can move again while the caller reacquires its slot.
		// Recheck the whole batch within the original deadline.
	}
}

// Broadcast returns a broadcast for broadcasting records to the wal.
func (w *walAccesserImpl) Broadcast() Broadcast {
	return broadcast{w}
}

// Close closes all the wal accesser.
func (w *walAccesserImpl) Close() {
	if w.cancel != nil {
		w.cancel()
	}
	if w.schemaClient != nil {
		w.schemaClient.close()
	}
	w.lifetime.SetState(typeutil.LifetimeStateStopped)
	if w.replicaClient != nil {
		w.replicaClient.Close()
	}
	w.lifetime.Wait()

	w.producerMutex.Lock()
	for _, p := range w.producers {
		p.Close()
	}
	w.producerMutex.Unlock()

	if w.handlerClient != nil {
		w.handlerClient.Close()
	}
	w.streamingCoordClient.Close()
	if w.appendExecutionPool != nil {
		w.appendExecutionPool.Release()
	}
	if w.dispatchExecutionPool != nil {
		w.dispatchExecutionPool.Release()
	}
}

// newErrScanner creates a scanner that returns an error.
func newErrScanner(err error) Scanner {
	ch := make(chan struct{})
	close(ch)
	return errScanner{
		closedCh: ch,
		err:      err,
	}
}

type errScanner struct {
	closedCh chan struct{}
	err      error
}

func (s errScanner) Done() <-chan struct{} {
	return s.closedCh
}

func (s errScanner) Error() error {
	return s.err
}

func (s errScanner) Close() {
}

func (w *walAccesserImpl) AnalyzerClient() AnalyzerClient {
	return w.handlerClient
}

func (w *walAccesserImpl) SchemaClient() SchemaClient {
	return w.schemaClient
}
