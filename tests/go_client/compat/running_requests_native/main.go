package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	mc "github.com/milvus-io/milvus/client/v3/milvusclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"os"
	"strings"
	"time"
)

func (w *Worker) run(c Command) M {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	switch c.Op {
	case "connect":
		w.counts[c.Client] = map[string]int{}
		interceptor := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			w.mu.Lock()
			w.counts[c.Client][method[strings.LastIndex(method, "/")+1:]]++
			w.mu.Unlock()
			return invoker(ctx, method, req, reply, cc, opts...)
		}
		x, e := mc.New(ctx, &mc.ClientConfig{Address: c.URI, APIKey: c.Token, DBName: c.DB, DialOptions: []grpc.DialOption{grpc.WithUnaryInterceptor(interceptor)}})
		if e != nil {
			return failure(e)
		}
		w.clients[c.Client] = x
	case "list":
		// The Go option accepts a nanosecond duration; reject an unrepresentable
		// worker input before multiplying, so no wrapped threshold reaches Milvus.
		const maxDurationMS = int64(1<<63-1) / int64(time.Millisecond)
		if c.MinMS < -maxDurationMS || c.MinMS > maxDurationMS {
			return failure(fmt.Errorf("minElapsedMs %d cannot be represented as a Go duration", c.MinMS))
		}
		if c.RequestID != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "client-request-id", c.RequestID)
		}
		r, e := w.clients[c.Client].ListRunningRequests(ctx, mc.NewListRunningRequestsOption().WithDBName(c.DB).WithCollectionName(c.Collection).WithUser(c.User).WithMinElapsed(time.Duration(c.MinMS)*time.Millisecond))
		if e != nil {
			return failure(e)
		}
		return M{"ok": true, "requests": rows(r.Requests), "nodes": nodes(r.NodeResults)}
	case "cancel":
		r, e := w.clients[c.Client].CancelRequests(ctx, mc.NewCancelRequestsOption(c.IDs...).WithUser(c.User).WithReason(c.Reason))
		if e != nil {
			return failure(e)
		}
		return M{"ok": true, "canceled": rows(r.Canceled), "not_found": r.NotFound, "undetermined": r.Undetermined, "nodes": nodes(r.NodeResults)}
	case "iterator-open":
		openContext, finish := context.WithTimeout(context.Background(), 120*time.Second)
		defer finish()
		if err := w.openIterator(openContext, c); err != nil {
			return failure(err)
		}
	case "iterator-next":
		it, ok := w.iterators[c.RequestID]
		if !ok {
			return failure(fmt.Errorf("unknown iterator %q", c.RequestID))
		}
		ch := make(chan M, 1)
		w.jobs[c.Call] = ch
		go func() { ch <- iteratorNext(it, c.Kind) }()
	case "iterator-close":
		delete(w.iterators, c.RequestID)
	case "start":
		ch := make(chan M, 1)
		w.jobs[c.Call] = ch
		go func() { ch <- w.query(c) }()
	case "await":
		return <-w.jobs[c.Call]
	case "poll":
		select {
		case r := <-w.jobs[c.Call]:
			w.jobs[c.Call] <- r
			return M{"ok": true, "done": true, "result": r}
		default:
			return M{"ok": true, "done": false}
		}
	case "counts":
		w.mu.Lock()
		defer w.mu.Unlock()
		out := map[string]int{}
		for k, v := range w.counts[c.Client] {
			out[k] = v
		}
		return M{"ok": true, "counts": out}
	default:
		return failure(fmt.Errorf("unknown operation %q", c.Op))
	}
	return M{"ok": true}
}
func main() {
	w := Worker{iterators: map[string]batchIterator{}, clients: map[string]*mc.Client{}, jobs: map[string]chan M{}, counts: map[string]map[string]int{}}
	defer func() {
		for _, c := range w.clients {
			c.Close(context.Background())
		}
	}()
	s := bufio.NewScanner(os.Stdin)
	s.Buffer(make([]byte, 4096), 1024*1024)
	enc := json.NewEncoder(os.Stdout)
	for s.Scan() {
		var c Command
		if e := json.Unmarshal(s.Bytes(), &c); e != nil {
			enc.Encode(failure(e))
			continue
		}
		enc.Encode(w.run(c))
	}
}
