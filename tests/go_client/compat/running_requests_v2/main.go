// The isolated v2 module exercises the legacy wire client without replacing the v3 test SDK.
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/client/v2/entity"
	client "github.com/milvus-io/milvus/client/v2/milvusclient"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
)

type config struct {
	URI, Token, Collection, Kind, Vectors, Expr string
	Limit                                       int
}

type wireCounter struct {
	kind  string
	calls atomic.Int32
}

type rpcMethodKey struct{}

func (w *wireCounter) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	return context.WithValue(ctx, rpcMethodKey{}, strings.HasSuffix(info.FullMethodName, "/"+w.kind))
}

func (w *wireCounter) HandleRPC(ctx context.Context, event stats.RPCStats) {
	matches, _ := ctx.Value(rpcMethodKey{}).(bool)
	if _, sent := event.(*stats.OutHeader); matches && sent {
		w.calls.Add(1)
	}
}

func (w *wireCounter) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (w *wireCounter) HandleConn(context.Context, stats.ConnStats)                       {}

func sdkVersion() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, module := range info.Deps {
			if module.Path == "github.com/milvus-io/milvus/client/v2" && module.Replace == nil {
				return strings.TrimPrefix(module.Version, "v")
			}
		}
	}
	return "unknown"
}

func main() {
	var cfg config
	if err := json.NewDecoder(os.Stdin).Decode(&cfg); err != nil {
		fmt.Fprintln(os.Stderr, "Invalid compatibility worker input")
		os.Exit(1)
	}
	result := map[string]any{"version": sdkVersion()}
	counter := &wireCounter{kind: cfg.Kind}
	if err := execute(cfg, counter, result); err != nil {
		result["code"] = merr.Code(err)
		result["message"] = err.Error()
	}
	result["rpc_count"] = counter.calls.Load()
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		fmt.Fprintln(os.Stderr, "Failed to encode compatibility result")
		os.Exit(1)
	}
}

func execute(cfg config, counter *wireCounter, result map[string]any) error {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	mc, err := client.New(ctx, &client.ClientConfig{
		Address: cfg.URI, APIKey: cfg.Token, DialOptions: []grpc.DialOption{grpc.WithStatsHandler(counter)},
	})
	if err != nil {
		return err
	}
	defer mc.Close(context.Background())
	_, result["native_list"] = reflect.TypeOf(mc).MethodByName("ListRunningRequests")
	_, result["native_cancel"] = reflect.TypeOf(mc).MethodByName("CancelRequests")

	if cfg.Kind == "Query" {
		response, err := mc.Query(ctx, client.NewQueryOption(cfg.Collection).
			WithFilter(cfg.Expr).WithOutputFields("id", "vector").WithLimit(cfg.Limit))
		if err != nil {
			return err
		}
		rows := make([]map[string]any, 0, min(response.ResultCount, 10))
		for i := 0; i < min(response.ResultCount, 10); i++ {
			id, err := response.GetColumn("id").GetAsInt64(i)
			if err != nil {
				return err
			}
			vector, err := response.GetColumn("vector").Get(i)
			if err != nil {
				return err
			}
			rows = append(rows, map[string]any{"id": id, "vector": vector})
		}
		result["rows"], result["count"] = rows, response.ResultCount
		return response.Err
	}

	const dim = 128
	raw, err := os.ReadFile(cfg.Vectors)
	if err != nil {
		return err
	}
	if len(raw) == 0 || len(raw)%(dim*4) != 0 {
		return errors.New("invalid float32 query data")
	}
	vectors := make([]entity.Vector, len(raw)/(dim*4))
	for i := range vectors {
		vector := make(entity.FloatVector, dim)
		for j := range vector {
			offset := (i*dim + j) * 4
			vector[j] = math.Float32frombits(binary.LittleEndian.Uint32(raw[offset:]))
		}
		vectors[i] = vector
	}

	var groups []client.ResultSet
	switch cfg.Kind {
	case "Search":
		groups, err = mc.Search(ctx, client.NewSearchOption(cfg.Collection, cfg.Limit, vectors).
			WithANNSField("vector").WithFilter(cfg.Expr))
	case "HybridSearch":
		ann := client.NewAnnRequest("vector", cfg.Limit, vectors...).WithFilter(cfg.Expr)
		groups, err = mc.HybridSearch(ctx, client.NewHybridSearchOption(cfg.Collection, cfg.Limit, ann, ann).
			WithReranker(client.NewRRFReranker()))
	default:
		return errors.New("unsupported DQL kind")
	}
	if err != nil {
		return err
	}
	if len(groups) == 0 {
		return errors.New("Search returned no result groups")
	}
	first := groups[0]
	if first.Err != nil {
		return first.Err
	}
	hits := make([]map[string]any, 0, first.ResultCount)
	for i := 0; i < first.ResultCount; i++ {
		id, err := first.IDs.GetAsInt64(i)
		if err != nil {
			return err
		}
		hits = append(hits, map[string]any{"id": id, "distance": first.Scores[i]})
	}
	result["hits"], result["count"] = hits, len(groups)
	return nil
}
