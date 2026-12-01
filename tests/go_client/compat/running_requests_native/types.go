package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/milvus-io/milvus/client/v3/entity"
	mc "github.com/milvus-io/milvus/client/v3/milvusclient"
	"math"
	"os"
	"sync"
)

type M = map[string]any
type Command struct {
	Op, Client, URI, Token, DB, Collection, User, Reason, Kind, Call, Expr, Vectors string
	VectorKind, RequestID, AnnsField                                                string
	OutputFields                                                                    []string
	ReturnQueryRows                                                                 bool
	IDs                                                                             []string
	MinMS                                                                           int64
	NQ, Limit, NProbe, BatchSize                                                    int
}
type batchIterator interface {
	Next(context.Context) (mc.ResultSet, error)
}

type Worker struct {
	iterators map[string]batchIterator
	clients   map[string]*mc.Client
	jobs      map[string]chan M
	counts    map[string]map[string]int
	mu        sync.Mutex
}

func failure(e error) M {
	code := int32(-1)
	var ce interface{ Code() int32 }
	if errors.As(e, &ce) {
		code = ce.Code()
	}
	return M{"ok": false, "code": code, "message": e.Error()}
}
func rows(rs []*entity.RunningRequest) []M {
	out := []M{}
	for _, r := range rs {
		out = append(out, M{"request_id": r.ID, "proxy_id": r.ProxyID, "type": r.Type, "db_name": r.DBName, "collection_name": r.CollectionName, "user": r.User, "client_addr": r.ClientAddr, "nq": r.NQ, "topk": r.TopK, "expr": r.Expr, "start_time_ms": r.StartTime.UnixMilli(), "queued_ms": r.Queued.Milliseconds(), "elapsed_ms": r.Elapsed.Milliseconds(), "state": r.State, "task_ids": r.TaskIDs, "trace_id": r.TraceID, "cancellable": r.Cancellable})
	}
	return out
}
func nodes(ns []entity.RequestNodeResult) []M {
	out := []M{}
	for _, n := range ns {
		s := ""
		if n.Err != nil {
			s = n.Err.Error()
		}
		out = append(out, M{"node_id": n.NodeID, "answered": n.Err == nil, "unimplemented": n.Unimplemented, "error": s})
	}
	return out
}
func readQueryVectors(c Command) ([]entity.Vector, error) {
	raw, err := os.ReadFile(c.Vectors)
	if err != nil {
		return nil, err
	}
	vectors := make([]entity.Vector, c.NQ)
	if c.VectorKind == "" {
		const dim = 128
		if len(raw)/4/dim < c.NQ {
			return nil, fmt.Errorf("dense input has fewer than %d vectors", c.NQ)
		}
		for i := range vectors {
			v := make(entity.FloatVector, dim)
			for j := range v {
				v[j] = math.Float32frombits(binary.LittleEndian.Uint32(raw[(i*dim+j)*4:]))
			}
			vectors[i] = v
		}
		return vectors, nil
	}

	var inputs []json.RawMessage
	if err := json.Unmarshal(raw, &inputs); err != nil {
		return nil, err
	}
	if len(inputs) < c.NQ {
		return nil, fmt.Errorf("indexed input has fewer than %d vectors", c.NQ)
	}
	for i := range vectors {
		switch c.VectorKind {
		case "binary":
			var value []byte
			if err := json.Unmarshal(inputs[i], &value); err != nil {
				return nil, err
			}
			if len(value) != 16 {
				return nil, fmt.Errorf("binary input %d must contain 16 bytes", i)
			}
			vectors[i] = entity.BinaryVector(value)
		case "sparse":
			var value map[uint32]float32
			if err := json.Unmarshal(inputs[i], &value); err != nil {
				return nil, err
			}
			positions := make([]uint32, 0, len(value))
			weights := make([]float32, 0, len(value))
			for position, weight := range value {
				positions = append(positions, position)
				weights = append(weights, weight)
			}
			embedding, err := entity.NewSliceSparseEmbedding(positions, weights)
			if err != nil {
				return nil, err
			}
			vectors[i] = embedding
		case "struct-embedding":
			var value []entity.FloatVector
			if err := json.Unmarshal(inputs[i], &value); err != nil {
				return nil, err
			}
			if len(value) != 1 || len(value[0]) != 32 {
				return nil, fmt.Errorf("struct input %d must contain one 32-dimensional embedding", i)
			}
			vectors[i] = entity.FloatVectorArray(value)
		case "bm25":
			var value string
			if err := json.Unmarshal(inputs[i], &value); err != nil {
				return nil, err
			}
			vectors[i] = entity.Text(value)
		default:
			return nil, fmt.Errorf("unknown vector kind %q", c.VectorKind)
		}
	}
	return vectors, nil
}
