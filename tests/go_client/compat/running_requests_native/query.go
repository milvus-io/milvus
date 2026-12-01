package main

import (
	"context"
	"fmt"
	"github.com/milvus-io/milvus/client/v3/index"
	mc "github.com/milvus-io/milvus/client/v3/milvusclient"
	"time"
)

func (w *Worker) query(c Command) M {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	client := w.clients[c.Client]
	if c.Kind == "Query" {
		fields := c.OutputFields
		if len(fields) == 0 {
			fields = []string{"id", "vector"}
		}
		r, err := client.Query(ctx, mc.NewQueryOption(c.Collection).WithFilter(c.Expr).WithOutputFields(fields...).WithLimit(c.Limit))
		if err != nil {
			return failure(err)
		}
		if r.Err != nil {
			return failure(r.Err)
		}
		result := M{"ok": true, "count": r.ResultCount}
		if c.ReturnQueryRows {
			rows := make([]M, r.ResultCount)
			for i := range rows {
				rows[i] = M{}
			}
			for _, field := range fields {
				column := r.GetColumn(field)
				if column == nil {
					return failure(fmt.Errorf("missing Query output field %q", field))
				}
				for i := range rows {
					value, err := column.Get(i)
					if err != nil {
						return failure(err)
					}
					rows[i][field] = value
				}
			}
			result["rows"] = rows
		}
		return result
	}
	vectors, e := readQueryVectors(c)
	if e != nil {
		return failure(e)
	}
	var rs []mc.ResultSet
	if c.Kind == "HybridSearch" {
		a := mc.NewAnnRequest("vector", c.Limit, vectors...).WithFilter(c.Expr)
		rs, e = client.HybridSearch(ctx, mc.NewHybridSearchOption(c.Collection, c.Limit, a, a).WithReranker(mc.NewRRFReranker()))
	} else {
		field := c.AnnsField
		if field == "" {
			field = "vector"
		}
		option := mc.NewSearchOption(c.Collection, c.Limit, vectors).WithANNSField(field).WithFilter(c.Expr)
		if len(c.OutputFields) > 0 {
			option.WithOutputFields(c.OutputFields...)
		}
		if c.VectorKind == "struct-embedding" {
			option.WithAnnParam(index.NewHNSWAnnParam(64))
			option.WithSearchParam("metric_type", "MAX_SIM_COSINE")
		}
		if c.NProbe > 0 {
			option.WithAnnParam(index.NewIvfAnnParam(c.NProbe))
		}
		rs, e = client.Search(ctx, option)
	}
	if e != nil {
		return failure(e)
	}
	hits := [][]M{}
	for _, r := range rs {
		if r.Err != nil {
			return failure(r.Err)
		}
		h := []M{}
		for i := 0; i < r.ResultCount; i++ {
			id, err := r.IDs.GetAsInt64(i)
			if err != nil {
				return failure(err)
			}
			hit := M{"id": id, "distance": r.Scores[i]}
			if c.Kind == "Search" && len(c.OutputFields) > 0 {
				fields := M{}
				for _, field := range c.OutputFields {
					column := r.GetColumn(field)
					if column == nil {
						return failure(fmt.Errorf("missing Search output field %q", field))
					}
					isNull, err := column.IsNull(i)
					if err != nil {
						return failure(err)
					}
					fields[field] = nil
					if !isNull {
						value, err := column.Get(i)
						if err != nil {
							return failure(err)
						}
						fields[field] = value
					}
				}
				hit["entity"] = fields
			}
			h = append(h, hit)
		}
		hits = append(hits, h)
	}
	return M{"ok": true, "hits": hits}
}
func (w *Worker) openIterator(ctx context.Context, c Command) error {
	client := w.clients[c.Client]
	var iterator batchIterator
	var err error
	switch c.Kind {
	case "Search":
		vectors, readErr := readQueryVectors(c)
		if readErr != nil {
			return readErr
		}
		if len(vectors) != 1 {
			return fmt.Errorf("Search Iterator requires one vector")
		}
		iterator, err = client.SearchIterator(ctx, mc.NewSearchIteratorOption(c.Collection, vectors[0]).
			WithANNSField("vector").WithFilter(c.Expr).WithBatchSize(c.BatchSize).WithIteratorLimit(int64(c.Limit)))
	case "Query":
		iterator, err = client.QueryIterator(ctx, mc.NewQueryIteratorOption(c.Collection).
			WithFilter(c.Expr).WithOutputFields("id", "vector").WithBatchSize(c.BatchSize).WithIteratorLimit(int64(c.Limit)))
	default:
		return fmt.Errorf("unknown iterator kind %q", c.Kind)
	}
	if err == nil {
		w.iterators[c.Call] = iterator
	}
	return err
}

func iteratorNext(iterator batchIterator, kind string) M {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	r, err := iterator.Next(ctx)
	if err != nil {
		return failure(err)
	}
	if r.Err != nil {
		return failure(r.Err)
	}
	column := r.IDs
	if kind == "Query" {
		column = r.GetColumn("id")
	}
	if column == nil {
		return failure(fmt.Errorf("iterator batch is missing IDs"))
	}
	ids := make([]int64, r.ResultCount)
	for i := range ids {
		ids[i], err = column.GetAsInt64(i)
		if err != nil {
			return failure(err)
		}
	}
	return M{"ok": true, "ids": ids}
}
