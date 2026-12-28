package model

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

var (
	functionSchemaPb = &schemapb.FunctionSchema{
		Id:               functionID,
		Name:             functionName,
		Type:             schemapb.FunctionType_BM25,
		InputFieldIds:    []int64{101},
		InputFieldNames:  []string{"text"},
		OutputFieldIds:   []int64{103},
		OutputFieldNames: []string{"sparse"},
	}

	functionModel = &Function{
		ID:               functionID,
		Name:             functionName,
		Type:             schemapb.FunctionType_BM25,
		InputFieldIDs:    []int64{101},
		InputFieldNames:  []string{"text"},
		OutputFieldIDs:   []int64{103},
		OutputFieldNames: []string{"sparse"},
	}
)

func TestMarshalFunctionModel(t *testing.T) {
	ret := MarshalFunctionModel(functionModel)
	assert.Equal(t, functionSchemaPb, ret)
	assert.Nil(t, MarshalFunctionModel(nil))
}

func TestMarshalFunctionModels(t *testing.T) {
	ret := MarshalFunctionModels([]*Function{functionModel})
	assert.Equal(t, []*schemapb.FunctionSchema{functionSchemaPb}, ret)
	assert.Nil(t, MarshalFunctionModels(nil))
}

func TestUnmarshalFunctionModel(t *testing.T) {
	ret := UnmarshalFunctionModel(functionSchemaPb)
	assert.Equal(t, functionModel, ret)
	assert.Nil(t, UnmarshalFunctionModel(nil))
}

func TestUnmarshalFunctionModels(t *testing.T) {
	ret := UnmarshalFunctionModels([]*schemapb.FunctionSchema{functionSchemaPb})
	assert.Equal(t, []*Function{functionModel}, ret)
	assert.Nil(t, UnmarshalFunctionModels(nil))
}

func TestFunctionEqual(t *testing.T) {
	EqualFunction := Function{
		ID:               functionID,
		Name:             functionName,
		Type:             schemapb.FunctionType_BM25,
		InputFieldIDs:    []int64{101},
		InputFieldNames:  []string{"text"},
		OutputFieldIDs:   []int64{103},
		OutputFieldNames: []string{"sparse"},
	}

	NoEqualFunction := Function{
		ID:               functionID,
		Name:             functionName,
		Type:             schemapb.FunctionType_BM25,
		InputFieldIDs:    []int64{101},
		InputFieldNames:  []string{"text"},
		OutputFieldIDs:   []int64{102},
		OutputFieldNames: []string{"sparse"},
	}

	assert.True(t, functionModel.Equal(EqualFunction))
	assert.True(t, functionModel.Equal(*functionModel.Clone()))
	assert.False(t, functionModel.Equal(NoEqualFunction))
}

func TestCloneFunctionsIsolatesFunctions(t *testing.T) {
	source := &Function{
		ID:               7,
		Name:             "bm25",
		Type:             schemapb.FunctionType_BM25,
		InputFieldIDs:    []int64{101},
		InputFieldNames:  []string{"text"},
		OutputFieldIDs:   []int64{103},
		OutputFieldNames: []string{"sparse"},
		Params:           []*commonpb.KeyValuePair{{Key: "bm25_k1", Value: "1.2"}},
	}
	original := []*Function{source}

	cloned := CloneFunctions(original)
	assert.Len(t, cloned, 1)
	assert.NotSame(t, source, cloned[0], "CloneFunctions must return cloned Function values")

	// Mutating a cloned function must not change the source it was cloned from.
	cloned[0].Name = "changed"
	cloned[0].InputFieldNames[0] = "changed"
	cloned[0].Params[0].Value = "changed"
	assert.Equal(t, "bm25", source.Name)
	assert.Equal(t, "text", source.InputFieldNames[0])
	assert.Equal(t, "1.2", source.Params[0].Value)

	// Collection.Clone must give the same guarantee for its Functions.
	collection := &Collection{Name: "collection", Functions: original}
	collectionClone := collection.Clone()
	assert.NotSame(t, collection.Functions[0], collectionClone.Functions[0])
	collectionClone.Functions[0].Name = "changed-again"
	assert.Equal(t, "bm25", collection.Functions[0].Name)
}

func TestFunctionEqualComparesParamsByValue(t *testing.T) {
	left := &Function{
		Name:   "bm25",
		Type:   schemapb.FunctionType_BM25,
		Params: []*commonpb.KeyValuePair{{Key: "bm25_k1", Value: "1.2"}},
	}
	right := &Function{
		Name:   "bm25",
		Type:   schemapb.FunctionType_BM25,
		Params: []*commonpb.KeyValuePair{{Key: "bm25_k1", Value: "1.2"}},
	}
	assert.True(t, left.Equal(*right), "equal Params values must compare equal regardless of pointer identity")
	assert.True(t, left.Equal(*left.Clone()))
}
