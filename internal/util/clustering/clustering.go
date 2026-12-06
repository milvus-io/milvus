package clustering

import (
	"encoding/binary"
	"math"
	"strconv"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/distance"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func CalcVectorDistance(dim int64, dataType schemapb.DataType, left []byte, right []float32, metric string) ([]float32, error) {
	switch dataType {
	case schemapb.DataType_FloatVector:
		distance, err := distance.CalcFloatDistance(dim, DeserializeFloatVector(left), right, metric)
		if err != nil {
			return nil, err
		}
		return distance, nil
	// todo support other vector type
	case schemapb.DataType_BinaryVector:
	case schemapb.DataType_Float16Vector:
	case schemapb.DataType_BFloat16Vector:
	case schemapb.DataType_Int8Vector:
	default:
		return nil, merr.ErrParameterInvalid
	}
	return nil, nil
}

func DeserializeFloatVector(data []byte) []float32 {
	vectorLen := len(data) / 4 // Each float32 occupies 4 bytes
	fv := make([]float32, vectorLen)

	for i := 0; i < vectorLen; i++ {
		bits := binary.LittleEndian.Uint32(data[i*4 : (i+1)*4])
		fv[i] = math.Float32frombits(bits)
	}

	return fv
}

func SerializeFloatVector(fv []float32) []byte {
	data := make([]byte, 0, 4*len(fv)) // float32 occupies 4 bytes
	buf := make([]byte, 4)
	for _, f := range fv {
		binary.LittleEndian.PutUint32(buf, math.Float32bits(f))
		data = append(data, buf...)
	}
	return data
}

func GetClusteringKeyField(collectionSchema *schemapb.CollectionSchema) *schemapb.FieldSchema {
	if collectionSchema == nil {
		return nil
	}
	var clusteringKeyField *schemapb.FieldSchema
	var partitionKeyField *schemapb.FieldSchema
	vectorFields := make([]*schemapb.FieldSchema, 0)
	byID := make(map[int64]*schemapb.FieldSchema, len(collectionSchema.GetFields()))
	totalVectorFields := 0
	for _, field := range collectionSchema.GetFields() {
		byID[field.GetFieldID()] = field
		if field.IsClusteringKey {
			clusteringKeyField = field
		}
		if field.IsPartitionKey {
			partitionKeyField = field
		}
		if typeutil.IsVectorType(field.GetDataType()) {
			totalVectorFields++
			if !field.GetNullable() && typeutil.IsDenseFloatVectorType(field.GetDataType()) {
				vectorFields = append(vectorFields, field)
			}
		}
	}
	// in some server mode, we regard partition key field or vector field as clustering key by default.
	// here is the priority: clusteringKey > partitionKey > pinned implicit vector field > vector field(only single vector)
	if clusteringKeyField != nil {
		if typeutil.IsVectorType(clusteringKeyField.GetDataType()) &&
			(!paramtable.Get().CommonCfg.EnableVectorClusteringKey.GetAsBool() || clusteringKeyField.GetNullable() || !typeutil.IsDenseFloatVectorType(clusteringKeyField.GetDataType())) {
			return nil
		}
		return clusteringKeyField
	}
	if paramtable.Get().CommonCfg.UsePartitionKeyAsClusteringKey.GetAsBool() && partitionKeyField != nil {
		return partitionKeyField
	}
	if paramtable.Get().CommonCfg.EnableVectorClusteringKey.GetAsBool() &&
		paramtable.Get().CommonCfg.UseVectorAsClusteringKey.GetAsBool() {
		for _, kv := range collectionSchema.GetProperties() {
			if kv.GetKey() == common.ImplicitClusteringKeyFieldIDKey {
				if id, err := strconv.ParseInt(kv.GetValue(), 10, 64); err == nil {
					if pinned := byID[id]; pinned != nil && !pinned.GetNullable() && typeutil.IsDenseFloatVectorType(pinned.GetDataType()) {
						return pinned
					}
				}
			}
		}
		if totalVectorFields == 1 && len(vectorFields) == 1 {
			return vectorFields[0]
		}
	}
	return nil
}

// ResolveExistingClusteringKeyField resolves the clustering key field from schema for a
// segment that already carries cluster ownership, independent of runtime feature toggles
// (which only gate new clustering plans, not reading or preserving existing L2 segments).
func ResolveExistingClusteringKeyField(collectionSchema *schemapb.CollectionSchema) *schemapb.FieldSchema {
	if collectionSchema == nil {
		return nil
	}
	var clusteringKeyField, partitionKeyField *schemapb.FieldSchema
	var denseVectors []*schemapb.FieldSchema
	byID := make(map[int64]*schemapb.FieldSchema, len(collectionSchema.GetFields()))
	totalVectorFields := 0
	for _, field := range collectionSchema.GetFields() {
		byID[field.GetFieldID()] = field
		if field.IsClusteringKey {
			clusteringKeyField = field
		}
		if field.IsPartitionKey {
			partitionKeyField = field
		}
		if typeutil.IsVectorType(field.GetDataType()) {
			totalVectorFields++
			if !field.GetNullable() && typeutil.IsDenseFloatVectorType(field.GetDataType()) {
				denseVectors = append(denseVectors, field)
			}
		}
	}
	if clusteringKeyField != nil {
		return clusteringKeyField
	}
	if partitionKeyField != nil {
		return partitionKeyField
	}
	for _, kv := range collectionSchema.GetProperties() {
		if kv.GetKey() == common.ImplicitClusteringKeyFieldIDKey {
			if id, err := strconv.ParseInt(kv.GetValue(), 10, 64); err == nil {
				if pinned := byID[id]; pinned != nil && !pinned.GetNullable() && typeutil.IsDenseFloatVectorType(pinned.GetDataType()) {
					return pinned
				}
			}
		}
	}
	if totalVectorFields == 1 && len(denseVectors) == 1 {
		return denseVectors[0]
	}
	return nil
}
