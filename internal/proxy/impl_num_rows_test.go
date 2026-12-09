package proxy

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestCheckNumRowsAgainstFieldsData(t *testing.T) {
	longField := func(n int) *schemapb.FieldData {
		return &schemapb.FieldData{
			Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: make([]int64, n)}},
			}},
		}
	}

	assert.NoError(t, checkNumRowsAgainstFieldsData(3, []*schemapb.FieldData{longField(3)}))
	assert.NoError(t, checkNumRowsAgainstFieldsData(0, nil))
	// fewer rows than the data is left to the existing row-count validation
	assert.NoError(t, checkNumRowsAgainstFieldsData(2, []*schemapb.FieldData{longField(3)}))

	err := checkNumRowsAgainstFieldsData(math.MaxUint32, nil)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	err = checkNumRowsAgainstFieldsData(math.MaxUint32, []*schemapb.FieldData{longField(3)})
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
}
