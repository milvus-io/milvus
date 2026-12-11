//go:build test && dynamic

package segments

import (
	"context"

	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
)

// InsertForTest populates a LocalSegment owned exclusively by a test fixture.
func InsertForTest(ctx context.Context, segment Segment, rowIDs []int64, timestamps []uint64, record *segcorepb.InsertRecord) error {
	local := segment.(*LocalSegment)
	result, err := local.csegment.Insert(ctx, &segcore.InsertRequest{RowIDs: rowIDs, Timestamps: timestamps, Record: record})
	if err == nil {
		local.insertCount.Add(result.InsertedRows)
		local.rowNum.Store(-1)
		local.memSize.Store(-1)
	}
	return err
}
