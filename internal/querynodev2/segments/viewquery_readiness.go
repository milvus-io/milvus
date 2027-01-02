package segments

import (
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ValidateQueryViewFields checks the capabilities that schema-only native
// reopen cannot provide. Missing ordinary nullable/default columns can be
// projected, but missing Function outputs cannot be treated as empty vectors.
// Call after loading/reopening, before acknowledging the requesting view.
func (s *LocalSegment) ValidateQueryViewFields(collection *Collection) error {
	return s.validateQueryViewFields(collection, s.HasFieldData, func(id int64) bool {
		s.fieldIndexesMu.RLock()
		defer s.fieldIndexesMu.RUnlock()
		indexed := false
		s.fieldIndexes.Range(func(_ int64, index *IndexedFieldInfo) bool {
			indexed = queryViewHasIndexFiles(index.IndexInfo, id)
			return !indexed
		})
		return indexed
	})
}

func (s *LocalSegment) validateQueryViewFields(collection *Collection, hasFieldData, hasIndexFiles func(int64) bool) error {
	for _, field := range typeutil.GetAllFieldSchemas(collection.Schema()) {
		id := field.GetFieldID()
		if !field.GetIsFunctionOutput() || !collection.loadFields.Contain(id) {
			continue
		}
		if !hasFieldData(id) && !hasIndexFiles(id) {
			return merr.WrapErrServiceNotReadyMsg("segment %d has not materialized function output field %d for query view schema %d", s.ID(), id, collection.Schema().GetVersion())
		}
	}
	return nil
}

func queryViewHasIndexFiles(index *querypb.FieldIndexInfo, fieldID int64) bool {
	return index.GetFieldID() == fieldID && index.GetEnableIndex() && len(index.GetIndexFilePaths()) != 0
}
