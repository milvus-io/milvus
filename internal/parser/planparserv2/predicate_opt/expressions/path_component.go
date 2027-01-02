package expressions

import (
	"strconv"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Distinguishes resolved accesses from native JSON tokens with contextual interpretation.
type PathComponentKind uint8

const (
	FieldComponent PathComponentKind = iota + 1
	IndexComponent
	JSONTokenComponent
)

// Holds one immutable access step; the zero value is invalid.
type PathComponent struct {
	kind  PathComponentKind
	text  string
	index int64
}

func NewFieldComponent(key string) PathComponent {
	return PathComponent{kind: FieldComponent, text: key}
}

func NewIndexComponent(index int64) PathComponent {
	return PathComponent{kind: IndexComponent, index: index}
}

func NewJSONTokenComponent(token string) PathComponent {
	return PathComponent{kind: JSONTokenComponent, text: token}
}

func (p PathComponent) Kind() PathComponentKind { return p.kind }

// Returns the object key or native JSON token.
func (p PathComponent) Text() string {
	assertions.True(p.kind == FieldComponent || p.kind == JSONTokenComponent, "expected a textual path component")
	return p.text
}

func (p PathComponent) Index() int64 {
	assertions.True(p.kind == IndexComponent, "expected an index path component")
	return p.index
}

// Decodes trusted array indexes while retaining native JSON token semantics.
func referencePath(column *planpb.ColumnInfo) []PathComponent {
	if len(column.NestedPath) == 0 {
		return nil
	}
	path := make([]PathComponent, len(column.NestedPath))
	for i, token := range column.NestedPath {
		if column.DataType == schemapb.DataType_Array {
			index, err := strconv.ParseInt(token, 10, 64)
			assertions.True(err == nil, "expected a resolved array index")
			path[i] = NewIndexComponent(index)
		} else {
			path[i] = NewJSONTokenComponent(token)
		}
	}
	return path
}
