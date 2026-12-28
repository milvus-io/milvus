package expressions

import (
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Returns an ordered Unicode diagnostic tree without a trailing newline, expanding shared subtrees at every occurrence.
// Requires a valid, immutable, non-nil acyclic graph; the output is neither serialization nor an identity key.
func PrettyPrint(root Expression) string {
	assertions.True(root != nil, "expected a constructed Expression")
	var out strings.Builder
	writePrettyLabel(&out, root)
	stack := []prettyPrintFrame{{node: root, children: root.Children()}}
	for len(stack) > 0 {
		parent := &stack[len(stack)-1]
		if parent.next == len(parent.children) {
			stack = stack[:len(stack)-1]
			continue
		}
		index := parent.next
		child := parent.children[index]
		parent.next++
		out.WriteByte('\n')
		// Ancestors retain whether their currently expanded child has later siblings.
		for _, ancestor := range stack[:len(stack)-1] {
			if ancestor.next < len(ancestor.children) {
				out.WriteString("│ ")
			} else {
				out.WriteString("  ")
			}
		}
		if parent.next < len(parent.children) {
			out.WriteString("├ ")
		} else {
			out.WriteString("└ ")
		}
		out.WriteString(prettyChildRole(parent.node, index))
		out.WriteString(": ")
		writePrettyLabel(&out, child)
		stack = append(stack, prettyPrintFrame{node: child, children: child.Children()})
	}
	return out.String()
}

// A frame retains one occurrence's children, read once, and its next child index.
type prettyPrintFrame struct {
	node     Expression
	children []Expression
	next     int
}

func prettyChildRole(parent Expression, index int) string {
	role := "child"
	switch node := parent.(type) {
	case *CallExpression:
		role = "arg"
	case *LogicalExpression:
		role = "operand"
	case *SpecialFormExpression:
		if node.Form() == In {
			if index == 0 {
				return "target"
			}
			role = "candidate"
			index--
		} else {
			role = "arg"
		}
	case *MatchExpression:
		return "predicate"
	case *ElementFilterExpression:
		if index == 0 {
			return "element_expr"
		}
		return "predicate"
	}
	return role + "[" + strconv.Itoa(index) + "]"
}

// Labels use local getters only; Expression.String may recursively render children.
func writePrettyLabel(out *strings.Builder, expression Expression) {
	switch node := expression.(type) {
	case *LiteralExpression:
		out.WriteString("LiteralExpression value=")
		if node.TemplateVariableName() != "" {
			out.WriteString("<redacted>")
		} else {
			writePrettyValue(out, node.Value())
		}
	case *TextMatchExpression:
		out.WriteString("TextMatchExpression op=")
		out.WriteString(node.Op().String())
		out.WriteString(" field_id=")
		out.WriteString(strconv.FormatInt(node.Reference().FieldID(), 10))
		out.WriteString(" options=")
		out.WriteString(strconv.Itoa(len(node.extraValues)))
	case *ReferenceExpression:
		out.WriteString("ReferenceExpression name=")
		out.WriteString(strconv.QuoteToASCII(node.DisplayName()))
		column := node.carrier.GetColumnExpr().Info
		out.WriteString(" field_id=")
		out.WriteString(strconv.FormatInt(column.FieldId, 10))
		out.WriteString(" nested_path=[")
		for i, part := range column.NestedPath {
			if i > 0 {
				out.WriteString(", ")
			}
			out.WriteString(strconv.QuoteToASCII(part))
		}
		out.WriteString("] element_level=")
		out.WriteString(strconv.FormatBool(column.IsElementLevel))
	case *CallExpression:
		out.WriteString("CallExpression function=")
		handle := node.Handle()
		out.WriteString(strconv.QuoteToASCII(handle.Namespace()))
		out.WriteByte('.')
		out.WriteString(strconv.QuoteToASCII(handle.Name()))
	case *LogicalExpression:
		out.WriteString("LogicalExpression ")
		out.WriteString(node.Operator().String())
	case *SpecialFormExpression:
		out.WriteString("SpecialFormExpression ")
		out.WriteString(node.Form().String())
	case *OpaqueExpression:
		out.WriteString("OpaqueExpression name=")
		out.WriteString(strconv.QuoteToASCII(node.DisplayName()))
	case *MatchExpression:
		out.WriteString("MatchExpression struct_name=")
		out.WriteString(strconv.QuoteToASCII(node.StructName()))
		out.WriteString(" mode=")
		out.WriteString(node.MatchType().String())
		out.WriteString(" count=")
		out.WriteString(strconv.FormatInt(node.Count(), 10))
	case *ElementFilterExpression:
		out.WriteString("ElementFilterExpression struct_name=")
		out.WriteString(strconv.QuoteToASCII(node.StructName()))
	default:
		assertions.True(false, "expected a supported Expression variant")
	}
	out.WriteString(" : ")
	writePrettySingleLine(out, expression.Type().String())
}

// Preserve diagnostic ASCII punctuation while escaping bytes/runes that could alter layout.
func writePrettySingleLine(out *strings.Builder, text string) {
	for len(text) > 0 {
		if text[0] >= ' ' && text[0] <= '~' {
			out.WriteByte(text[0])
			text = text[1:]
			continue
		}
		_, size := utf8.DecodeRuneInString(text)
		quoted := strconv.QuoteToASCII(text[:size])
		out.WriteString(quoted[1 : len(quoted)-1])
		text = text[size:]
	}
}

// Formats payloads without repeating their Types or creating expression children.
func writePrettyValue(out *strings.Builder, value *semantics.Value) {
	if value.IsNull() {
		out.WriteString("NULL")
		return
	}
	switch value.Type().Kind() {
	case schemapb.DataType_Bool:
		out.WriteString(strconv.FormatBool(value.Bool()))
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64:
		out.WriteString(strconv.FormatInt(value.Integer(), 10))
	case schemapb.DataType_Float, schemapb.DataType_Double:
		width, _ := value.Type().FloatWidth()
		out.WriteString(strconv.FormatFloat(value.Float(), 'g', -1, width))
	case schemapb.DataType_VarChar:
		out.WriteString(strconv.QuoteToASCII(value.VarChar()))
	case schemapb.DataType_Array:
		out.WriteByte('[')
		writePrettyValues(out, value.Elements())
		out.WriteByte(']')
	case schemapb.DataType_Struct:
		out.WriteByte('{')
		writePrettyValues(out, value.Fields())
		out.WriteByte('}')
	case schemapb.DataType_Timestamptz:
		out.WriteString(strconv.FormatInt(value.UnixMicros(), 10))
	default:
		assertions.True(false, "expected a supported Value domain")
	}
}

func writePrettyValues(out *strings.Builder, elements []*semantics.Value) {
	for i, element := range elements {
		if i > 0 {
			out.WriteString(", ")
		}
		writePrettyValue(out, element)
	}
}
