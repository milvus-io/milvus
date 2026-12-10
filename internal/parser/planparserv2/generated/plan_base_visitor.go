// Code generated from Plan.g4 by ANTLR 4.13.2. DO NOT EDIT.

package planparserv2 // Plan
import "github.com/antlr4-go/antlr/v4"

type BasePlanVisitor struct {
	*antlr.BaseParseTreeVisitor
}

func (v *BasePlanVisitor) VisitSelectStar(ctx *SelectStarContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitSelectAggregate(ctx *SelectAggregateContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitSelectExpr(ctx *SelectExprContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitAggregateCall(ctx *AggregateCallContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitString(ctx *StringContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitFloating(ctx *FloatingContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitTextMatchFuzzy(ctx *TextMatchFuzzyContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitIsNotNull(ctx *IsNotNullContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitIdentifier(ctx *IdentifierContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitLike(ctx *LikeContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitRegexNotMatch(ctx *RegexNotMatchContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitEquality(ctx *EqualityContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitBoolean(ctx *BooleanContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitShift(ctx *ShiftContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitTimestamptzCompareForward(ctx *TimestamptzCompareForwardContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitReverseRange(ctx *ReverseRangeContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitEmptyArray(ctx *EmptyArrayContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitPhraseMatch(ctx *PhraseMatchContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitArrayLength(ctx *ArrayLengthContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitTerm(ctx *TermContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitJSONContains(ctx *JSONContainsContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitRange(ctx *RangeContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitSTIsValid(ctx *STIsValidContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitMatchThreshold(ctx *MatchThresholdContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitBitXor(ctx *BitXorContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitElementFilter(ctx *ElementFilterContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitBitAnd(ctx *BitAndContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitStructIndexField(ctx *StructIndexFieldContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitJSONIdentifier(ctx *JSONIdentifierContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitRandomSample(ctx *RandomSampleContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitRawString(ctx *RawStringContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitSpatialBinary(ctx *SpatialBinaryContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitParens(ctx *ParensContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitJSONContainsAll(ctx *JSONContainsAllContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitLogicalOr(ctx *LogicalOrContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitMulDivMod(ctx *MulDivModContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitStructField(ctx *StructFieldContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitLogicalAnd(ctx *LogicalAndContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitTemplateVariable(ctx *TemplateVariableContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitMembershipMatchWithOption(ctx *MembershipMatchWithOptionContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitTimestamptzCompareReverse(ctx *TimestamptzCompareReverseContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitSTDWithin(ctx *STDWithinContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitCall(ctx *CallContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitBitOr(ctx *BitOrContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitAddSub(ctx *AddSubContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitRelational(ctx *RelationalContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitTextMatch(ctx *TextMatchContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitMatchSimple(ctx *MatchSimpleContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitUnary(ctx *UnaryContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitInteger(ctx *IntegerContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitArray(ctx *ArrayContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitJSONContainsAny(ctx *JSONContainsAnyContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitExists(ctx *ExistsContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitIsNull(ctx *IsNullContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitRegexMatch(ctx *RegexMatchContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitVirtualColumn(ctx *VirtualColumnContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitStructSubField(ctx *StructSubFieldContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitPower(ctx *PowerContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitFieldName(ctx *FieldNameContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitFieldReference(ctx *FieldReferenceContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitTextField(ctx *TextFieldContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitTextMatchOption(ctx *TextMatchOptionContext) interface{} {
	return v.VisitChildren(ctx)
}

func (v *BasePlanVisitor) VisitEntry(ctx *EntryContext) interface{} {
	return v.VisitChildren(ctx)
}
