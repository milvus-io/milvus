grammar Plan;

// Entry rule for one element of output_fields. The filter entry rule is expr.
// AS is mandatory in front of an alias. The aggregate alternative comes first
// so that "sum(price)" is an aggregate call, not the generic Call expression.
selectItem:
	MUL                                                                                                     # SelectStar
	| aggregateCall (AS alias=fieldName)?                                                                   # SelectAggregate
	| expr (AS alias=fieldName)?                                                                            # SelectExpr;

// The function name is checked after parsing, in any casing (see
// isAggregateFunctionName), which keeps these names usable as field names.
aggregateCall:
	function=Identifier '(' (arg=fieldName | star=MUL)? ')';

expr:
  fieldName (op1=(ADD | SUB) INTERVAL interval_string=StringLiteral)? op2=(LT | LE | GT | GE | EQ | NE) ISO compare_string=StringLiteral # TimestamptzCompareForward
	| ISO compare_string=StringLiteral op2=(LT | LE | GT | GE | EQ | NE) fieldName (op1=(ADD | SUB) INTERVAL interval_string=StringLiteral)? # TimestamptzCompareReverse
	| IntegerConstant											                                            # Integer
	| FloatingConstant										                                                # Floating
	| BooleanConstant										                                                # Boolean
	| StringLiteral											                                                # String
	| RawStringLiteral										                                                # RawString
	| (fieldName|Meta)           			      							                                # Identifier
	| JSONIdentifier                                                                                        # JSONIdentifier
	| name=(VSCORE | VDISTANCE | VRANK | VSEGID | VSEGOFFSET | VELEMENTOFFSET | VELEMENTOFFSETS) ('(' (argField=fieldName | argIndex=IntegerConstant) ')')?  # VirtualColumn
	| StructFieldIdentifier                                                                                 # StructField
	| StructIndexFieldIdentifier                                                                            # StructIndexField
	| StructSubFieldIdentifier                                                                              # StructSubField
	| LBRACE fieldName RBRACE                                                                              # TemplateVariable
	| '(' expr ')'											                                                # Parens
	| '[' expr (',' expr)* ','? ']'                                                                         # Array
	| EmptyArray                                                                                            # EmptyArray
	| EXISTS expr                                                                                           # Exists
	| expr LIKE expr                                                                                        # Like
	| expr REGEXMATCH expr                                                                                  # RegexMatch
	| expr REGEXNOTMATCH expr                                                                               # RegexNotMatch
	| TEXTMATCH'('textField',' expr (',' textMatchOption)? ')'                                             # TextMatch
	| TEXTMATCHFUZZY'('textField',' expr ',' Identifier ASSIGN IntegerConstant ')'                         # TextMatchFuzzy
	| PHRASEMATCH'('textField',' expr (',' expr)? ')'       			                                    # PhraseMatch
	| RANDOMSAMPLE'(' expr ')'						     						                            # RandomSample
	| ElementFilter'('fieldName',' expr')'                                	                                # ElementFilter
	| op=(MATCH_ALL | MATCH_ANY) '(' fieldName ',' expr ')'                                                 # MatchSimple
	| op=(MATCH_LEAST | MATCH_MOST | MATCH_EXACT) '(' fieldName ',' expr ',' THRESHOLD ASSIGN IntegerConstant ')'  # MatchThreshold
	| expr POW expr											                                                # Power
	| op = (ADD | SUB | BNOT | NOT) expr					                                                # Unary
//	| '(' typeName ')' expr									                                                # Cast
	| expr op = (MUL | DIV | MOD) expr						                                                # MulDivMod
	| expr op = (ADD | SUB) expr							                                                # AddSub
	| expr op = (SHL | SHR) expr							                                                # Shift
	| expr op = NOT? IN expr                                                                                # Term
	| (JSONContains | ArrayContains)'('expr',' expr')'                                                      # JSONContains
	| (JSONContainsAll | ArrayContainsAll)'('expr',' expr')'                                                # JSONContainsAll
	| (JSONContainsAny | ArrayContainsAny)'('expr',' expr')'                                                # JSONContainsAny
	| op=(STEuqals | STTouches | STOverlaps | STCrosses | STContains | STIntersects | STWithin) '(' fieldName ',' expr ')'  # SpatialBinary
	| STDWithin'('fieldName',' expr',' expr')'                                                             # STDWithin
	| STIsValid'('fieldName')'                                  			 	                            # STIsValid
	| ArrayLength'('(fieldName | JSONIdentifier | StructFieldIdentifier | StructSubFieldIdentifier | StructIndexFieldIdentifier)')'      # ArrayLength
	| function=Identifier '(' field=fieldReference ',' expr ',' option=Identifier ASSIGN kind=Identifier ')' # MembershipMatchWithOption
	| Identifier '(' ( expr (',' expr )* ','? )? ')'                                                        # Call
	| expr op1 = (LT | LE) (fieldName | JSONIdentifier | StructSubFieldIdentifier | StructIndexFieldIdentifier) op2 = (LT | LE) expr	# Range
	| expr op1 = (GT | GE) (fieldName | JSONIdentifier | StructSubFieldIdentifier | StructIndexFieldIdentifier) op2 = (GT | GE) expr    # ReverseRange
	| expr op = (LT | LE | GT | GE) expr					                                                # Relational
	| expr op = (EQ | NE) expr								                                                # Equality
	| expr BAND expr										                                                # BitAnd
	| expr BXOR expr										                                                # BitXor
	| expr BOR expr											                                                # BitOr
	| expr AND expr											                                                # LogicalAnd
	| expr OR expr											                                                # LogicalOr
	| (fieldName | JSONIdentifier | StructFieldIdentifier | StructIndexFieldIdentifier | StructSubFieldIdentifier) ISNULL             # IsNull
	| (fieldName | JSONIdentifier | StructFieldIdentifier | StructIndexFieldIdentifier | StructSubFieldIdentifier) ISNOTNULL          # IsNotNull;

// These keywords retain their specialized syntax while also naming fields.
// Operators and constants remain reserved, and generic function names and
// option names continue to use Identifier rather than this rule.
fieldName:
	Identifier
	| AS
	| ISO
	| INTERVAL
	| MINIMUM_SHOULD_MATCH
	| THRESHOLD
	| TEXTMATCHFUZZY
	| MATCH_ALL
	| MATCH_ANY
	| MATCH_LEAST
	| MATCH_MOST
	| MATCH_EXACT
	| ElementFilter
	| STEuqals
	| STTouches
	| STOverlaps
	| STCrosses
	| STContains
	| STIntersects
	| STWithin
	| STDWithin
	| STIsValid;

fieldReference:
	fieldName
	| Meta
	| JSONIdentifier
	| StructFieldIdentifier
	| StructIndexFieldIdentifier
	| StructSubFieldIdentifier;

textField: fieldName | StructSubFieldIdentifier;

textMatchOption:
	MINIMUM_SHOULD_MATCH ASSIGN IntegerConstant;

// Nothing calls entry: handleInternal parses with expr and checks for EOF itself.
// The rule tells ANTLR that EOF can follow expr. Without it, SLL prediction finds
// no viable alternative at the end of every input and takes its slow error path,
// building a NoViableAltException and splitting the config set on every parse.
entry: expr EOF;

LBRACE: '{';
RBRACE: '}';

LT: '<';
LE: '<=';
GT: '>';
GE: '>=';
EQ: '==';
NE: '!=';

LIKE: 'like' | 'LIKE';
EXISTS: 'exists' | 'EXISTS';
TEXTMATCH: 'text_match'|'TEXT_MATCH';
TEXTMATCHFUZZY: 'text_match_fuzzy'|'TEXT_MATCH_FUZZY';
PHRASEMATCH: 'phrase_match'|'PHRASE_MATCH';
RANDOMSAMPLE: 'random_sample' | 'RANDOM_SAMPLE';
MATCH_ALL: 'match_all' | 'MATCH_ALL';
MATCH_ANY: 'match_any' | 'MATCH_ANY';
MATCH_LEAST: 'match_least' | 'MATCH_LEAST';
MATCH_MOST: 'match_most' | 'MATCH_MOST';
MATCH_EXACT: 'match_exact' | 'MATCH_EXACT';
INTERVAL: 'interval' | 'INTERVAL';
ISO: 'iso' | 'ISO';
MINIMUM_SHOULD_MATCH: 'minimum_should_match' | 'MINIMUM_SHOULD_MATCH';
THRESHOLD: 'threshold' | 'THRESHOLD';
AS: 'as' | 'AS';
REGEXMATCH: '=~';
REGEXNOTMATCH: '!~';
ASSIGN: '=';

ADD: '+';
SUB: '-';
MUL: '*';
DIV: '/';
MOD: '%';
POW: '**';
SHL: '<<';
SHR: '>>';
BAND: '&';
BOR: '|';
BXOR: '^';

AND: '&&' | 'and' | 'AND';
OR: '||' | 'or' | 'OR';

ISNULL: 'is null' | 'IS NULL';
ISNOTNULL: 'is not null' | 'IS NOT NULL';

BNOT: '~';
NOT: '!' | 'not' | 'NOT';

IN: 'in' | 'IN';
EmptyArray: '[' (Whitespace | Newline)* ']';

JSONContains: 'json_contains' | 'JSON_CONTAINS';
JSONContainsAll: 'json_contains_all' | 'JSON_CONTAINS_ALL';
JSONContainsAny: 'json_contains_any' | 'JSON_CONTAINS_ANY';

ArrayContains: 'array_contains' | 'ARRAY_CONTAINS';
ArrayContainsAll: 'array_contains_all' | 'ARRAY_CONTAINS_ALL';
ArrayContainsAny: 'array_contains_any' | 'ARRAY_CONTAINS_ANY';
ArrayLength: 'array_length' | 'ARRAY_LENGTH';
ElementFilter: 'element_filter' | 'ELEMENT_FILTER';

STEuqals:'st_equals' | 'ST_EQUALS';
STTouches:'st_touches' | 'ST_TOUCHES';
STOverlaps: 'st_overlaps' | 'ST_OVERLAPS';
STCrosses: 'st_crosses' | 'ST_CROSSES';
STContains: 'st_contains' | 'ST_CONTAINS';
STIntersects : 'st_intersects' | 'ST_INTERSECTS';
STWithin :'st_within' | 'ST_WITHIN';
STDWithin: 'st_dwithin' | 'ST_DWITHIN';
STIsValid: 'st_isvalid' | 'ST_ISVALID';

BooleanConstant: 'true' | 'True' | 'TRUE' | 'false' | 'False' | 'FALSE';

IntegerConstant:
	DecimalConstant
	| OctalConstant
	| HexadecimalConstant
	| BinaryConstant;

FloatingConstant:
	DecimalFloatingConstant
	| HexadecimalFloatingConstant;

Identifier: Nondigit (Nondigit | Digit)*;
Meta: '$meta';
VSCORE: '$score';
VDISTANCE: '$distance';
VRANK: '$rank';
VSEGID: '$seg_id';
VSEGOFFSET: '$seg_offset';
VELEMENTOFFSET: '$element_offset';
VELEMENTOFFSETS: '$element_offsets';

StringLiteral: EncodingPrefix? ('"' DoubleSCharSequence? '"' | '\'' SingleSCharSequence? '\'');
RawStringLiteral: [rR] ('"' DoubleRChar* '"' | '\'' SingleRChar* '\'');
JSONIdentifier: (Identifier | Meta)('[' (StringLiteral | RawStringLiteral | DecimalConstant) ']')+;
StructIndexFieldIdentifier: Identifier '[' DecimalConstant ']' '[' Identifier ']';
StructFieldIdentifier: Identifier '[' Identifier ']';
StructSubFieldIdentifier: '$[' Identifier ']';

fragment EncodingPrefix: 'u8' | 'u' | 'U' | 'L';

fragment DoubleSCharSequence: DoubleSChar+;
fragment SingleSCharSequence: SingleSChar+;

fragment DoubleSChar: ~["\\\r\n] | EscapeSequence | '\\\n' | '\\\r\n';
fragment SingleSChar: ~['\\\r\n] | EscapeSequence | '\\\n' | '\\\r\n';
// Raw string chars: a backslash is kept verbatim (no unescaping). A backslash
// before the delimiter only prevents termination; both bytes stay in the token.
fragment DoubleRChar: ~["\\\r\n] | '\\' ~[\r\n];
fragment SingleRChar: ~['\\\r\n] | '\\' ~[\r\n];
fragment Nondigit: [a-zA-Z_];
fragment Digit: [0-9];
fragment BinaryConstant: '0' [bB] [0-1]+;
fragment DecimalConstant: NonzeroDigit Digit* | '0';
fragment OctalConstant: '0' OctalDigit*;
fragment HexadecimalConstant: '0' [xX] HexadecimalDigitSequence;
fragment NonzeroDigit: [1-9];
fragment OctalDigit: [0-7];
fragment HexadecimalDigit: [0-9a-fA-F];
fragment HexQuad:
	HexadecimalDigit HexadecimalDigit HexadecimalDigit HexadecimalDigit;
fragment UniversalCharacterName:
	'\\u' HexQuad
	| '\\U' HexQuad HexQuad;
fragment DecimalFloatingConstant:
	FractionalConstant ExponentPart?
	| DigitSequence ExponentPart;
fragment HexadecimalFloatingConstant:
	'0' [xX] (
		HexadecimalFractionalConstant
		| HexadecimalDigitSequence
	) BinaryExponentPart;
fragment FractionalConstant:
	DigitSequence? '.' DigitSequence
	| DigitSequence '.';
fragment ExponentPart: [eE] [+-]? DigitSequence;
fragment DigitSequence: Digit+;
fragment HexadecimalFractionalConstant:
	HexadecimalDigitSequence? '.' HexadecimalDigitSequence
	| HexadecimalDigitSequence '.';
fragment HexadecimalDigitSequence: HexadecimalDigit+;
fragment BinaryExponentPart: [pP] [+-]? DigitSequence;
fragment EscapeSequence:
	'\\' ['"?abfnrtv\\]
	| '\\' OctalDigit OctalDigit? OctalDigit?
	| '\\x' HexadecimalDigitSequence
	| UniversalCharacterName
	| '\\' ~[\r\n];

Whitespace: [ \t]+ -> skip;

Newline: ( '\r' '\n'? | '\n') -> skip;
