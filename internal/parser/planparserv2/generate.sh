#!/usr/bin/env sh
set -e

# Generates the expression parser from Plan.g4 with two tools:
#   - ANTLR (the jar under scripts/): lexer, parser, visitor and the context types;
#   - galop (https://github.com/martianoff/galop): PlanGalopLexer and PlanGalopParser,
#     which build ANTLR's contexts and report ANTLR's errors, so the visitor and the
#     error listener work unchanged with either parser.
# Both tools are checked before anything is deleted, so a missing or wrong tool
# leaves generated/ as it was.

cd "$(dirname "$0")"
ANTLR_JAR="$(cd ../../../scripts && pwd)/antlr-4.13.2-complete.jar"
GALOP_VERSION="0.9.0"
GALOP="${GALOP:-galop}"

if ! command -v java >/dev/null 2>&1; then
    echo "Error: java not found; ANTLR needs it." >&2
    exit 1
fi
if [ ! -f "$ANTLR_JAR" ]; then
    echo "Error: $ANTLR_JAR not found." >&2
    exit 1
fi
if ! command -v "$GALOP" >/dev/null 2>&1; then
    echo "Error: galop not found. Download galop $GALOP_VERSION from" >&2
    echo "https://github.com/martianoff/galop/releases/tag/$GALOP_VERSION and put it on PATH as 'galop' (or set GALOP=/path/to/galop)." >&2
    exit 1
fi
got_version=$("$GALOP" -version 2>/dev/null | awk '{print $2}')
if [ "$got_version" != "$GALOP_VERSION" ]; then
    echo "Error: galop $GALOP_VERSION is required, found '${got_version:-unknown}' at $(command -v "$GALOP")." >&2
    exit 1
fi

# Generate into a temporary directory and swap it in only when both tools succeed.
tmp=$(mktemp -d "${TMPDIR:-/tmp}/planparser-gen.XXXXXX")
trap 'rm -rf "$tmp"' EXIT
cp Plan.g4 "$tmp/"
(
    cd "$tmp"
    java -Xmx500M -cp "$ANTLR_JAR:$CLASSPATH" org.antlr.v4.Tool \
        -Dlanguage=Go -package planparserv2 -o generated -no-listener -visitor Plan.g4
    "$GALOP" -Dlanguage=Go -Dflavor=antlr -package planparserv2 -visitor -no-listener \
        -Xexact-output-dir -o generated Plan.g4
)
rm -fr generated
mv "$tmp/generated" generated
