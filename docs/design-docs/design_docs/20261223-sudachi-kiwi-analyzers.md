# MEP: Sudachi and Kiwi tokenizers for Milvus

- **Created:** 2026-12-23
- **Status:** Draft
- **Component:** Text analysis, BM25, text indexes
- **Tracking issue:** [milvus-io/milvus#57360](https://github.com/milvus-io/milvus/issues/57360)

## Summary

Add two opt-in tokenizers to the existing analyzer JSON. Sudachi.rs provides
Japanese segmentation and normalization. Kiwi provides Korean morphological
analysis. Both work behind the existing analyzer ABI. There is no new RPC,
schema field, index format, service, or automatic language selector.

## Motivation

A dictionary's best segmentation for indexing an entity can differ from the
best one for finding its components. Japanese queries for a verb should find
inflected forms. Korean queries should be able to omit particles without
discarding a meaning-bearing prefix. Existing configurations must continue to
produce the tokens on which their indexes depend.

## Public interfaces

Use a string for the defaults, or use a tokenizer object in a custom analyzer.

```json
{"tokenizer":{"type":"sudachi","mode":"A","form":"normalized","filter_pos":true}}
```

- Modes A, B and C choose progressively coarser segmentation. With the pinned
  Core dictionary, 選挙管理委員会 yields 選挙 / 管理 / 委員 / 会 in A,
  選挙 / 管理 / 委員会 in B, and one term in C.
- The default normalized form applies NFKC and lowercase to Sudachi's normalized
  form. For example, 歩いた contributes 歩く. Use `"form":"surface"` for
  original text. `filter_pos` defaults to true, dropping auxiliary verbs,
  particles, conjunctions, interjections and symbols.
- In surface mode, if one source character expands into several morphemes,
  a single retained morpheme keeps the original character once. With the
  default POS filter, 注文⑴明細 yields 注文 / ⑴ / 明細 in surface mode
  and 注文 / 1 / 明細 in normalized mode.
- Whitespace leaves no position gap, even with POS filtering disabled.
  Before segmentation, the adapter maps U+000C, U+0085, U+1680, U+2028 and
  U+2029 to spaces of the same UTF-8 width so offsets still refer to the
  original text.

```json
{"tokenizer":{"type":"kiwi","filter_pos":true},"filter":["lowercase"]}
```

Kiwi returns morphological forms. The default POS filter drops endings,
particles and most symbol tags, retaining SL, SH, SN and the XPN prefix.
For example, 서울에서 사과를 먹었다 contributes 서울 / 사과 / 먹. Lowercase
in the example is an ordinary downstream Milvus filter, useful for Latin
words in Korean text. Kiwi receives the original string, without implicit
NFKC. Setting `filter_pos` to false on either tokenizer keeps function words
and punctuation. Whitespace is omitted. The tokenizer object accepts no
model paths, dictionary overrides, URLs or plugin settings.

## Design details

1. The binding validates the options and opens the operator-installed resources
   when building an analyzer. An analyzer clone shares the immutable model.
   The cache holds one verified installation per backend per process. Failures
   are not cached. No model or dictionary is downloaded during validation,
   query, replay or indexing.
2. Sudachi uses the embedded configuration and a verified owned dictionary
   snapshot. Kiwi uses the versioned C API loaded from the absolute path in the
   process environment. The library must remain installed at a trusted location.
   The wrapper owns the library, model and per-call results, checks the runtime
   version, and translates UTF-16 offsets to UTF-8 byte boundaries. Interior
   NULs are separators for Kiwi. Overlapping offsets and elided, zero-width
   morphemes can occur. A position is independent of a byte offset.
3. Both tokenizers emit unit position lengths. Filtered particles and other
   linguistic tokens leave position gaps. Dropped punctuation and spaces do
   not. Input normalization expansions may share a source span. An outer
   mapping char filter remaps offsets to the original string once.

   Sudachi takes the longest prefix that fits both 32,768 Unicode scalar
   values and the library's 49,149-byte UTF-8 input limit. It cuts at that
   character boundary regardless of punctuation or whitespace and continues
   with the suffix. If input rewriting exceeds the library's internal limit,
   the tokenizer retries with a shorter prefix. A word spanning a cut can be
   indexed as separate terms. Kiwi's separate byte budget accounts for the
   postings limit.
4. Keep both existing Tantivy versions and their tokenizer API. Sudachi,
   Kiwi, Lindera and gRPC report analysis failures when opening a stream.
   Milvus scopes an error slot to the synchronous stream opener on the
   calling thread. Nested filters and language identification open the
   child stream before returning. A failed query cannot mark an index
   writer as failed, even when they share a tokenizer registry. The C
   entry point and queries use `try_token_stream` to return errors.
   An unguarded call to the raw Rust API still has no error channel.
5. V5 and V7 enqueue raw text. All clones of a writer's fallible tokenizers
   share its first indexing error. Before publishing, the binding calls
   `prepare_commit` to join the workers and checks that error. Only a clean
   batch is committed. A failed writer rejects new rows and commits until
   rollback succeeds. Workers may process already queued rows in the meantime.
   A deterministic failure will recur if the same input is replayed.
   A successfully analyzed term can exceed 65,530 UTF-8 bytes after
   normalization. The postings writer skips that term, retains the row and
   preserves the positions of subsequent terms in the same value. This limit
   applies to the text index, not the analyzer's token stream.
   Unknown options are invalid arguments. Missing or incompatible system
   resources are deployment errors. No fallback to a different linguistic
   analyzer is allowed when resources fail to initialize.

## Deployment and compatibility

Lindera reports segmentation and token-filter errors through the binding.
The gRPC tokenizer accepts existing definitions containing `default_tokens`
but no longer substitutes those tokens on RPC failure. A successful response
with zero tokens is still valid. For failed RPCs, Milvus reports the status
code and omits the server message and metadata. A connection failure is a
runtime error. Invalid analyzer parameters remain configuration errors.
This changes failure handling for previously deployed gRPC analyzers. Existing
indexes that contain fallback tokens require reindexing to remove them.

The source pins [Sudachi.rs v0.7.0](https://github.com/WorksApplications/sudachi.rs/tree/v0.7.0).
Provision the relevant assets on **every** participant that constructs an
analyzer, including recovery, indexing and standby clusters. The following
is an example for a Linux image with an explicitly configured resource root.
The script arguments are operator paths, never schema parameters.

```sh
# Set function.analyzer.local_resource_path to this value in milvus.yaml.
DICT_ROOT=/var/lib/milvus/analyzer
LIB_DIR=/opt/milvus/kiwi
scripts/prepare_sudachi.sh "$DICT_ROOT"
scripts/prepare_kiwi.sh "$DICT_ROOT" "$LIB_DIR"
# Apply in the service's deployment environment before starting Milvus.
export MILVUS_KIWI_LIBRARY="$LIB_DIR/libkiwi.so.0.26.0"
```

For an offline installation supply the wheel as the second Sudachi argument
and a directory containing the six pinned archives as the third Kiwi
argument. On macOS use `libkiwi.0.26.0.dylib`. Run the installers during
image preparation. Ship the resulting directories read-only. The Kiwi
library directory must not be writable by tenants or file-resource uploads.
The Kiwi installer needs a library directory that supports hard links.
Each script refuses to overwrite an installation. After an interrupted
install check for a partially published pair and provision into clean paths.

| Dependency | Path or requirement | Distribution |
| --- | --- | --- |
| [SudachiDict Core](https://github.com/WorksApplications/SudachiDict#licenses) | `sudachi/20261015/system.dic` under the root, about 193 MiB | Apache-2.0, retain attribution and dictionary notices |
| [Kiwi v0.26.0](https://github.com/bab2min/Kiwi/tree/v0.26.0) | Shared library and `kiwi/0.26.0/` CoNGram model, about 121 MiB model files | Apache-2.0, preserve [third-party notices](https://github.com/bab2min/Kiwi/blob/v0.26.0/NOTICE), including Eigen MPL-2.0 and its source availability requirements |

These are pinned system assets like the Lindera installation, independent of
request-supplied resource files and their upload limits. If the resource
root is unset in yaml, Milvus derives it from `localStorage.path/analyzer`.
The current logical names must retain their dictionary and ABI semantics.
An incompatible upgrade requires new versioned semantics and reindexing.
The analyzer JSON follows normal collection DDL and WAL replication.
Provisioning assets is cluster-local. CDC does not transfer the models.
Upgrade and provision all participants before using either name. Older
binaries cannot serve a schema using an unknown tokenizer. Before rollback,
move traffic back to a compatible schema. Rebuild text and BM25 data when
changing tokenization. Existing analyzers and their stored data do not need
migration.

## Test plan

Use the resource root and `MILVUS_KIWI_LIBRARY` from the deployment example.
After the usual protobuf bootstrap, run the following from the Milvus root.

```sh
export MILVUS_TEST_MORPHOLOGY_ROOT="$DICT_ROOT"
export SUDACHI_TEST_DICT_DIR="$DICT_ROOT/sudachi/20261015"
export MILVUS_KIWI_TEST_MODEL="$DICT_ROOT/kiwi/0.26.0"
cd internal/core/thirdparty/tantivy/tantivy-binding
cargo +1.89 test --locked --lib -- --include-ignored --test-threads=1 sudachi_tokenizer kiwi_tokenizer morphology_tests
cargo +1.89 test --locked --lib --no-default-features --features analyzer-offline -- --include-ignored --test-threads=1 sudachi_tokenizer kiwi_tokenizer morphology_tests
```

Tests cover strict parameters, missing and corrupt assets, raw and normalized
text, emoji, input expansion, long tokens, failure propagation, cloning,
the native token view, nested language selection and V5/V7 index reopen.
Before release also exercise server-side RunAnalyzer, BM25 insert and search,
text and phrase filters, highlighting, rolling upgrades, failover, and
concurrent throughput and memory on release images.

## Alternatives

Charabia uses Lindera for Japanese and Korean. It does not provide these
morphological backends. A separate design could add script-aware routing,
language hints and non-overlapping dictionary-based splits. The two new
tokenizers work independently of that routing decision.
