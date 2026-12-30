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

The same FileResource workflow also supports the five existing
[Lindera system dictionaries](#lindera-system-dictionaries). A field can
bind to a registered archive so a new node can recover its system data
from Milvus storage.

## Motivation

A dictionary's best segmentation for indexing an entity can differ from the
best one for finding its components. Japanese queries for a verb should find
inflected forms. Korean queries should be able to omit particles without
discarding a meaning-bearing prefix. Existing configurations must continue to
produce the tokens on which their indexes depend.

## Public interfaces

### Step 1. Register the system data once

Use PyMilvus to register only the languages the cluster needs. RootCoord
resolves the tokenizer and version to a predefined source, downloads
the archive to Milvus storage and verifies it before registering its name
and ID. Clients do not supply URLs.

```python
from pymilvus import DataType, MilvusClient

client = MilvusClient(uri="http://localhost:19530")
client.add_file_resource(name="ja_core", path="sudachi:20261015", timeout=360)
client.add_file_resource(name="ko_base", path="kiwi:0.26.0", timeout=360)
```

Alternatively, register a file already present in the FileResource source
directory. On local storage this is a path on the Milvus server. On object
storage use the complete permitted key. Retain the source for future
recovery. The filename must match a shipped or operator-configured archive.

```python
# Local storage, relative to common.fileResource.allowedPath
client.add_file_resource(name="ja_local", path="sudachidict_core-20261015-py3-none-any.whl")
```

### Step 2. Load the registered resources by name

Pass the registered name in `system_resource`. The tokenizer supplies the
pinned archive filename. An explicit `file_name` must match that filename.
Preview the tokens and reuse the same configuration in the schema.

```python
ja = {"tokenizer": {
    "type": "sudachi",
    "system_resource": {"type": "remote", "resource_name": "ja_core"},
}}
ko = {"tokenizer": {
    "type": "kiwi",
    "system_resource": {"type": "remote", "resource_name": "ko_base"},
}}
print(client.run_analyzer("関西国際空港を歩いた。", ja, timeout=240))
# 関西 / 国際 / 空港 / 歩く
print(client.run_analyzer("서울에서 사과를 먹었다.", ko, timeout=240))
# 서울 / 사과 / 먹

schema = client.create_schema()
schema.add_field("id", DataType.INT64, is_primary=True)
schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=128)
schema.add_field("title_ja", DataType.VARCHAR, max_length=4096,
                 enable_analyzer=True, analyzer_params=ja, enable_match=True)
schema.add_field("title_ko", DataType.VARCHAR, max_length=4096,
                 enable_analyzer=True, analyzer_params=ko, enable_match=True)
```

Use `enable_match=True` for text and phrase matching. For BM25, use the
analyzed field as the input to a BM25 function with a sparse vector output.
Pass `with_detail=True` to `run_analyzer` to inspect positions and offsets.

A field binds to the FileResource ID during schema validation. Its
`system_resource` can coexist with an independent `user_dictionary`.
Omitting `system_resource` retains the local preinstallation behavior of
`{"tokenizer":"sudachi"}` and `{"tokenizer":"kiwi"}`. Neither form downloads
from the public Internet during analyzer construction or recovery.

### Runtime error policy

Set `function.analyzer.on_error` in `milvus.yaml` for Lindera, Sudachi
and Kiwi. It applies to every analyzer in the process, including existing
index writers and query analyzers. The default `panic` unwraps an analysis
error, preserving Lindera's behavior. A panic can terminate a worker or
abort the process at the native C boundary. To return an empty stream on
runtime tokenization failure, use the following setting.

```yaml
function:
  analyzer:
    on_error: empty
```

Only `panic` and `empty` are supported. The native runtime rejects an
invalid setting at initialization. A rejected refresh keeps the previous
policy. Once a process receives a valid update, existing analyzers read
the new value on their next input. An in-flight value keeps its original
policy across all chunks. Use the same setting on all participating nodes.
The policy lives outside the collection schema. Per-tokenizer `on_error`
parameters are rejected.

With `empty`, a segmentation error, a Lindera tokenizer filter failure,
or a caught Rust panic logs a diagnostic and yields zero tokens for that
entire input. A failure in any chunk discards all earlier tokens and stops
processing that value. A failed query contributes no terms. The failed
field value or array element contributes no terms to the index or BM25,
while the row and other elements remain available. Successful writes may
therefore miss terms until the text is processed again.

Configuration, dictionary loading and model initialization errors still
reject construction. This setting covers runtime tokenization only.
It cannot recover from process aborts or native crashes. The gRPC tokenizer
retains its own `default_tokens` fallback.

### Sudachi options

The tokenizer string `"sudachi"` keeps the original defaults. For text that
combines floor areas and prices, use the same settings for indexing and queries.

```json
{
  "tokenizer": {
    "type": "sudachi",
    "mode": "A",
    "input_normalization": "default",
    "nfkc_exclude": ["㎡", "℃", "℉"],
    "form": "normalized",
    "filter_pos": true,
    "stop_tags": ["接頭辞"],
    "join_numeric": true,
    "normalize_numeric": true,
    "join_katakana": true
  }
}
```

| Option | Default | Effect |
| --- | --- | --- |
| `mode` | `A` | Segmentation granularity. With Core 20261015, 選挙管理委員会 yields 選挙 / 管理 / 委員 / 会 in A, 選挙 / 管理 / 委員会 in B, and one term in C. |
| `input_normalization` | `default` | Use the pinned input plugins, including lowercasing and compatibility folding. `width_only` folds full-width ASCII, ideographic space and half-width Japanese punctuation and kana, including voiced pairs. `none` skips the input plugins. |
| `nfkc_exclude` | `[]` | Protect individual Unicode characters during input folding, including from a multi-character rewrite that would cross one. A nonempty list requires `default` or `width_only`. |
| `form` | `normalized` | Choose the output term. `normalized` applies NFKC and lowercase to Sudachi's normalized form. `surface` emits the input substring. `dictionary` emits the lemma. `reading` emits the pronunciation in katakana with dictionary form as fallback for missing readings. |
| `filter_pos` | `true` | Drop symbols, particles, auxiliary verbs, conjunctions and interjections. |
| `stop_tags` | `[]` | Drop additional POS categories or comma-separated prefixes, such as `名詞,数詞`. Set `filter_pos` to false to use just this list. Unknown prefixes fail validation. |
| `join_numeric` | `true` | Combine adjacent numeric morphemes. Turning this off also disables numeric normalization. |
| `normalize_numeric` | `true` when joining | Emit 100000 for 10万 in normalized output. Set to false to retain 10万 as one term. Explicit true requires joining. |
| `join_katakana` | `true` | Enable Sudachi's grouping of unknown katakana sequences. For example, disabling it splits ミルバス into ミル and バス. |
| `user_dictionary` | absent | A registered Sudachi CSV resource. See [User dictionaries](#user-dictionaries). |

Input folding happens before dictionary lookup. Output normalization happens
after segmentation and never changes the source offsets. Excluding ㎡ keeps
the 2 in its expansion from joining the following price. For example,
`30㎡10万円` yields `30 / m2 / 100000 / 円` with the settings above. An
unconfigured tokenizer retains the original Sudachi behavior. Turning off
input normalization can change word boundaries for half-width katakana.

In surface mode, a single character that expands to several morphemes keeps
its original bytes once. With default POS filtering, 注文⑴明細 yields
注文 / ⑴ / 明細 in surface mode and 注文 / 1 / 明細 in normalized mode.
Whitespace leaves no position gap. In all input modes the adapter maps
U+000C, U+0085, U+1680, U+2028 and U+2029 to spaces of the same UTF-8 width
to preserve original offsets.

### Kiwi options

Use `"kiwi"` for the default Korean morphemes. For searches where a prefix
changes meaning, join just the noun prefix. With this example 비급여 produces
one term instead of 비 and 급여. The outer lowercase filter handles Latin words.

```json
{
  "tokenizer": {
    "type": "kiwi",
    "form": "morpheme",
    "join_affix": ["noun_prefix"],
    "filter_pos": true
  },
  "filter": ["lowercase"]
}
```

| Option | Default | Effect |
| --- | --- | --- |
| `form` | `morpheme` | Emit the analyzed form or select `surface` for source text. Surface mode skips inferred zero-length tokens and emits identical consecutive spans once. Distinct spans can overlap. |
| `filter_pos` | `true` | Skip punctuation and symbols except SL, SH and SN. Leave gaps for particles and endings. |
| `stop_tags` | `[]` | Drop additional exact POS tags, such as `["NNP"]`. |
| `keep_tags` | absent | Use a nonempty allowlist of exact POS tags, such as `["NNG","NNP"]`, instead of the default filter. The keep and stop lists cannot overlap. |
| `match` | all six | Choose any subset of `url`, `email`, `hashtag`, `mention`, `serial`, `emoji`. An empty array disables special pattern matching. |
| `join_affix` | `false` | True joins all supported affixes. An array selects `noun_prefix`, `noun_suffix`, `verb_suffix`, `adj_suffix` or `adv_suffix`. |
| `split_complex` | `false` | Split supported complex morphemes. |
| `saisiot` | `default` | Let Kiwi decide how to treat intervening ㅅ, or choose `split` or `merge`. |
| `z_coda` | `true` | Recognize appended final consonants as separate Z_CODA tokens. |
| `normalize_coda` | `false` | Normalize informal Korean endings followed by repeated consonants. |
| `compatible_jamo` | `false` | Emit compatibility jamo for isolated consonants and vowels. |
| `join_particle_yo` | `false` | Join the polite particle 요 to the preceding ending where supported. |
| `open_ending` | `false` | Allow analysis of unfinished input. |
| `user_dictionary` | absent | Inline noun list or a registered UTF-8 word list. |

Kiwi receives the original string without implicit NFKC. The flags above
map to the [Kiwi 0.26.0 C API](https://github.com/bab2min/Kiwi/blob/v0.26.0/include/kiwi/capi.h).
Each call uses its own analysis options. The model is immutable after creation.
POS matching uses [Kiwi's exact output tags](https://github.com/bab2min/Kiwi/blob/v0.26.0/src/Utils.cpp#L306-L345).
To retain verbs including regular and irregular variants, use
`"keep_tags": ["VV", "VV-R", "VV-I"]`. For example, splitting 도와줬다
can produce 돕 tagged VV-I. An unknown POS tag is an error.

### User dictionaries

Register the file as a Milvus file resource and supply its exact name and
filename. Neither tokenizer accepts a local path, arbitrary URL, native binary
dictionary or dynamic plugin setting. An analyzer references a specific resource
ID in its schema snapshot. Both V5 and V7 text writers forward that
snapshot to the analyzer. Ensure the resource is available before use.

```json
{
  "tokenizer": {
    "type": "sudachi",
    "user_dictionary": {"type": "remote", "resource_name": "products_ja", "file_name": "products.csv"}
  }
}
```

Sudachi compiles the registered UTF-8 CSV against the pinned Core dictionary.
Use the Sudachi lexicon columns and supply the index form as it appears after
input normalization. For example, the following row maps ミルバス東京 to 検索製品.

```csv
ミルバス東京,0,0,-20000,ミルバス東京,名詞,普通名詞,一般,*,*,*,ミルバストウキョウ,検索製品,*,A,*,*,*,*
```

Indexed entries require valid connection IDs. A/B splits must cover the
entire index form on UTF-8 character boundaries and require matching headword
and index form. Sudachi's automatic cost calculation uses the base dictionary.
Set the cost explicitly when changing input rules.

Kiwi accepts `{"tokenizer":{"type":"kiwi","user_dictionary":["벡터검색엔진"]}}`
or the same registered resource object with a `.txt` or `.tsv` filename. Each
line contains a term followed by an optional tab-separated POS (NNP or NNG)
and optional finite score. An inline string or a line containing just the
term defaults to NNP with score 0. Reject duplicate term/POS pairs, empty
lines, terms over 255 UTF-8 bytes, more than 65,536 entries or over 4 MiB.

A process shares verified Core bytes among Japanese analyzers. Kiwi builds a
separate model for each distinct active user vocabulary. Tokenizer clones
share their dictionary or model. Each backend caches by vocabulary content,
keeps one recent custom build warm and reuses other builds while in use.
The first compilation of a new vocabulary can consume substantial CPU and
memory. Resolve the registered resource and check its contents on each
analyzer construction, including cache hits.

## Design details

1. The binding validates the options and loads the pinned system resources
   when building an analyzer. An analyzer clone shares the immutable model.
   User dictionaries use the file-resource cache. Failed builds are never cached.
2. Sudachi uses the embedded configuration and a verified owned dictionary
   snapshot. Kiwi loads the versioned C API from the standard image path or
   an absolute path set by the operator. Keep the library at a trusted location.
   The wrapper owns the library, model and per-call results, checks the runtime
   version, and translates UTF-16 offsets to UTF-8 byte boundaries. Interior
   NULs are separators for Kiwi. Overlapping offsets and elided, zero-width
   morphemes can occur. A position is independent of a byte offset.
3. Both tokenizers emit unit position lengths. Filtered particles and other
   linguistic tokens leave position gaps. Dropped punctuation and spaces do
   not. Input normalization expansions may share a source span. An outer
   mapping char filter remaps offsets to the original string once.

   Sudachi, Kiwi and Lindera share the same packing rule for long input.
   Sudachi accepts up to 32,768 Unicode scalar values and 49,149 UTF-8 bytes
   per chunk. Kiwi and Lindera use 65,530 UTF-8 bytes. Values within budget
   pass through unchanged. For longer input, split after `。`, `、`, `！`, `？`
   or Unicode whitespace and pack as many consecutive units as fit. Keep
   every delimiter. Only a unit that exceeds the limit on its own needs a
   hard cut at a UTF-8 character boundary. Its remainder can share the next
   chunk with following units. This uses borrowed slices of the input.

   Lindera applies its existing `sentence_split_chars` first, then packs
   each overlong sentence. With an empty list, packing applies to the whole
   value. When Sudachi reports that input rewriting exceeded its internal
   limit, halve the character budget and retry the prefix using the same
   packing rule. A failed attempt contributes no tokens. Continue at the
   first unconsumed byte after a successful retry.
4. V5 and V7 use the same per-value token stream. All three tokenizers finish
   analysis before exposing tokens. They append tokens in order with byte
   offsets relative to the original value. Chunk boundaries add no position
   gap. Hard cuts can still split a word into separate terms. A failure in
   any chunk follows the [runtime error policy](#runtime-error-policy) for
   the entire value.
   The writer stores no tokenizer error state across threads. Storage and
   index commit errors still propagate.
5. The gRPC tokenizer retains its existing fallback. An RPC failure emits
   the configured `default_tokens` or an empty stream if none were supplied.
   A successful RPC returning zero tokens leaves the stream empty.
6. Individual terms can be skipped when their boundaries are known.
   A successfully analyzed term can exceed 65,530 UTF-8 bytes after
   normalization. The postings writer skips that term, retains the row and
   preserves the positions of subsequent terms in the same value. This limit
   applies only to the text index. The analyzer can still emit the term.
7. Unknown options are invalid arguments. Missing or incompatible system
   resources are deployment errors. No fallback to a different linguistic
   analyzer is allowed when resources fail to initialize.

## Deployment and compatibility

The source pins [Sudachi.rs v0.7.0](https://github.com/WorksApplications/sudachi.rs/tree/v0.7.0).

### Resource registration and recovery

Only `AddFileResource` interprets version selectors. The syntax is
`sudachi:<version>`, `kiwi:<version>` or `lindera:<dict_kind>:<version>`.
The earlier `builtin://sudachi/20261015` form and its Kiwi and Lindera
equivalents remain supported. An unknown version fails before any download.
The following versions are available without extra configuration.

| Registration path | Source | Filename in storage |
| --- | --- | --- |
| `sudachi:20261015` | [SudachiDict Core](https://pypi.org/project/SudachiDict-core/20261015/#files) | `sudachidict_core-20261015-py3-none-any.whl` |
| `kiwi:0.26.0` | [Kiwi CoNGram base](https://github.com/bab2min/Kiwi/releases/tag/v0.26.0) | `kiwi_model_v0.26.0_base.tgz` |

Registration stores the archive in the `builtin/` subdirectory of the
configured FileResource source root. With object storage this is a shared
object key. With local storage, keep the source directory on persistent
storage accessible to all participating processes. The configured
`common.fileResource.maxFileSize` must accommodate the selected archive.
The largest of the seven shipped archives is UniDic at 140,515,741 bytes.
Registration checks length and SHA-256 outside the cluster DDL lock and
persists the actual storage path. Repeat the same registration to retry
a failed download or restore a missing source while keeping the same ID.
An existing invalid source must be repaired or moved aside by the operator.
Removing a registration leaves the source archive available for reuse.

The normal FileResource distribution path copies the archive to each
consumer's ID-scoped cache. Nodes verify the archive before extracting
the pinned data files and publish the verified directory by atomic rename.
A cache miss on a replacement node requires access to Milvus storage only.
Admission or loading fails if the resource cannot be resolved. No fallback
to local preinstalled data occurs for an explicit reference.

For growing text indexes, StreamingNode initializes each match-enabled field's
analyzer when preparing the write schema, even if the collection has no
segments. Snapshot recovery and partition expansion also prepare the historical
schemas of the selected segments. Each schema owns its native analyzers and
holds references to any FileResources they use.

Each growing segment keeps its allocation schema. At `CreateSegment` or the
first insert, the writer clones its field's prepared analyzer and opens its
own index. An ALTER cannot change the analyzer of an existing field in an
older segment. Read schemas prepare their own analyzers so an older segment
can add a text index for a new field on first access.

For a live ALTER, the runtime applies earlier events and barriers, then
initializes the new analyzers outside the dispatcher and application locks.
A construction failure leaves the old write schema and watermark in place.
The channel retries preparation in WAL order until it succeeds or the runtime
closes. The dispatcher installs the schema and its analyzers together.
The prototypes and local resource bindings stay on the node.

### Lindera system dictionaries

Lindera accepts the same `system_resource` reference. Pick the registration
path that matches `dict_kind`. The original archives are available from
[lindera.dev](https://lindera.dev/).

| `dict_kind` | Registration path | Filename in storage |
| --- | --- | --- |
| `ipadic` | `lindera:ipadic:2.7.0-20070801` | `mecab-ipadic-2.7.0-20070801.tar.gz` |
| `ipadic-neologd` | `lindera:ipadic-neologd:0.0.7-20200820` | `mecab-ipadic-neologd-0.0.7-20200820.tar.gz` |
| `unidic` | `lindera:unidic:2.1.2` | `unidic-mecab-2.1.2.tar.gz` |
| `ko-dic` | `lindera:ko-dic:2.1.1-20180720` | `mecab-ko-dic-2.1.1-20180720.tar.gz` |
| `cc-cedict` | `lindera:cc-cedict:0.1.0-20200409` | `CC-CEDICT-MeCab-0.1.0-20200409.tar.gz` |

```python
client.add_file_resource(
    name="ja_ipadic", path="lindera:ipadic:2.7.0-20070801", timeout=360
)
ja = {"tokenizer": {
    "type": "lindera",
    "dict_kind": "ipadic",
    "system_resource": {"type": "remote", "resource_name": "ja_ipadic"},
}}
client.run_analyzer("東京大学", ja, timeout=360)
```

Use the same `ja` object as the field's `analyzer_params`. An optional
`user_dict` can reference a separate registered CSV. Validation records
both resource IDs. A missing or mismatched system archive fails validation
even if the binary embeds a dictionary of the selected kind.

Each archive contains dictionary sources. On a cold cache, the consuming
node verifies the archive, builds the dictionary locally and loads it before
publishing the cache directory. Allow temporary disk space for the expanded
sources and built dictionary, and extra time for this first load. Subsequent
loads reuse the result until the resource cache is evicted. When reloading
from disk, the node checks the compiled files against the digest saved at
build time. If verification fails, clear the damaged local cache before
retrying. A replacement node can rebuild from Milvus storage with public
network access disabled.

Omitting `system_resource` keeps Lindera's existing dictionary selection,
including embedded dictionaries, local installations and downloads where
enabled. Registering an archive alone does not change existing collections.

### Add a compatible dictionary version

Milvus ships the seven selectors above. To add another compatible archive,
configure `function.analyzer.dictionary_versions` on all participating nodes.
The following example adds [SudachiDict Small 20261015](https://pypi.org/project/SudachiDict-small/20261015/).
The filename, size and SHA-256 refer to the original compressed wheel.

```yaml
function:
  analyzer:
    dictionary_versions:
      - kind: sudachi
        version: "small-20261015"
        filename: sudachidict_small-20261015-py3-none-any.whl
        size: 42482871
        sha256: 37e4b4c15e483d84dcdfe8fb05545c9dd8fcab806fd2146eaa8c2e804b31d403
        urls:
          - https://files.pythonhosted.org/packages/a7/e3/b6e1c3869ed6278cdae6bb237b886bac92531a9081d0877e08ebaa2423d4/sudachidict_small-20261015-py3-none-any.whl
```

```python
client.add_file_resource(name="ja_small", path="sudachi:small-20261015", timeout=360)
client.run_analyzer("東京大学", {"tokenizer": {
    "type": "sudachi",
    "system_resource": {"type": "remote", "resource_name": "ja_small"},
}})
```

Add one list entry per release. Set `kind` to `sudachi`, `kiwi` or a Lindera
dictionary such as `lindera:ipadic`. Quote the `version` value. Versions such as
`0.2.10` and `0.21.0` stay distinct. Pass `<kind>:<version>` to
`add_file_resource`.

Updating the list replaces all custom entries. Keep existing definitions
while schemas depend on them. Each release needs a unique filename. A change
to the system dictionary can change tokenization and requires rebuilding
affected text indexes and BM25 vectors.

RootCoord tries the configured URLs in order. All mirrors share the
`common.fileResource.downloadTimeout` budget for one preparation (default
`5m`). A shorter client deadline ends that caller's wait. If no mirror
succeeds and at least one failure was transient, such as HTTP 503, Milvus
marks the error as retryable. A checksum mismatch alone is non-retryable.

Use HTTPS when available. For an additional release, an operator can
explicitly configure an HTTP mirror. The same size and SHA-256 checks apply.
Without a URL, provision the archive in storage first. A caller can only
select a predefined release or register a file in the permitted storage
location.

Check compatibility before adding a release. Sudachi.rs 0.7 requires the [V1 dictionary format](https://github.com/WorksApplications/sudachi.rs/blob/5de0410b6edfd428fc510cc9763440772e9619d5/docs/migration_guide.md).
Use a Small, Core or Full wheel with a V1 system dictionary and the same
license layout. The 20260723 Core wheel contains the old format.
Kiwi expects the CoNGram base model files under
`models/cong/base` and the installed Kiwi 0.26.0 library ABI. Lindera uses
the selected dictionary builder and expects a source directory named after
the archive without `.tar.gz`. A format or library ABI change can require
a software upgrade. A dictionary registration never installs native code.

### Packaging and mirrors

On Linux, `make install` stages the library and `libkiwi.NOTICE` in `lib/`.
Standard images use `/milvus/lib/libkiwi.so.0.26.0`. For offline builds,
set `MILVUS_KIWI_ARCHIVES_DIR` to the directory with the five pinned source
archives. This step does not download a model.

For native packages, set `MILVUS_KIWI_LIBRARY` in the service environment.
DEB packages built from the standard image copy the library to
`/usr/lib/milvus/libkiwi.so.0.26.0`. RPM users can install the library
with `scripts/prepare_kiwi.sh --library-only /opt/milvus/kiwi` and point
the variable to `/opt/milvus/kiwi/libkiwi.so.0.26.0`.

To mirror the shipped releases, configure the relevant HTTPS lists in
`milvus.yaml`. Use the exact published archives, including their original
compression. Each setting
accepts a YAML list or comma-separated URLs. An empty list uses the official
source. A nonempty list replaces it, in the order given.

```yaml
function:
  analyzer:
    sudachi:
      download_urls:
        - https://mirror.example/sudachidict_core-20261015-py3-none-any.whl
    kiwi:
      download_urls:
        - https://mirror.example/kiwi_model_v0.26.0_base.tgz
    lindera:
      download_urls:
        ipadic:
          - https://mirror.example/mecab-ipadic-2.7.0-20070801.tar.gz
```

Lindera shares its existing `function.analyzer.lindera.download_urls.<dict_kind>`
settings with the registration service. Set each dictionary's list separately.

### Offline and custom installations

For an air-gapped cluster, put the exact archive under the permitted
FileResource source directory and register that path using the normal
`add_file_resource` API. Keep the filename shown above. Alternatively,
pre-stage it at the exact `builtin/` location before registering the
versioned identifier. The native `analyzer-offline` build can unpack the
registered archives. It does not control outbound HTTP from RootCoord.

For deployments that use the shorthand tokenizers, preinstall data under
`function.analyzer.local_resource_path` (default `localStorage.path/analyzer`)
on every participating node. For a custom Linux installation with an explicit
root, run the relevant commands below before startup.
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

The pinned system archives have their own byte limits and digests.
The `function.analyzer.max_dict_size` limit still applies to user dictionaries.
The current logical names must retain their dictionary and ABI semantics.
An incompatible upgrade requires new versioned semantics and reindexing.
The analyzer JSON follows normal collection DDL and WAL replication.
Provisioning assets is cluster-local. CDC does not transfer the models.
Upgrade and provision all participants before using either name. Older
binaries cannot serve a schema using an unknown tokenizer. Before rollback,
move traffic back to a compatible schema.

The packing rule also applies to existing fields after upgrade. Long
values can produce different terms near a changed cut. Compare affected
values before mixing writes and queries across versions. Regenerate BM25
vectors and rebuild text indexes if their tokenization changes.

## Test plan

Use the resource root and `MILVUS_KIWI_LIBRARY` from the deployment example.
After the usual protobuf bootstrap, run the following from the Milvus root.

```sh
export MILVUS_TEST_MORPHOLOGY_ROOT="$DICT_ROOT"
export SUDACHI_TEST_DICT_DIR="$DICT_ROOT/sudachi/20261015"
export MILVUS_KIWI_TEST_MODEL="$DICT_ROOT/kiwi/0.26.0"
# This directory must contain the prebuilt lindera/lindera-ipadic dictionary.
export MILVUS_TEST_LINDERA_ROOT="$DICT_ROOT"
cd internal/core/thirdparty/tantivy/tantivy-binding
cargo +1.89 test --locked --lib -- --include-ignored --test-threads=1 --skip configured_sudachi_versions_coexist chunks::tests lindera_chunks_preserve_offsets sudachi kiwi morphology_tests grpc_failures nested_tokenizer_failure lindera_on_error analyzer_on_error
cargo +1.89 test --locked --lib --no-default-features --features analyzer-offline -- --include-ignored --test-threads=1 --skip configured_sudachi_versions_coexist chunks::tests lindera_chunks_preserve_offsets sudachi kiwi morphology_tests nested_tokenizer_failure lindera_on_error analyzer_on_error
```

Set `MILVUS_TEST_ASSET_ARCHIVES` to a directory containing the original
archives with the filenames listed above. The first two commands use the
Sudachi and Kiwi archives. The next two use the five Lindera archives.
The `configured_sudachi_versions_coexist` test additionally needs the
Small wheel shown above. Run the tests serially with networking disabled.

```sh
cargo +1.89 test --locked --lib system_resource_native_pipeline -- --ignored --test-threads=1
cargo +1.89 test --locked --lib --no-default-features --features analyzer-offline system_resource_native_pipeline -- --ignored --test-threads=1
cargo +1.89 test --locked --lib morphology_assets::lindera::tests::registered_ -- --ignored --test-threads=1
cargo +1.89 test --locked --lib --no-default-features --features analyzer-offline morphology_assets::lindera::tests::registered_ -- --ignored --test-threads=1
cargo +1.89 test --locked --lib configured_sudachi_versions_coexist -- --ignored --test-threads=1
```

The tests exercise missing and invalid archives, first extraction, cache
hits, resource replacement, and index reopens for V5 and V7. Ordinary
`morphology_assets` unit tests need no external data or network.

Tests cover strict parameters, registered vocabulary isolation, unit exclusions,
affix grouping, missing and corrupt assets, raw and normalized
text, emoji, input expansion, chunk packing, cross-chunk phrase matches,
long tokens, Sudachi length retries,
default panics in Rust, whole-value fallback on chunk failures, continued
writes with `function.analyzer.on_error` set to `empty`, policy refresh on
existing analyzers and clones, the native token view, nested
language selection and V5/V7 index reopen with registered dictionaries.
Before release also exercise server-side RunAnalyzer, BM25 insert and search,
text and phrase filters, highlighting, rolling upgrades, failover, and
concurrent throughput and memory on release images.

## Alternatives

Charabia uses Lindera for Japanese and Korean. It does not provide these
morphological backends. A separate design could add script-aware routing,
language hints and non-overlapping dictionary-based splits. The two new
tokenizers work independently of that routing decision.
