# Pinned Avocet common dependency

This directory preserves the historical standalone SDK recipe and patches:

```text
milvus-common/1.0.0-a88c21f-avocet6@milvus/dev#f4c8fd074975b65011c335f344bf989b
```

Current Milvus builds common from source using
`internal/core/thirdparty/milvus-common/CMakeLists.txt` and `avocet-cache.patch`.
It does not select this recipe through `internal/core/conanfile.py`. The host
headers and runtime must come from the same source build; this historical binary
is not a replacement for that runtime.

The upstream archive is pinned by SHA-256 in `conandata.yml`. The seven patches
supply fallible cache reclamation, local output errors, cache metadata accounting,
ready cache pins, per-call admission timeout, asynchronous loading estimates, and
request-owned index search options. Production changes match the common
`avocet-cache-release` work at commit `9619685`.

Keep the recipe, conandata and patch bytes unchanged when reproducing this
revision. Historical entries in conandata are intentionally retained. A change to
these exported files requires a new revision and an intentional update to the
Milvus dependency pin. This README is not part of the exported recipe.

From the Milvus repository root:

```sh
conan export internal/core/thirdparty/avocet/dependencies/milvus-common \
  --version=1.0.0-a88c21f-avocet6 --user=milvus --channel=dev

```

Export must report the revision above. A standalone consumer must explicitly
request this recipe in its own dependency graph and use matching headers and
runtime libraries. The historical verification used GCC 12, Linux x86_64 and
Release. Current Milvus's dependency installation does not rebuild this package.

Use the resulting `conan_toolchain.cmake` and `conanrun.sh` for SDK builds and
runtime checks. See [SDK packaging](../../docs/packaging.md). No upload or remote
publication is performed by these commands.

Verification fetched a fresh upstream archive, applied all seven patches, and
rebuilt common through the pinned Milvus graph. All nine patched production
files matched the common worktree, and all 34 installed headers matched the
previous package. The worktree has three additional admission-timeout tests not
present in this historical recipe; this is not a claim that its entire test tree
is reproduced. Recipe identity and source contents are checked; binary package
revision hashes can differ with build paths and toolchain output.
