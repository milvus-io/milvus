#!/usr/bin/env bash
# Install Works Applications' SudachiDict Core (Apache-2.0) for an operator.
# https://github.com/WorksApplications/SudachiDict
# Usage: scripts/prepare_sudachi.sh DICT_ROOT [LOCAL_WHEEL]
# Copy the same pinned wheel to offline nodes. No Python packages are installed.
set -euo pipefail
python3 - "$@" <<'PY'
import hashlib
from pathlib import Path
import shutil
import sys
import tempfile
import urllib.request
import zipfile

if len(sys.argv) not in (2, 3) or not sys.argv[1]:
    sys.exit("usage: scripts/prepare_sudachi.sh DICT_ROOT [LOCAL_WHEEL]")

# Published at https://pypi.org/project/SudachiDict-core/20261015/#files
url = ("https://files.pythonhosted.org/packages/3d/6a/9dddc36e33ff7f86e394315a77b90d0f41bfd161e011d77a8397662d53e0/"
       "sudachidict_core-20261015-py3-none-any.whl")
wheel_sha = "6d7774b518e64c88a0578975d569590b3dae3b3c834f166486aa611879ee9d98"
dictionary_sha = "e815659f6ad6f6118725103d47d317d660276ff3a15f668f8fc123ec3c4e6646"
dest = Path(sys.argv[1]) / "sudachi" / "20261015"
if dest.exists() or dest.is_symlink():
    sys.exit(f"Refusing to overwrite {dest}")


def verify(path, expected):
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != expected:
        sys.exit(f"SudachiDict Core SHA-256 mismatch for {path.name}")


dest.parent.mkdir(parents=True, exist_ok=True)
with tempfile.TemporaryDirectory(dir=dest.parent) as tmp:
    tmp = Path(tmp)
    wheel = tmp / "dictionary.whl"
    if len(sys.argv) == 3:
        shutil.copyfile(sys.argv[2], wheel)
    else:
        with urllib.request.urlopen(url, timeout=120) as source, wheel.open("xb") as fp:
            shutil.copyfileobj(source, fp)
    verify(wheel, wheel_sha)
    with zipfile.ZipFile(wheel) as archive:
        for name in ("sudachidict_core/resources/system.dic",
                     "sudachidict_core-20261015.dist-info/licenses/LICENSE-2.0.txt"):
            with archive.open(name) as src, (tmp / Path(name).name).open("xb") as dst:
                shutil.copyfileobj(src, dst)
    verify(tmp / "system.dic", dictionary_sha)
    # Publish the dictionary and its license together on the same filesystem.
    ready = tmp / "ready"
    ready.mkdir()
    for name in ("LICENSE-2.0.txt", "system.dic"):
        (tmp / name).rename(ready / name)
    if dest.exists() or dest.is_symlink():
        sys.exit(f"Refusing to overwrite {dest}")
    ready.rename(dest)
print(f"Installed SudachiDict Core 20261015 (Works Applications, Apache-2.0) in {dest}")
PY
