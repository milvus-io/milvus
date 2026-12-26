#!/usr/bin/env python3
# Licensed to the LF AI & Data foundation under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Run clang-tidy on Milvus first-party C++ sources (internal/core/src/).

Sanitizes compile_commands.json (filters to first-party non-protobuf C++ files,
strips ccache/PCH/-Werror flags) and invokes run-clang-tidy in parallel on
either the full source tree or the incremental set of changed files (expanding
changed headers to the .cpp translation units that include them).
"""

import argparse
import json
import os
import platform
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Set, Tuple

CI_LLVM_MAJOR = 21
CPP_SOURCE_EXTS = (".cpp", ".cc", ".cxx")
CPP_HEADER_EXTS = (".h", ".hpp", ".hh", ".hxx")
FULL_SCAN_TRIGGERS = {
    ".clang-tidy",
    "scripts/run_clang_tidy_ci.py",
    ".github/workflows/clang-tidy.yml",
}
INCLUDE_RE = re.compile(r'^\s*#\s*include\s*"([^"]+)"')


def is_first_party_src(rel_path: str) -> bool:
    norm = rel_path.replace("\\", "/")
    return norm.startswith("internal/core/src/") and not norm.startswith(
        "internal/core/src/pb/"
    )


def sanitize_args(args: List[str]) -> List[str]:
    """Strip cmake -E env, ccache, PCH, and -Werror flags for clang-tidy."""
    i = 0
    # Strip leading `cmake -E env KEY=VAL ...`
    if (
        len(args) >= 4
        and os.path.basename(args[0]) == "cmake"
        and args[1] == "-E"
        and args[2] == "env"
    ):
        i = 3
        while i < len(args) and "=" in args[i] and not args[i].startswith("-"):
            i += 1
    # Strip ccache launcher
    if i < len(args) and os.path.basename(args[i]) == "ccache":
        i += 1

    cleaned: List[str] = []
    n = len(args)
    while i < n:
        tok = args[i]
        # Strip `-Xclang -include-pch -Xclang <file>` and `-Xclang -include -Xclang <cmake_pch.hxx>`
        if (
            tok == "-Xclang"
            and i + 3 < n
            and args[i + 1] in ("-include-pch", "-include")
            and args[i + 2] == "-Xclang"
            and (
                args[i + 1] == "-include-pch"
                or "cmake_pch.hxx" in args[i + 3]
            )
        ):
            i += 4
            continue
        if tok in ("-include-pch", "-include") and i + 1 < n:
            if tok == "-include-pch" or "cmake_pch.hxx" in args[i + 1]:
                i += 2
                continue
        if tok == "-Winvalid-pch":
            i += 1
            continue
        if tok == "-Werror" or tok.startswith("-Werror="):
            i += 1
            continue
        cleaned.append(tok)
        i += 1
    return cleaned


def build_sanitized_db(
    compile_commands_path: Path, output_db_dir: Path, repo_root: Path
) -> Dict[str, str]:
    """Write sanitized compile_commands.json and return {repo_rel_path: abs_path}."""
    with compile_commands_path.open("r", encoding="utf-8") as f:
        entries = json.load(f)

    sanitized = []
    rel_to_abs: Dict[str, str] = {}
    root_resolved = repo_root.resolve()

    for entry in entries:
        raw_file = entry.get("file", "")
        if not raw_file:
            continue
        file_path = Path(raw_file)
        if not file_path.is_absolute():
            file_path = Path(entry.get("directory", str(root_resolved))) / file_path
        abs_path = str(file_path.resolve())
        try:
            rel_path = file_path.resolve().relative_to(root_resolved).as_posix()
        except ValueError:
            continue

        if not is_first_party_src(rel_path):
            continue
        if not rel_path.endswith(CPP_SOURCE_EXTS):
            continue

        if "arguments" in entry:
            args = sanitize_args(list(entry["arguments"]))
        elif "command" in entry:
            args = sanitize_args(shlex.split(entry["command"]))
        else:
            continue

        sanitized.append(
            {
                "directory": entry["directory"],
                "file": abs_path,
                "arguments": args,
            }
        )
        rel_to_abs[rel_path] = abs_path

    output_db_dir.mkdir(parents=True, exist_ok=True)
    out_file = output_db_dir / "compile_commands.json"
    with out_file.open("w", encoding="utf-8") as f:
        json.dump(sanitized, f, indent=2)

    return rel_to_abs


def expand_changed_headers(
    changed_headers: Set[str],
    all_cpp_rel_paths: Iterable[str],
    repo_root: Path,
) -> Set[str]:
    """Find first-party .cpp files that include (directly or via headers) any changed header."""
    if not changed_headers:
        return set()

    src_root = repo_root / "internal" / "core" / "src"
    # Build reverse include graph for first-party headers & sources.
    # Key: repo-relative header path (e.g., "internal/core/src/common/Json.h")
    # Value: set of files (repo-relative) that include it.
    reverse_deps: Dict[str, Set[str]] = {}

    def scan_file(rel_path: str) -> None:
        full_path = repo_root / rel_path
        if not full_path.is_file():
            return
        cur_dir_rel = Path(rel_path).parent.as_posix()
        try:
            text = full_path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            return
        for line in text.splitlines():
            m = INCLUDE_RE.match(line)
            if not m:
                continue
            inc = m.group(1).replace("\\", "/")
            # Direct path relative to internal/core/src/
            target_rel = f"internal/core/src/{inc}"
            if not (repo_root / target_rel).is_file():
                # Same-directory relative include
                candidate = Path(cur_dir_rel, inc).as_posix()
                if (repo_root / candidate).is_file():
                    target_rel = candidate
                else:
                    continue
            reverse_deps.setdefault(target_rel, set()).add(rel_path)

    # Scan all first-party headers and candidate .cpp files
    for p in src_root.rglob("*"):
        if not p.is_file():
            continue
        rel = p.relative_to(repo_root).as_posix()
        if not is_first_party_src(rel):
            continue
        if rel.endswith(CPP_HEADER_EXTS) or rel.endswith(CPP_SOURCE_EXTS):
            scan_file(rel)

    # BFS from changed headers through reverse include edges to reach .cpp files
    visited: Set[str] = set(changed_headers)
    queue: List[str] = list(changed_headers)
    all_cpp_set = set(all_cpp_rel_paths)
    matched_cpps: Set[str] = set()

    while queue:
        cur = queue.pop()
        for parent in reverse_deps.get(cur, ()):
            if parent in visited:
                continue
            visited.add(parent)
            if parent in all_cpp_set:
                matched_cpps.add(parent)
            else:
                queue.append(parent)

    return matched_cpps


def detect_clang_tidy_major(binary: str) -> Optional[int]:
    try:
        out = subprocess.check_output(
            [binary, "--version"], stderr=subprocess.STDOUT, text=True
        )
    except (OSError, subprocess.SubprocessError):
        return None
    m = re.search(r"LLVM version (\d+)\.", out)
    return int(m.group(1)) if m else None


def print_install_hint(missing_tool: str) -> None:
    system = platform.system()
    print(f"ERROR: '{missing_tool}' was not found.", file=sys.stderr)
    print("", file=sys.stderr)
    print(
        f"Milvus CI pins LLVM {CI_LLVM_MAJOR} (clang-tidy-{CI_LLVM_MAJOR}). "
        "Install it for your platform:",
        file=sys.stderr,
    )
    if system == "Darwin":
        print("  brew install llvm@21", file=sys.stderr)
    else:
        print(
            "  wget -qO- https://apt.llvm.org/llvm.sh | sudo bash -s 21",
            file=sys.stderr,
        )
        print(
            "  sudo apt-get install -y clang-tidy-21 libomp-21-dev",
            file=sys.stderr,
        )
    print("", file=sys.stderr)
    print(
        "Or point to an existing binary with: "
        "CLANG_TIDY_BIN=/path/to/clang-tidy make tidy-check",
        file=sys.stderr,
    )


def resolve_executable(name_or_path: str) -> Optional[str]:
    if not name_or_path:
        return None
    p = Path(name_or_path)
    if p.is_absolute() or os.sep in name_or_path:
        return str(p) if p.is_file() and os.access(p, os.X_OK) else None
    return shutil.which(name_or_path)


def find_clang_tidy_tools(
    clang_tidy_arg: str,
    run_clang_tidy_arg: str,
    apply_replacements_arg: str,
    need_fix: bool,
) -> Optional[Tuple[str, str, Optional[str], Optional[int]]]:
    # 1. Resolve clang-tidy binary
    clang_tidy_bin: Optional[str] = None
    if clang_tidy_arg and clang_tidy_arg != "auto":
        clang_tidy_bin = resolve_executable(clang_tidy_arg)
        if not clang_tidy_bin:
            print_install_hint(clang_tidy_arg)
            return None
    else:
        candidates = [
            f"clang-tidy-{CI_LLVM_MAJOR}",
            f"/opt/homebrew/opt/llvm@{CI_LLVM_MAJOR}/bin/clang-tidy",
            f"/usr/local/opt/llvm@{CI_LLVM_MAJOR}/bin/clang-tidy",
            f"/usr/lib/llvm-{CI_LLVM_MAJOR}/bin/clang-tidy",
            "clang-tidy",
        ]
        for cand in candidates:
            found = resolve_executable(cand)
            if found:
                clang_tidy_bin = found
                break
        if not clang_tidy_bin:
            print_install_hint(f"clang-tidy-{CI_LLVM_MAJOR}")
            return None

    major = detect_clang_tidy_major(clang_tidy_bin)
    if major is not None and major != CI_LLVM_MAJOR:
        print(
            f"WARNING: Using clang-tidy {major} ({clang_tidy_bin}), while CI "
            f"pins LLVM {CI_LLVM_MAJOR}. Some checks may differ; install LLVM "
            f"{CI_LLVM_MAJOR} to match CI exactly.",
            file=sys.stderr,
            flush=True,
        )

    bin_dir = Path(clang_tidy_bin).parent

    # 2. Resolve run-clang-tidy sibling/script
    def find_companion(explicit_arg: str, base_name: str) -> Optional[str]:
        if explicit_arg and explicit_arg != "auto":
            return resolve_executable(explicit_arg)
        cands = [
            str(bin_dir / base_name),
            str(bin_dir / f"{base_name}-{major}") if major else "",
            f"{base_name}-{major}" if major else "",
            base_name,
        ]
        for cand in cands:
            found = resolve_executable(cand)
            if found:
                return found
        return None

    run_clang_tidy_bin = find_companion(run_clang_tidy_arg, "run-clang-tidy")
    if not run_clang_tidy_bin:
        print_install_hint(
            run_clang_tidy_arg
            if run_clang_tidy_arg != "auto"
            else "run-clang-tidy"
        )
        return None

    apply_bin: Optional[str] = None
    if need_fix:
        apply_bin = find_companion(
            apply_replacements_arg, "clang-apply-replacements"
        )
        if not apply_bin:
            print_install_hint(
                apply_replacements_arg
                if apply_replacements_arg != "auto"
                else "clang-apply-replacements"
            )
            return None

    return clang_tidy_bin, run_clang_tidy_bin, apply_bin, major


def collect_git_diff_files(base_ref: str, repo_root: Path) -> List[str]:
    paths: Set[str] = set()
    # Includes committed changes since base_ref plus staged & unstaged working-tree edits
    res = subprocess.run(
        ["git", "diff", "--name-only", "--diff-filter=ACMR", base_ref],
        cwd=repo_root,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if res.returncode != 0:
        print(
            f"WARNING: 'git diff {base_ref}' failed ({res.stderr.strip()}); "
            "falling back to uncommitted working-tree changes.",
            file=sys.stderr,
        )
        res = subprocess.run(
            ["git", "diff", "--name-only", "--diff-filter=ACMR", "HEAD"],
            cwd=repo_root,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
    for line in res.stdout.splitlines():
        if line.strip():
            paths.add(line.strip())

    # Include untracked C++ files under internal/core/src/
    untracked = subprocess.run(
        [
            "git",
            "ls-files",
            "--others",
            "--exclude-standard",
            "internal/core/src/",
        ],
        cwd=repo_root,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )
    for line in untracked.stdout.splitlines():
        if line.strip():
            paths.add(line.strip())
    return sorted(paths)


def resolve_targets(
    rel_to_abs: Dict[str, str],
    run_all: bool,
    changed_files_path: Optional[Path],
    git_diff_base: Optional[str],
    explicit_files: List[str],
    repo_root: Path,
) -> List[str]:
    if run_all:
        return [rel_to_abs[k] for k in sorted(rel_to_abs)]

    raw_paths: List[str] = []
    if changed_files_path is not None:
        raw_paths.extend(
            line.strip()
            for line in changed_files_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        )
    if git_diff_base is not None:
        raw_paths.extend(collect_git_diff_files(git_diff_base, repo_root))
    raw_paths.extend(explicit_files)

    norm_paths = [p.replace("\\", "/").lstrip("./") for p in raw_paths]
    if not explicit_files and any(p in FULL_SCAN_TRIGGERS for p in norm_paths):
        print(
            "Config/workflow file changed; escalating to full clang-tidy scan.",
            flush=True,
        )
        return [rel_to_abs[k] for k in sorted(rel_to_abs)]

    selected_rel: Set[str] = set()
    changed_headers: Set[str] = set()
    for p in norm_paths:
        if not is_first_party_src(p):
            continue
        if p.endswith(CPP_SOURCE_EXTS) and p in rel_to_abs:
            selected_rel.add(p)
        elif p.endswith(CPP_HEADER_EXTS):
            changed_headers.add(p)

    if changed_headers:
        expanded = expand_changed_headers(
            changed_headers, rel_to_abs.keys(), repo_root
        )
        print(
            f"Expanded {len(changed_headers)} changed header(s) to "
            f"{len(expanded)} translation unit(s).",
            flush=True,
        )
        selected_rel.update(expanded)

    return [rel_to_abs[k] for k in sorted(selected_rel) if k in rel_to_abs]


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run clang-tidy on Milvus internal/core/src/ C++ files."
    )
    parser.add_argument(
        "--compile-commands",
        type=Path,
        default=Path("cmake_build/compile_commands.json"),
        help="Path to CMake-generated compile_commands.json",
    )
    parser.add_argument(
        "--output-db-dir",
        type=Path,
        default=Path("cmake_build/clang_tidy_db"),
        help="Directory for sanitized compile_commands.json",
    )
    parser.add_argument(
        "--clang-tidy-binary",
        default="auto",
        help="Path or name of clang-tidy binary (default: auto-detect LLVM 21 first)",
    )
    parser.add_argument(
        "--run-clang-tidy-binary",
        default="auto",
        help="Path or name of run-clang-tidy script (default: auto-detect)",
    )
    parser.add_argument(
        "--clang-apply-replacements-binary",
        default="auto",
        help="Path or name of clang-apply-replacements binary (used with --fix)",
    )
    parser.add_argument(
        "--jobs",
        "-j",
        type=int,
        default=os.cpu_count() or 4,
        help="Parallel clang-tidy worker count",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        help="Scan all first-party internal/core/src/ C++ files",
    )
    parser.add_argument(
        "--changed-files",
        type=Path,
        default=None,
        help="Path to file listing changed repo-relative file paths",
    )
    parser.add_argument(
        "--git-diff",
        default=None,
        help="Check files changed relative to this git ref (plus working-tree edits)",
    )
    parser.add_argument(
        "--files",
        nargs="*",
        default=[],
        help="Optional explicit repo-relative file paths to check",
    )
    parser.add_argument(
        "--fix",
        action="store_true",
        help="Apply clang-tidy FixIts automatically (via clang-apply-replacements)",
    )
    parser.add_argument(
        "--checks",
        default="",
        help="Optional clang-tidy -checks=... override (e.g. '-*,modernize-use-override')",
    )
    parser.add_argument(
        "--log-file",
        type=Path,
        default=Path("clang-tidy.log"),
        help="Path to write full clang-tidy output",
    )
    parser.add_argument(
        "--extra-arg",
        action="append",
        default=[],
        help="Extra compiler argument forwarded to clang-tidy (-extra-arg=...)",
    )
    args = parser.parse_args()

    tools = find_clang_tidy_tools(
        args.clang_tidy_binary,
        args.run_clang_tidy_binary,
        args.clang_apply_replacements_binary,
        args.fix,
    )
    if tools is None:
        return 127
    clang_tidy_bin, run_clang_tidy_bin, apply_bin, major = tools
    print(f"Using clang-tidy: {clang_tidy_bin}", flush=True)

    repo_root = Path.cwd().resolve()
    if not args.compile_commands.is_file():
        print(
            f"ERROR: compile_commands.json not found at {args.compile_commands}.\n"
            "Generate it first with 'make build-cpp' (with USE_UNITY_BUILD=OFF), "
            "or run CMake configure with -DCMAKE_EXPORT_COMPILE_COMMANDS=ON.",
            file=sys.stderr,
        )
        return 2

    rel_to_abs = build_sanitized_db(
        args.compile_commands, args.output_db_dir, repo_root
    )
    print(
        f"Prepared sanitized compile database with {len(rel_to_abs)} "
        f"first-party translation units.",
        flush=True,
    )

    targets = resolve_targets(
        rel_to_abs,
        args.all,
        args.changed_files,
        args.git_diff,
        args.files,
        repo_root,
    )
    if not targets:
        print("No matching first-party C++ translation units to check.", flush=True)
        args.log_file.write_text("No files checked.\n", encoding="utf-8")
        return 0

    mode_desc = "fix" if args.fix else "check"
    print(
        f"Running clang-tidy ({mode_desc}) on {len(targets)} translation unit(s) "
        f"with -j {args.jobs}...",
        flush=True,
    )

    extra_args = list(args.extra_arg)
    # On Linux, clang-tidy from apt.llvm.org may need LLVM's omp.h include path
    if platform.system() == "Linux" and major is not None and not any(
        "omp" in a or f"llvm-{major}" in a for a in extra_args
    ):
        llvm_root = Path(f"/usr/lib/llvm-{major}")
        if llvm_root.is_dir():
            for omp_h in llvm_root.rglob("omp.h"):
                extra_args.append(f"-isystem{omp_h.parent}")
                break

    extra_flags = ["-extra-arg=-Wno-unknown-warning-option"] + [
        f"-extra-arg={arg}" for arg in extra_args
    ]
    base_cmd = [
        run_clang_tidy_bin,
        f"-clang-tidy-binary={clang_tidy_bin}",
        "-p",
        str(args.output_db_dir.resolve()),
        "-j",
        str(args.jobs),
        "-quiet",
    ]
    if args.fix:
        assert apply_bin is not None
        base_cmd.extend(
            [
                "-fix",
                f"-clang-apply-replacements-binary={apply_bin}",
            ]
        )
    if args.checks:
        base_cmd.append(f"-checks={args.checks}")
    base_cmd.extend(extra_flags)

    # Note: run-clang-tidy treats positional arguments as regexes; when running
    # on all files, passing no regexes avoids huge argv and checks every entry
    # in the sanitized compile_commands.json directly.
    if len(targets) == len(rel_to_abs):
        cmd = base_cmd
    else:
        cmd = base_cmd + [re.escape(t) + "$" for t in targets]

    with args.log_file.open("w", encoding="utf-8") as log_f:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        assert proc.stdout is not None
        diag_lines: List[str] = []
        for line in proc.stdout:
            log_f.write(line)
            if ": error:" in line or ": warning:" in line:
                diag_lines.append(line.rstrip("\n"))
                print(line, end="", flush=True)
        ret = proc.wait()

    print(
        f"clang-tidy finished with exit code {ret} "
        f"({len(diag_lines)} diagnostic line(s)); full log: {args.log_file}",
        flush=True,
    )
    if args.fix:
        print(
            "Reminder: run 'make cppcheck' (clang-format) to normalize "
            "formatting after applying FixIts.",
            flush=True,
        )
    return ret


if __name__ == "__main__":
    raise SystemExit(main())
