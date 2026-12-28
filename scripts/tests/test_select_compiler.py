"""Check WITH_COMPILER parsing and the generated compiler toolchain."""

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/select_compiler.sh"


def source_script(with_compiler, path, conan_extra=None):
    """Source select_compiler.sh in a subshell and echo the exported values."""
    cmd = [
        "bash",
        "-c",
        "source \"$1\" || exit $?; "
        "printf 'RC_OK\\nCC=%s\\nCXX=%s\\nCONAN_EXTRA=%s\\n' \"$CC\" \"$CXX\" \"$CONAN_EXTRA\"",
        "bash",
        str(SCRIPT),
    ]
    env = dict(os.environ)
    env["WITH_COMPILER"] = with_compiler
    env["PATH"] = path
    if conan_extra is not None:
        env["CONAN_EXTRA"] = conan_extra
    return subprocess.run(cmd, env=env, capture_output=True, text=True)


class SelectCompilerTests(unittest.TestCase):
    def setUp(self):
        self.bin = Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.bin)

    def fake_compiler(self, name, version):
        """A fake compiler binary that reports a --version matching a major version."""
        path = self.bin / name
        path.write_text(
            "#!/usr/bin/env bash\n"
            'if [[ "$1" == "--version" ]]; then\n'
            f'  echo "fake {name} version {version}.0.0"\n'
            "fi\n"
        )
        path.chmod(0o755)
        return path

    def setup_gcc(self, version):
        for name in ["gcc", "g++", f"gcc-{version}", f"g++-{version}"]:
            self.fake_compiler(name, version)

    def setup_generic_gcc_only(self, version):
        """Generic gcc/g++ at `version`, but no gcc-<version> binaries.

        Lets the generic-name check pass while the versioned binary lookup
        fails, isolating the 'not found on PATH' path.
        """
        for name in ["gcc", "g++"]:
            self.fake_compiler(name, version)

    def setup_clang(self, version):
        for name in ["clang", "clang++", f"clang-{version}", f"clang++-{version}"]:
            self.fake_compiler(name, version)

    def generic_path(self):
        return f"{self.bin}:{os.environ.get('PATH', '')}"

    def test_source_only_guard(self):
        result = subprocess.run(
            ["bash", str(SCRIPT)], capture_output=True, text=True
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("must be sourced", result.stderr)

    def test_noop_without_with_compiler(self):
        result = subprocess.run(
            ["bash", "-c", f"source {SCRIPT}; echo AFTER=$?"],
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0)
        self.assertIn("AFTER=0", result.stdout)

    def test_invalid_toolchain_name(self):
        result = source_script("foo-15", self.generic_path())
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("must be of the form", result.stderr)

    def test_non_numeric_version(self):
        result = source_script("gcc-abc", self.generic_path())
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("version must be numeric", result.stderr)

    def test_missing_versioned_compiler(self):
        # Generic names resolve to v99, but the versioned gcc-99 binary itself
        # is absent: the versioned lookup fails and the build must not proceed
        # with a guessed toolchain. (99 is chosen so no /usr/bin/gcc-99 exists
        # on a build host to shadow the fake PATH.)
        self.setup_generic_gcc_only(99)
        result = source_script("gcc-99", self.generic_path())
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("not found on PATH", result.stderr)

    def test_generic_name_mismatch_ok(self):
        # gcc/g++ on PATH resolve to v12 but the requested version is 15. The
        # conan graph no longer follows the generic name: compiler_executables
        # pins the exact gcc-15/g++-15 binaries, so WITH_COMPILER takes effect
        # even when the system default compiler is different.
        self.setup_gcc(12)
        self.setup_gcc(15)
        result = source_script("gcc-15", self.generic_path())
        self.assertEqual(result.returncode, 0)
        self.assertIn("RC_OK", result.stdout)
        self.assertIn(f"CC={self.bin}/gcc-15", result.stdout)
        self.assertIn(f"CXX={self.bin}/g++-15", result.stdout)

    def test_gcc_ok(self):
        self.setup_gcc(15)
        result = source_script("gcc-15", self.generic_path())
        self.assertEqual(result.returncode, 0)
        self.assertIn("RC_OK", result.stdout)
        self.assertIn(f"CC={self.bin}/gcc-15", result.stdout)
        self.assertIn(f"CXX={self.bin}/g++-15", result.stdout)
        self.assertIn(
            "-s compiler=gcc -s compiler.version=15 -s compiler.libcxx=libstdc++11",
            result.stdout,
        )
        self.assertIn(
            f'compiler_executables={{"c":"{self.bin}/gcc-15","cpp":"{self.bin}/g++-15"}}',
            result.stdout,
        )

    def test_clang_ok(self):
        self.setup_clang(19)
        result = source_script("clang-19", self.generic_path())
        self.assertEqual(result.returncode, 0)
        self.assertIn(f"CC={self.bin}/clang-19", result.stdout)
        self.assertIn(f"CXX={self.bin}/clang++-19", result.stdout)
        self.assertIn(
            "-s compiler=clang -s compiler.version=19 -s compiler.libcxx=libstdc++11",
            result.stdout,
        )
        self.assertIn(
            f'compiler_executables={{"c":"{self.bin}/clang-19","cpp":"{self.bin}/clang++-19"}}',
            result.stdout,
        )

    def test_conan_extra_appended_not_replaced(self):
        self.setup_clang(19)
        result = source_script(
            "clang-19", self.generic_path(), conan_extra="-c tools.build:jobs=2"
        )
        self.assertEqual(result.returncode, 0)
        self.assertIn("appended -s settings", result.stdout)
        self.assertIn(
            "-c tools.build:jobs=2 -s compiler=clang -s compiler.version=19",
            result.stdout,
        )

    def test_conan_extra_default_when_unset(self):
        self.setup_gcc(15)
        result = source_script("gcc-15", self.generic_path())
        self.assertEqual(result.returncode, 0)
        self.assertNotIn("appended", result.stdout)

    def macos_path(self):
        """PATH with fake uname/brew plus the real system tools."""
        return f"{self.bin}:{os.environ.get('PATH', '')}"

    def fake_uname_darwin(self):
        path = self.bin / "uname"
        path.write_text("#!/usr/bin/env bash\nif [[ \"$1\" == \"-s\" ]]; then echo Darwin; fi\n")
        path.chmod(0o755)

    def fake_brew_llvm(self, version):
        """A fake brew that prints a prefix for llvm@<version>."""
        prefix = self.bin / f"llvm@{version}"
        bin_dir = prefix / "bin"
        bin_dir.mkdir(parents=True)
        for name in ["clang", "clang++"]:
            compiler = bin_dir / name
            compiler.write_text(
                "#!/usr/bin/env bash\n"
                'if [[ "$1" == "--version" ]]; then\n'
                f"  echo \"fake {name} version {version}.0.0\"\n"
                "fi\n"
            )
            compiler.chmod(0o755)
        brew = self.bin / "brew"
        brew.write_text(
            "#!/usr/bin/env bash\n"
            f'if [[ "$1" == "--prefix" && "$2" == "llvm@{version}" ]]; then echo "{prefix}"; fi\n'
        )
        brew.chmod(0o755)
        return prefix

    def test_macos_clang_ok(self):
        self.fake_uname_darwin()
        prefix = self.fake_brew_llvm(19)
        result = source_script("clang-19", self.macos_path())
        self.assertEqual(result.returncode, 0)
        self.assertIn("RC_OK", result.stdout)
        self.assertIn(f"CC={prefix}/bin/clang", result.stdout)
        self.assertIn(f"CXX={prefix}/bin/clang++", result.stdout)
        self.assertIn(
            "-s compiler=clang -s compiler.version=19 -s compiler.libcxx=libc++",
            result.stdout,
        )
        self.assertIn(
            f'compiler_executables={{"c":"{prefix}/bin/clang","cpp":"{prefix}/bin/clang++"}}',
            result.stdout,
        )

    def test_macos_clang_missing_llvm(self):
        self.fake_uname_darwin()
        # No fake brew installed: the llvm@19 prefix lookup must fail cleanly.
        result = source_script("clang-19", self.macos_path())
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("requires llvm@19", result.stderr)


if __name__ == "__main__":
    unittest.main()
