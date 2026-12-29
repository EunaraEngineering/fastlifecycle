"""Tests for the package's public metadata."""

import subprocess
import sys

from fastlifecycle import __version__


def test_version_is_exposed() -> None:
    """Expose a package version as part of the public API."""
    assert __version__ == "0.1.0"


def test_importing_core_does_not_load_sqlite() -> None:
    subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; import fastlifecycle; "
            "import fastlifecycle.execution.jobs; "
            "assert 'fastlifecycle.persistence.sqlite' not in sys.modules; "
            "assert 'sqlite3' not in sys.modules",
        ],
        check=True,
    )


def test_mypy_plugin_imports_in_a_fresh_process() -> None:
    subprocess.run(
        [
            sys.executable,
            "-c",
            "from fastlifecycle.mypy_plugin import plugin; "
            "from mypy.plugin import Plugin; "
            "assert issubclass(plugin('test'), Plugin)",
        ],
        check=True,
    )
