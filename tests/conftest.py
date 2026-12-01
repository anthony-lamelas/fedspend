"""Shared pytest fixtures.

`spark` is a session-scoped local SparkSession for transformation tests in clean/, gold/ and ml/.
It is created lazily, so tests that don't use it never need Java.
"""
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def fixtures_dir() -> Path:
    return FIXTURES


@pytest.fixture(scope="module")
def fixtures_dir_module() -> Path:
    """Same as fixtures_dir, for module-scoped fixtures (e.g. building silver once per test file)."""
    return FIXTURES


def _java_major_version():
    """Return the major version of the Java that PySpark would use, or None if none is found."""
    java_home = os.environ.get("JAVA_HOME")
    java = os.path.join(java_home, "bin", "java") if java_home else shutil.which("java")
    if not java:
        return None
    try:
        out = subprocess.run([java, "-version"], capture_output=True, text=True, timeout=30).stderr
    except (OSError, subprocess.SubprocessError):
        return None
    m = re.search(r'version "(\d+)(?:\.(\d+))?', out)
    if not m:
        return None
    major = int(m.group(1))
    return int(m.group(2)) if major == 1 else major  # "1.8" means Java 8


def _windows_without_hadoop_binaries():
    """On Windows, Spark's file access needs winutils.exe + hadoop.dll under HADOOP_HOME."""
    if os.name != "nt":
        return False
    home = os.environ.get("HADOOP_HOME", "")
    return not (home and os.path.exists(os.path.join(home, "bin", "winutils.exe")))


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    major = _java_major_version()
    if major is None or major not in (8, 11, 17, 21):
        pytest.skip(f"Spark tests need Java 8/11/17/21 (found: {major or 'none'}); they run in CI")
    if _windows_without_hadoop_binaries():
        pytest.skip("Spark tests can't access files on Windows without Hadoop's winutils; "
                    "run them in WSL (see tests/README) or rely on CI")
    import sys

    from pyspark.sql import SparkSession

    # Spark's Python workers must use this same interpreter (and its installed packages).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[2]")
        .appName("fedspend-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")  # same as the Glue job
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("spark-warehouse")))
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
