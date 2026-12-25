import os
import re
import subprocess
from pathlib import Path

import pytest


def _java_major(java_home: Path) -> int | None:
    try:
        output = subprocess.run(
            [str(java_home / "bin" / "java"), "-version"],
            capture_output=True,
            text=True,
            check=False,
        ).stderr
    except OSError:
        return None
    match = re.search(r'version "(\d+)', output)
    return int(match.group(1)) if match else None


def _select_compatible_java() -> None:
    """Prefer Java 17 for Spark 4 when Homebrew Java 11 is the shell default."""
    configured = Path(os.environ.get("JAVA_HOME", ""))
    if _java_major(configured) and _java_major(configured) >= 17:
        return

    candidates = [
        Path(os.environ.get("JAVA17_HOME", "")),
        Path("/opt/homebrew/opt/openjdk@17"),
        Path("/usr/local/opt/openjdk@17"),
    ]
    for candidate in candidates:
        if _java_major(candidate) and _java_major(candidate) >= 17:
            os.environ["JAVA_HOME"] = str(candidate)
            return


_select_compatible_java()

from pyspark.sql import SparkSession  # noqa: E402


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Small local Spark session shared by the test suite."""
    session = (
        SparkSession.builder.master("local[2]")
        .appName("ecommerce-medallion-pytest")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()
