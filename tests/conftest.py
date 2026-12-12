import os
import sys
from pathlib import Path

import pytest

os.environ.setdefault("DUBLINCART_FORMAT", "parquet")   # tests run without the Delta jars
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


@pytest.fixture(scope="session")
def spark():
    from src.dublincart.spark import get_spark
    s = get_spark("tests")
    yield s
    s.stop()
