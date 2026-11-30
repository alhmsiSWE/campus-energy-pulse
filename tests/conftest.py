import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from cep.config import Dataset  # noqa: E402
from cep.generator import write_demo, write_sample  # noqa: E402


@pytest.fixture(scope="session")
def sample(tmp_path_factory):
    return Dataset.load(write_sample(tmp_path_factory.mktemp("data") / "sample"))


@pytest.fixture(scope="session")
def demo(tmp_path_factory):
    return Dataset.load(write_demo(tmp_path_factory.mktemp("data") / "demo"))
