import shutil
from pathlib import Path

import pytest

from src.data import process_f1_data

FIXTURES_RAW = Path(__file__).parent / "fixtures" / "raw"


@pytest.fixture
def data_dirs(tmp_path, monkeypatch):
    """Copie le jeu reduit dans un dossier temporaire et y redirige le pipeline."""
    raw = tmp_path / "raw"
    processed = tmp_path / "processed"
    shutil.copytree(FIXTURES_RAW, raw)
    monkeypatch.setattr(process_f1_data, "RAW_DATA_DIR", raw)
    monkeypatch.setattr(process_f1_data, "PROCESSED_DATA_DIR", processed)
    return raw, processed
