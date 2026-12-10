"""Pipeline de bout en bout (process + export) sur le jeu reduit, sans reseau."""
import shutil
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

from src import config, pipeline
from src.data import export_for_powerbi, ingest_pitstops, process_f1_data

FIXTURES_RAW = Path(__file__).parent / "fixtures" / "raw"
ROOT = Path(__file__).parent.parent


@pytest.fixture
def project(tmp_path, monkeypatch):
    """Redirige tous les dossiers de la pipeline vers un projet temporaire."""
    dirs = {
        "RAW_DATA_DIR": tmp_path / "data" / "raw",
        "PROCESSED_DATA_DIR": tmp_path / "data" / "processed",
        "AGGREGATED_DATA_DIR": tmp_path / "data" / "aggregated",
        "EXTERNAL_DATA_DIR": tmp_path / "data" / "external",
        "EXPORT_DIR": tmp_path / "exports",
        "CACHE_DIR": tmp_path / "cache",
    }
    shutil.copytree(FIXTURES_RAW, dirs["RAW_DATA_DIR"])
    for name, path in dirs.items():
        monkeypatch.setattr(config, name, path)
        for module in (process_f1_data, ingest_pitstops, export_for_powerbi):
            if hasattr(module, name):
                monkeypatch.setattr(module, name, path)
    return dirs


def test_pipeline_process_et_export(project):
    pipeline.run(["export", "process"])  # l'ordre demande n'a pas d'importance

    processed = project["PROCESSED_DATA_DIR"]
    for table in ("drivers", "constructors", "circuits", "results", "pitstops"):
        assert (processed / f"{table}.parquet").exists(), table

    pitstops = pd.read_parquet(processed / "pitstops.parquet")
    assert pitstops.loc[pitstops.driverId == "leclerc", "duration_seconds"].item() == pytest.approx(62.312)
    assert pitstops.loc[pitstops.driverId == "perez", "driver_fullname"].item() == "Sergio Pérez"

    master = pd.read_csv(project["EXPORT_DIR"] / "f1_master_dataset.csv")
    results = pd.read_parquet(processed / "results.parquet")
    assert len(master) == len(results)
    assert {"elo_rating", "avg_pit_stop_duration", "constructor_name"} <= set(master.columns)


def test_clean_garde_les_donnees_brutes(project):
    pipeline.run(["process"])
    pipeline.clean()
    assert not project["PROCESSED_DATA_DIR"].exists()
    assert (project["RAW_DATA_DIR"] / "drivers.json").exists()

    pipeline.clean(include_raw=True)
    assert not project["RAW_DATA_DIR"].exists()


def test_etape_inconnue_refusee(project):
    with pytest.raises(ValueError, match="inconnues"):
        pipeline.run(["ingest", "deploy"])
    # Rien n'a ete lance
    assert not project["PROCESSED_DATA_DIR"].exists()


def test_import_de_config_ne_cree_aucun_dossier(tmp_path):
    """Importer config (et les modules qui l'utilisent) ne doit rien ecrire sur le disque."""
    code = (
        "import src.config, src.data.process_f1_data, src.data.export_for_powerbi, "
        "src.data.ingest_pitstops, src.pipeline; "
        "from src.config import DATA_DIR, CACHE_DIR, EXPORT_DIR; "
        "print(DATA_DIR.exists() or CACHE_DIR.exists() or EXPORT_DIR.exists())"
    )
    # Copie du paquet src dans un dossier vierge : la racine du projet y est tmp_path
    shutil.copytree(ROOT / "src", tmp_path / "src")
    out = subprocess.run([sys.executable, "-c", code], cwd=tmp_path,
                         capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "False"
