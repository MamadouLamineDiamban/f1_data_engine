from pathlib import Path

# Chemin racine du projet
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Dossiers de donnees
DATA_DIR = PROJECT_ROOT / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
PROCESSED_DATA_DIR = DATA_DIR / "processed"
AGGREGATED_DATA_DIR = DATA_DIR / "aggregated"
EXTERNAL_DATA_DIR = DATA_DIR / "external"

# Sorties (export Power BI, notebook execute)
EXPORT_DIR = PROJECT_ROOT / "exports"

# Dossier de cache
CACHE_DIR = PROJECT_ROOT / "cache"

# URLs des APIs
JOLPICA_BASE_URL = "https://api.jolpi.ca/ergast/f1"


def ensure_dirs():
    """Cree les dossiers de donnees. A appeler explicitement : l'import ne touche pas au disque."""
    for path in [RAW_DATA_DIR, PROCESSED_DATA_DIR, AGGREGATED_DATA_DIR,
                 EXTERNAL_DATA_DIR, EXPORT_DIR, CACHE_DIR]:
        path.mkdir(parents=True, exist_ok=True)


def enable_fastf1_cache():
    """Active le cache disque de FastF1 (import local : config reste leger)."""
    import fastf1

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    fastf1.Cache.enable_cache(CACHE_DIR)
