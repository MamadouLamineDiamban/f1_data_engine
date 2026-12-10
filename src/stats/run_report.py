"""
Execute le notebook d'analyse de reference et enregistre une copie avec ses sorties.

Le notebook versionne (notebooks/f1_statistical_analysis.ipynb) reste sans sorties :
il est regenere par generate_statistical_report.py. La copie executee, lourde
(graphiques Plotly), va dans exports/ qui n'est pas versionne.

Lancement depuis la racine : python -m src.stats.run_report
"""
import nbformat
from nbconvert.preprocessors import ExecutePreprocessor

from src.config import EXPORT_DIR, PROJECT_ROOT
from src.stats.generate_statistical_report import NOTEBOOK_PATH

EXECUTED_NOTEBOOK_PATH = EXPORT_DIR / "f1_statistical_analysis.ipynb"


def run_report(timeout=600):
    """Execute le notebook depuis la racine du projet ; leve CellExecutionError en cas d'echec."""
    with open(NOTEBOOK_PATH, encoding="utf-8") as f:
        nb = nbformat.read(f, as_version=4)

    ep = ExecutePreprocessor(timeout=timeout, kernel_name="python3")
    ep.preprocess(nb, {"metadata": {"path": str(PROJECT_ROOT)}})

    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    with open(EXECUTED_NOTEBOOK_PATH, "w", encoding="utf-8") as f:
        nbformat.write(nb, f)
    print(f"Notebook execute : {EXECUTED_NOTEBOOK_PATH}")
    return EXECUTED_NOTEBOOK_PATH


if __name__ == "__main__":
    run_report()
