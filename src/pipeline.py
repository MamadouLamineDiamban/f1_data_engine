"""
Point d'entree unique de la pipeline f1_data_engine.

    python -m src.pipeline                      # toutes les etapes
    python -m src.pipeline --steps process,export
    python -m src.pipeline --clean              # repart des donnees brutes deja collectees
    python -m src.pipeline --from-scratch       # efface aussi data/raw et cache/ : tout est retelecharge

Etapes, dans l'ordre :
    ingest   historique Jolpica (resultats, sprints, qualifs, classements, referentiels), arrets -> data/raw
    process  nettoyage, validation pandera, Parquet -> data/processed
    export   jeu consolide pour Power BI (avec Elo) -> exports/f1_master_dataset.csv
    stats    catalogue de statistiques -> exports/stats/*.parquet, stats.json et web/data/stats.js
    report   regenere puis execute le notebook d'analyse -> exports/f1_statistical_analysis.ipynb
"""
import argparse
import shutil

from src import config

STEPS = ("ingest", "process", "export", "stats", "report")


def clean(include_raw=False):
    """Supprime les sorties generees ; avec include_raw, aussi les donnees brutes et le cache FastF1."""
    targets = [config.PROCESSED_DATA_DIR, config.AGGREGATED_DATA_DIR, config.EXPORT_DIR]
    if include_raw:
        targets += [config.RAW_DATA_DIR, config.CACHE_DIR]
    for path in targets:
        if path.exists():
            print(f"Suppression : {path}")
            shutil.rmtree(path)


def step_ingest():
    from src.data.get_historical_data import run_main_ingestion
    from src.data.ingest_pitstops import run_pitstop_ingestion

    run_main_ingestion()
    run_pitstop_ingestion()


def step_process():
    from src.data import process_f1_data as p
    from src.data.ingest_pitstops import load_raw_pitstops, process_pitstops

    p.process_drivers()
    p.process_constructors()
    p.process_circuits()
    p.process_results()
    p.process_driver_standings()
    p.process_constructor_standings()
    p.process_qualifying()
    p.process_sprints()
    # Apres les pilotes : process_pitstops leur emprunte les noms complets
    pitstops = load_raw_pitstops()
    if pitstops:
        process_pitstops(pitstops)
    else:
        print("Aucun arret au stand dans data/raw/pitstops, etape ignoree.")


def step_export():
    from src.data.export_for_powerbi import export_master_dataset

    export_master_dataset()


def step_stats():
    from src.stats.export_stats import run as export_stats

    export_stats()


def step_report():
    from src.stats.generate_statistical_report import generate_f1_statistical_report
    from src.stats.run_report import run_report

    generate_f1_statistical_report()
    run_report()


STEP_FUNCTIONS = {
    "ingest": step_ingest,
    "process": step_process,
    "export": step_export,
    "stats": step_stats,
    "report": step_report,
}


def run(steps=STEPS, clean_outputs=False, from_scratch=False):
    unknown = [s for s in steps if s not in STEP_FUNCTIONS]
    if unknown:
        raise ValueError(f"Etapes inconnues : {', '.join(unknown)}. Choix : {', '.join(STEPS)}")
    if clean_outputs or from_scratch:
        clean(include_raw=from_scratch)
    config.ensure_dirs()
    # Toujours dans l'ordre de la pipeline, quel que soit l'ordre demande
    for name in STEPS:
        if name in steps:
            print(f"\n##### Etape : {name} #####")
            STEP_FUNCTIONS[name]()


def main(argv=None):
    parser = argparse.ArgumentParser(description="Reconstruit la pipeline f1_data_engine.")
    parser.add_argument("--steps", default=",".join(STEPS),
                        help=f"etapes a lancer, separees par des virgules (defaut : {','.join(STEPS)})")
    parser.add_argument("--clean", action="store_true",
                        help="efface data/processed, data/aggregated et exports/ avant de lancer")
    parser.add_argument("--from-scratch", action="store_true",
                        help="efface aussi data/raw et cache/ : toutes les donnees sont retelechargees")
    args = parser.parse_args(argv)
    steps = [s.strip() for s in args.steps.split(",") if s.strip()]
    run(steps, clean_outputs=args.clean, from_scratch=args.from_scratch)


if __name__ == "__main__":
    main()
