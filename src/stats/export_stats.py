"""
Calcule le catalogue de statistiques et l'exporte.

    python -m src.stats.export_stats

Lit data/processed (results, drivers, constructors, circuits, et si presents
driver_standings, constructor_standings, qualifying, sprints, pitstops), puis ecrit :

    exports/stats/<table>.parquet   une table par categorie (voir src/stats/catalog.py)
    exports/stats/stats.json        tout le catalogue en JSON
    web/data/stats.js               le meme contenu pour la page web/stats.html (window.STATS)
"""

import argparse
import json
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

from src import config
from src.stats import catalog

WEB_STATS = config.PROJECT_ROOT / "web" / "data" / "stats.js"

OPTIONAL_TABLES = ["driver_standings", "constructor_standings", "qualifying", "sprints", "pitstops"]


def load_inputs(processed_dir=None):
    processed_dir = Path(processed_dir or config.PROCESSED_DATA_DIR)

    def read(name, required=True):
        path = processed_dir / f"{name}.parquet"
        if not path.exists():
            if required:
                raise FileNotFoundError(f"{path} manquant : lancer d'abord python -m src.pipeline --steps process")
            print(f"{path.name} absent : les stats qui en dependent sont ignorees.")
            return None
        return pd.read_parquet(path)

    inputs = {name: read(name) for name in ["results", "drivers", "constructors", "circuits"]}
    inputs.update({name: read(name, required=False) for name in OPTIONAL_TABLES})
    return inputs


def compute(inputs, with_elo=True):
    elo = None
    if with_elo:
        from src.data.export_for_powerbi import calculate_elo_ratings

        print("Calcul de l'Elo (course par course)...")
        elo = calculate_elo_ratings(inputs["results"])
    return catalog.compute_all(
        inputs["results"],
        drivers=inputs["drivers"],
        constructors=inputs["constructors"],
        circuits=inputs["circuits"],
        driver_standings=inputs.get("driver_standings"),
        constructor_standings=inputs.get("constructor_standings"),
        qualifying=inputs.get("qualifying"),
        pitstops=inputs.get("pitstops"),
        sprints=inputs.get("sprints"),
        elo=elo,
    )


def _cell(v):
    if v is None:
        return None
    if isinstance(v, (np.bool_, bool)):
        return bool(v)
    if isinstance(v, (np.integer, int)):
        return int(v)
    if isinstance(v, (np.floating, float)):
        return None if np.isnan(v) else round(float(v), 4)
    if isinstance(v, pd.Timestamp):
        return v.date().isoformat()
    return str(v)


def table_payload(df):
    """Format compact : noms de colonnes une fois, puis les lignes."""
    return {
        "columns": list(df.columns),
        "rows": [[_cell(v) for v in row] for row in df.itertuples(index=False, name=None)],
    }


def build_payload(tables, results):
    duels = tables["teammates"]
    payload = {
        "generated": date.today().isoformat(),
        "first_season": int(results["season"].min()),
        "last_season": int(results["season"].max()),
        "races": int(results.groupby(["season", "round"]).ngroups),
        "records": catalog.records(tables),
        "tables": {},
    }
    for name, df in tables.items():
        if name == "teammates":
            # Les duels d'au moins 3 courses suffisent a la page
            df = duels[duels["races"] >= 3]
        payload["tables"][name] = table_payload(df)
    return payload


def write_outputs(tables, payload, out_dir=None, web_path=WEB_STATS):
    out_dir = Path(out_dir or config.EXPORT_DIR / "stats")
    out_dir.mkdir(parents=True, exist_ok=True)
    for name, df in tables.items():
        df.to_parquet(out_dir / f"{name}.parquet", index=False)
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    (out_dir / "stats.json").write_text(body, encoding="utf-8")
    if web_path is not None:
        web_path = Path(web_path)
        web_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = web_path.with_suffix(".tmp")
        tmp.write_text(
            f"// Genere par python -m src.stats.export_stats : ne pas modifier a la main.\nwindow.STATS = {body};\n",
            encoding="utf-8",
        )
        tmp.replace(web_path)
    return out_dir


def run(processed_dir=None, out_dir=None, web_path=WEB_STATS, with_elo=True):
    inputs = load_inputs(processed_dir)
    tables = compute(inputs, with_elo=with_elo)
    payload = build_payload(tables, inputs["results"])
    out = write_outputs(tables, payload, out_dir, web_path)
    print(f"Statistiques exportees : {out} ({', '.join(tables)})")
    return tables


def main(argv=None):
    parser = argparse.ArgumentParser(description="Calcule et exporte le catalogue de statistiques F1.")
    parser.add_argument("--no-elo", action="store_true", help="saute le calcul de l'Elo (plus rapide)")
    parser.add_argument("--no-web", action="store_true", help="n'ecrit pas web/data/stats.js")
    args = parser.parse_args(argv)
    run(web_path=None if args.no_web else WEB_STATS, with_elo=not args.no_elo)


if __name__ == "__main__":
    main()
