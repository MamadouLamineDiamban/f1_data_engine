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
WEB_DB = config.PROJECT_ROOT / "web" / "data" / "f1db.js"

# Codes d'issue d'une course dans f1db.js
OUTCOME_CODES = {"classified": 0, "mechanical": 1, "accident": 2, "other": 3, "dsq": 4, "dns": 5}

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


def build_db(inputs):
    """
    Base compacte pour l'explorateur de la page : une entree par pilote et par course, en colonnes,
    pour que le navigateur recalcule n'importe quel classement sur n'importe quel filtre.
    """
    results = catalog.group_constructors(inputs["results"], "constructor_name")
    sprints = catalog.group_constructors(inputs.get("sprints"))
    circuits = inputs["circuits"]
    results = results.merge(circuits[["circuitId", "country"]], on="circuitId", how="left")
    df = catalog.prepare(results, inputs["drivers"], inputs.get("qualifying"), sprints)
    extra = catalog.non_starter_poles(results)

    races = df.drop_duplicates("race_key")[["race_key", "season", "round", "raceName", "circuitId", "date"]]
    races = races.sort_values("race_key").reset_index(drop=True)
    r_idx = {k: i for i, k in enumerate(races["race_key"])}
    drivers = inputs["drivers"].set_index("driverId")
    d_ids = sorted(set(df["driverId"]) | set(extra["driverId"]))
    d_idx = {k: i for i, k in enumerate(d_ids)}
    t_names = df.groupby("constructorId")["constructor_name"].last()
    t_ids = sorted(set(df["constructorId"]) | set(extra["constructorId"]))
    t_idx = {k: i for i, k in enumerate(t_ids)}
    constructors = inputs["constructors"].assign(
        family=inputs["constructors"]["constructorId"].map(catalog.constructor_family)).drop_duplicates("family")
    t_nat = constructors.set_index("family")["nationality"]
    c_ids = sorted(circuits["circuitId"])
    c_idx = {k: i for i, k in enumerate(c_ids)}

    def outcome(r):
        if r.classified:
            return OUTCOME_CODES["classified"]
        if r.dsq:
            return OUTCOME_CODES["dsq"]
        if r.dnf_accident:
            return OUTCOME_CODES["accident"]
        if r.dnf_mechanical:
            return OUTCOME_CODES["mechanical"]
        return OUTCOME_CODES["other"]

    cols = {k: [] for k in ["r", "d", "t", "g", "f", "o", "p", "pl", "fl", "lp"]}
    for r in df.itertuples():
        cols["r"].append(r_idx[r.race_key])
        cols["d"].append(d_idx[r.driverId])
        cols["t"].append(t_idx[r.constructorId])
        cols["g"].append(0 if pd.isna(r.grid_pos) else int(r.grid_pos))
        cols["f"].append(0 if pd.isna(r.finish) else int(r.finish))
        cols["o"].append(outcome(r))
        cols["p"].append(round(float(r.points), 2))
        cols["pl"].append(int(bool(r.pole)))
        cols["fl"].append(int(bool(r.fastest_lap)))
        cols["lp"].append(0 if pd.isna(r.laps) else int(r.laps))
    for r in extra.itertuples():
        if r.race_key not in r_idx:
            continue
        for k, v in zip(["r", "d", "t", "g", "f", "o", "p", "pl", "fl", "lp"],
                        [r_idx[r.race_key], d_idx[r.driverId], t_idx[r.constructorId], 1, 0,
                         OUTCOME_CODES["dns"], 0, 1, 0, 0]):
            cols[k].append(v)

    sprint_rows = []
    if sprints is not None and len(sprints):
        sp = sprints.assign(race_key=sprints["season"] * 100 + sprints["round"])
        for r in sp.itertuples():
            if r.race_key in r_idx and r.driverId in d_idx and r.points:
                sprint_rows.append([r_idx[r.race_key], d_idx[r.driverId], float(r.points),
                                    1 if r.position == 1 else 0])

    def dob(i):
        v = drivers["dateOfBirth"].get(i) if i in drivers.index else None
        return None if v is None or pd.isna(v) else pd.Timestamp(v).date().isoformat()

    def wiki(i):
        """Titre de la page Wikipedia du pilote, pour sa photo ; None si le pipeline ne l'a pas garde."""
        v = drivers["wiki"].get(i) if "wiki" in drivers.columns and i in drivers.index else None
        return None if v is None or pd.isna(v) else str(v)

    names = df.groupby("driverId")["driver_fullname"].last()
    return {
        "races": [[int(r.season), int(r.round), r.raceName, c_idx.get(r.circuitId, -1), r.date.date().isoformat()]
                  for r in races.itertuples()],
        "drivers": [[i, names.get(i, i), drivers["nationality"].get(i) if i in drivers.index else None, dob(i), wiki(i)]
                    for i in d_ids],
        "teams": [[i, t_names.get(i, i), t_nat.get(i)] for i in t_ids],
        "circuits": [[r.circuitId, r.circuitName, r.city, r.country, round(float(r.latitude), 3),
                      round(float(r.longitude), 3)] for r in circuits.set_index("circuitId").loc[c_ids]
                     .reset_index().itertuples()],
        "entries": cols,
        "sprints": sprint_rows,
        "outcomes": OUTCOME_CODES,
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


def write_js(path, var, data, source="python -m src.stats.export_stats"):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    body = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    tmp = path.with_suffix(".tmp")
    tmp.write_text(f"// Genere par {source} : ne pas modifier a la main.\nwindow.{var} = {body};\n",
                   encoding="utf-8")
    tmp.replace(path)
    return path


def write_outputs(tables, payload, out_dir=None, web_path=WEB_STATS):
    out_dir = Path(out_dir or config.EXPORT_DIR / "stats")
    out_dir.mkdir(parents=True, exist_ok=True)
    for name, df in tables.items():
        df.to_parquet(out_dir / f"{name}.parquet", index=False)
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    (out_dir / "stats.json").write_text(body, encoding="utf-8")
    if web_path is not None:
        write_js(web_path, "STATS", payload)
    return out_dir


def run(processed_dir=None, out_dir=None, web_path=WEB_STATS, with_elo=True, db_path=WEB_DB):
    inputs = load_inputs(processed_dir)
    tables = compute(inputs, with_elo=with_elo)
    payload = build_payload(tables, inputs["results"])
    out = write_outputs(tables, payload, out_dir, web_path)
    if db_path is not None:
        write_js(db_path, "F1DB", build_db(inputs))
    print(f"Statistiques exportees : {out} ({', '.join(tables)})")
    return tables


def main(argv=None):
    parser = argparse.ArgumentParser(description="Calcule et exporte le catalogue de statistiques F1.")
    parser.add_argument("--no-elo", action="store_true", help="saute le calcul de l'Elo (plus rapide)")
    parser.add_argument("--no-web", action="store_true", help="n'ecrit pas web/data/stats.js")
    args = parser.parse_args(argv)
    run(web_path=None if args.no_web else WEB_STATS, with_elo=not args.no_elo,
        db_path=None if args.no_web else WEB_DB)


if __name__ == "__main__":
    main()
