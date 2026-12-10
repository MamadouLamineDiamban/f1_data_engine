"""
Exporte une course pour le front web (web/index.html).

    python -m src.dashboard.export                       # course de demonstration (hors ligne)
    python -m src.dashboard.export --year 2024 --round 1 # vraie course, via FastF1 (reseau requis)

Ecrit web/data/race.js : un script qui definit window.RACE. Un .js plutot qu'un
.json pour que la page marche aussi ouverte directement depuis le disque
(file://), ou fetch() est bloque. Si data/processed contient pitstops.parquet et
results.parquet, l'export ajoute la duree mediane des arrets par equipe sur la
saison de la course.
"""

import argparse
import json
from pathlib import Path

import pandas as pd

from src import config
from src.dashboard import data

WEB_DATA = config.PROJECT_ROOT / "web" / "data" / "race.js"


def build_payload(laps, name, demo=False, season=None):
    """Assemble tout ce que le front affiche ; les calculs restent dans src/dashboard/data.py."""
    gaps = data.compute_gaps(laps)
    order = data.finishing_order(laps)
    n_laps = int(laps["LapNumber"].max())

    def per_lap(driver, column, cast):
        series = gaps[gaps["Driver"] == driver].set_index("LapNumber")[column]
        # Un pilote qui abandonne n'a plus de valeur : None dans le JSON
        return [cast(series[lap]) if lap in series.index else None for lap in range(1, n_laps + 1)]

    stints = data.compute_stints(laps)
    stops = data.compute_pit_stops(laps)
    payload = {
        "name": name,
        "demo": demo,
        "laps": n_laps,
        "order": order,
        "teams": laps.drop_duplicates("Driver").set_index("Driver")["Team"].to_dict(),
        "gaps": {d: per_lap(d, "Gap_s", lambda v: round(float(v), 2)) for d in order},
        "pos": {d: per_lap(d, "Position", int) for d in order},
        "stints": [
            {
                "d": r.Driver,
                "c": r.Compound,
                "a": int(r.FirstLap),
                "b": int(r.LastLap),
                "m": None if pd.isna(r.MedianLap_s) else round(float(r.MedianLap_s), 3),
            }
            for r in stints.itertuples()
        ],
        "stops": [
            {"d": r.Driver, "t": r.Team, "lap": int(r.Lap), "f": r.From, "to": r.To, "s": round(float(r.PitLane_s), 2)}
            for r in stops.itertuples()
        ],
    }
    if season is not None:
        payload["season"] = season
    return payload


def season_pit_summary(year, processed_dir=None):
    """Mediane des arrets par equipe sur une saison, depuis les Parquet de la pipeline (None s'ils manquent)."""
    processed_dir = Path(processed_dir or config.PROCESSED_DATA_DIR)
    pit_path, res_path = processed_dir / "pitstops.parquet", processed_dir / "results.parquet"
    if not (pit_path.exists() and res_path.exists()):
        return None
    pitstops = pd.read_parquet(pit_path)
    results = pd.read_parquet(res_path, columns=["season", "round", "driverId", "constructor_name"])
    stops = data.season_pit_stops(pitstops, results, year)
    if stops.empty:
        return None
    summary = data.team_pit_summary(stops, duration_col="duration_seconds")
    return {
        "year": int(year),
        "teams": [
            {"t": r.Team, "n": int(r.Stops), "med": round(float(r.Median_s), 2), "best": round(float(r.Best_s), 2)}
            for r in summary.itertuples()
        ],
    }


def write_payload(payload, path=WEB_DATA):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    tmp = path.with_suffix(".tmp")
    tmp.write_text(
        f"// Genere par python -m src.dashboard.export : ne pas modifier a la main.\nwindow.RACE = {body};\n",
        encoding="utf-8",
    )
    tmp.replace(path)  # ecriture atomique : jamais de fichier a moitie ecrit
    return path


def main(argv=None):
    parser = argparse.ArgumentParser(description="Exporte une course pour le front web.")
    parser.add_argument("--year", type=int, help="saison (FastF1) ; sans --year : course de demonstration")
    parser.add_argument("--round", type=int, default=1, help="manche (FastF1)")
    parser.add_argument("--out", type=Path, default=WEB_DATA, help="fichier de sortie (defaut : web/data/race.js)")
    args = parser.parse_args(argv)

    if args.year is None:
        payload = build_payload(data.make_demo_laps(), "Grand Prix de démonstration", demo=True)
    else:
        laps = data.load_fastf1_laps(args.year, args.round, "R")
        name = f"Saison {args.year}, manche {args.round}"
        payload = build_payload(laps, name, season=season_pit_summary(args.year))
    path = write_payload(payload, args.out)
    print(f"Course exportee : {path} ({payload['laps']} tours, {len(payload['order'])} pilotes)")
    return path


if __name__ == "__main__":
    main()
