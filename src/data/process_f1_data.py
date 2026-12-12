import glob
import json
from urllib.parse import unquote

import pandas as pd

from src.config import PROCESSED_DATA_DIR, RAW_DATA_DIR
from src.data.schemas import (
    CIRCUITS_SCHEMA,
    CONSTRUCTOR_STANDINGS_SCHEMA,
    DRIVER_STANDINGS_SCHEMA,
    DRIVERS_SCHEMA,
    QUALIFYING_SCHEMA,
    RESULTS_SCHEMA,
    SPRINTS_SCHEMA,
    validate,
)


def wiki_title(url):
    """Titre de page tire d'une adresse Wikipedia : .../wiki/Lewis_Hamilton -> Lewis_Hamilton. None si absent."""
    if not isinstance(url, str) or "/wiki/" not in url:
        return None
    title = unquote(url.split("/wiki/", 1)[1].split("#", 1)[0].split("?", 1)[0]).strip()
    return title or None


def process_drivers():
    """
    Cleans and optimizes driver data for the processed layer.
    """
    print("Processing drivers...")
    with open(RAW_DATA_DIR / "drivers.json", "r", encoding="utf-8") as f:
        data = json.load(f)

    df = pd.DataFrame(data)

    # Transformation: Merge to full name
    df['full_name'] = df['givenName'] + " " + df['familyName']

    # Titre de la page Wikipedia du pilote (sert a afficher sa photo libre de droits sur la page de stats)
    df['wiki'] = df['url'].map(wiki_title) if 'url' in df.columns else None

    # Cleaning: Removing technical/redundant columns
    df = df.drop(columns=['url', 'givenName', 'familyName'], errors='ignore')

    # Typing: Date conversion
    df['dateOfBirth'] = pd.to_datetime(df['dateOfBirth'])

    # Validation avant ecriture : un echec n'ecrit rien
    df = validate(df, DRIVERS_SCHEMA)

    PROCESSED_DATA_DIR.mkdir(parents=True, exist_ok=True)
    output_path = PROCESSED_DATA_DIR / "drivers.parquet"
    df.to_parquet(output_path, index=False)
    print(f"Success: {len(df)} drivers saved to {output_path}")
    return df

def process_circuits():
    """
    Flattens and cleans circuit data.
    """
    print("Processing circuits...")
    with open(RAW_DATA_DIR / "circuits.json", "r", encoding="utf-8") as f:
        data = json.load(f)

    # Transformation: Flattening nested 'Location' structure
    df = pd.json_normalize(data, sep='_')

    # Column remapping
    rename_cols = {
        'Location_lat': 'latitude',
        'Location_long': 'longitude',
        'Location_locality': 'city',
        'Location_country': 'country'
    }
    df = df.rename(columns=rename_cols)

    # Nettoyage
    df = df.drop(columns=['url'], errors='ignore')

    # Typing: coordonnees en nombres (l'API les renvoie en texte)
    df['latitude'] = pd.to_numeric(df['latitude'], errors='coerce')
    df['longitude'] = pd.to_numeric(df['longitude'], errors='coerce')

    df = validate(df, CIRCUITS_SCHEMA)

    PROCESSED_DATA_DIR.mkdir(parents=True, exist_ok=True)
    output_path = PROCESSED_DATA_DIR / "circuits.parquet"
    df.to_parquet(output_path, index=False)
    print(f"Success: {len(df)} circuits saved to {output_path}")
    return df

def process_results():
    """
    Merges all available results files and flattens entries.
    This is the core analytical table.
    """
    print("Processing results (Batch merging)...")
    # Tri : ordre de lecture deterministe quel que soit le systeme de fichiers
    all_files = sorted(glob.glob(str(RAW_DATA_DIR / "results" / "results_*.json")))
    if not all_files:
        raise FileNotFoundError(f"Aucun fichier results_*.json dans {RAW_DATA_DIR / 'results'}")

    all_rows = []

    for file_path in all_files:
        with open(file_path, "r", encoding="utf-8") as f:
            races = json.load(f)

        for race in races:
            # Base information for the Grand Prix
            race_info = {
                'season': race.get('season'),
                'round': race.get('round'),
                'raceName': race.get('raceName'),
                'date': race.get('date'),
                'circuitId': race.get('Circuit', {}).get('circuitId')
            }

            # Result entry for each driver in the Grand Prix
            results = race.get('Results', [])
            for res in results:
                # Joining GP info with driver performance
                row = {**race_info, **res}

                # Flattening Driver and Constructor nested structures
                if 'Driver' in row:
                    row['driverId'] = row['Driver'].get('driverId')
                    row['driver_fullname'] = f"{row['Driver'].get('givenName')} {row['Driver'].get('familyName')}"
                    del row['Driver']

                if 'Constructor' in row:
                    row['constructorId'] = row['Constructor'].get('constructorId')
                    row['constructor_name'] = row['Constructor'].get('name')
                    del row['Constructor']

                # Cleaning Time dictionaries (extracting plain strings/values)
                if 'Time' in row and isinstance(row['Time'], dict):
                    row['time_millis'] = row['Time'].get('millis')
                    row['time_text'] = row['Time'].get('time')
                    del row['Time']

                if 'FastestLap' in row:
                    # On pourrait extraire plus ici, mais on simplifie pour le moment
                    row['fastest_lap_rank'] = row['FastestLap'].get('rank')
                    row['fastest_lap_time'] = row['FastestLap'].get('Time', {}).get('time')
                    del row['FastestLap']

                all_rows.append(row)

    df = pd.DataFrame(all_rows)

    # Final type casting
    df['season'] = df['season'].astype(int)
    df['round'] = df['round'].astype(int)
    df['points'] = df['points'].astype(float)
    df['grid'] = pd.to_numeric(df['grid'], errors='coerce').astype(float)
    df['position'] = pd.to_numeric(df['position'], errors='coerce').astype(float)
    df['date'] = pd.to_datetime(df['date'])

    df = df.sort_values(['season', 'round', 'position'], kind='stable').reset_index(drop=True)
    df = validate(df, RESULTS_SCHEMA)

    PROCESSED_DATA_DIR.mkdir(parents=True, exist_ok=True)
    output_path = PROCESSED_DATA_DIR / "results.parquet"
    df.to_parquet(output_path, index=False)
    print(f"Success: {len(df)} result rows merged into {output_path}")
    return df

def process_constructors():
    """
    Cleans constructor data.
    """
    print("Processing constructors...")
    with open(RAW_DATA_DIR / "constructors.json", "r", encoding="utf-8") as f:
        data = json.load(f)
    df = pd.DataFrame(data)
    df = df.drop(columns=['url'], errors='ignore')

    PROCESSED_DATA_DIR.mkdir(parents=True, exist_ok=True)
    output_path = PROCESSED_DATA_DIR / "constructors.parquet"
    df.to_parquet(output_path, index=False)
    print(f"Success: {len(df)} constructors saved.")
    return df


def _raw_files(pattern):
    return sorted(glob.glob(str(RAW_DATA_DIR / pattern)))


def _write(df, name):
    PROCESSED_DATA_DIR.mkdir(parents=True, exist_ok=True)
    output_path = PROCESSED_DATA_DIR / f"{name}.parquet"
    df.to_parquet(output_path, index=False)
    print(f"Success: {len(df)} rows saved to {output_path}")
    return df


def process_driver_standings():
    """
    Classement pilotes de fin de saison (un fichier standings/drivers_<annee>.json par saison).
    Renvoie None si aucun fichier brut n'est present.
    """
    print("Processing driver standings...")
    rows = []
    for file_path in _raw_files("standings/drivers_*.json"):
        with open(file_path, "r", encoding="utf-8") as f:
            lists = json.load(f)
        for block in lists:
            for st in block.get("DriverStandings", []):
                constructors = st.get("Constructors", [])
                rows.append({
                    "season": block.get("season"),
                    "round": block.get("round"),
                    "position": st.get("position"),
                    "positionText": st.get("positionText"),
                    "points": st.get("points"),
                    "wins": st.get("wins"),
                    "driverId": st["Driver"]["driverId"],
                    "constructorIds": ",".join(c.get("constructorId", "") for c in constructors),
                })
    if not rows:
        print("Aucun classement pilotes dans data/raw/standings, etape ignoree.")
        return None
    df = _standings_types(pd.DataFrame(rows))
    df = validate(df, DRIVER_STANDINGS_SCHEMA)
    return _write(df, "driver_standings")


def process_constructor_standings():
    """Classement constructeurs de fin de saison (depuis 1958). None si aucun fichier brut."""
    print("Processing constructor standings...")
    rows = []
    for file_path in _raw_files("standings/constructors_*.json"):
        with open(file_path, "r", encoding="utf-8") as f:
            lists = json.load(f)
        for block in lists:
            for st in block.get("ConstructorStandings", []):
                rows.append({
                    "season": block.get("season"),
                    "round": block.get("round"),
                    "position": st.get("position"),
                    "positionText": st.get("positionText"),
                    "points": st.get("points"),
                    "wins": st.get("wins"),
                    "constructorId": st["Constructor"]["constructorId"],
                    "constructor_name": st["Constructor"].get("name"),
                })
    if not rows:
        print("Aucun classement constructeurs dans data/raw/standings, etape ignoree.")
        return None
    df = _standings_types(pd.DataFrame(rows))
    df = validate(df, CONSTRUCTOR_STANDINGS_SCHEMA)
    return _write(df, "constructor_standings")


def _standings_types(df):
    df["season"] = df["season"].astype(int)
    df["round"] = df["round"].astype(int)
    # Un pilote exclu du championnat (Schumacher 1997) n'a pas de position
    df["position"] = pd.to_numeric(df["position"], errors="coerce").astype(float)
    df["points"] = df["points"].astype(float)
    df["wins"] = df["wins"].astype(int)
    return df.sort_values(["season", "position"], kind="stable").reset_index(drop=True)


def lap_time_seconds(text):
    """'1:29.708' -> 89.708 ; None, vide ou illisible -> NaN."""
    if not isinstance(text, str) or not text.strip():
        return float("nan")
    try:
        minutes, _, seconds = text.strip().rpartition(":")
        return (int(minutes) * 60 if minutes else 0) + float(seconds)
    except ValueError:
        return float("nan")


def process_qualifying():
    """Qualifications (1994+) : position et temps Q1/Q2/Q3 en secondes. None si aucun fichier brut."""
    print("Processing qualifying...")
    rows = []
    for file_path in _raw_files("qualifying/qualifying_*.json"):
        with open(file_path, "r", encoding="utf-8") as f:
            races = json.load(f)
        for race in races:
            for q in race.get("QualifyingResults", []):
                rows.append({
                    "season": race.get("season"),
                    "round": race.get("round"),
                    "driverId": q["Driver"]["driverId"],
                    "constructorId": q["Constructor"]["constructorId"],
                    "position": q.get("position"),
                    "q1_s": lap_time_seconds(q.get("Q1")),
                    "q2_s": lap_time_seconds(q.get("Q2")),
                    "q3_s": lap_time_seconds(q.get("Q3")),
                })
    if not rows:
        print("Aucune qualification dans data/raw/qualifying, etape ignoree.")
        return None
    df = pd.DataFrame(rows)
    df["season"] = df["season"].astype(int)
    df["round"] = df["round"].astype(int)
    df["position"] = pd.to_numeric(df["position"], errors="coerce").astype(float)
    df = df.sort_values(["season", "round", "position"], kind="stable").reset_index(drop=True)
    df = validate(df, QUALIFYING_SCHEMA)
    return _write(df, "qualifying")


def process_sprints():
    """Courses sprint (2021+) : points et place de chaque pilote. None si aucun fichier brut."""
    print("Processing sprints...")
    rows = []
    for file_path in _raw_files("sprint/sprint_*.json"):
        with open(file_path, "r", encoding="utf-8") as f:
            races = json.load(f)
        for race in races:
            for r in race.get("SprintResults", []):
                rows.append({
                    "season": race.get("season"),
                    "round": race.get("round"),
                    "driverId": r["Driver"]["driverId"],
                    "constructorId": r["Constructor"]["constructorId"],
                    "position": r.get("position"),
                    "positionText": r.get("positionText"),
                    "grid": r.get("grid"),
                    "points": r.get("points"),
                    "status": r.get("status"),
                })
    if not rows:
        print("Aucun sprint dans data/raw/sprint, etape ignoree.")
        return None
    df = pd.DataFrame(rows)
    df["season"] = df["season"].astype(int)
    df["round"] = df["round"].astype(int)
    df["position"] = pd.to_numeric(df["position"], errors="coerce").astype(float)
    df["grid"] = pd.to_numeric(df["grid"], errors="coerce").astype(float)
    df["points"] = df["points"].astype(float)
    df = df.sort_values(["season", "round", "position"], kind="stable").reset_index(drop=True)
    df = validate(df, SPRINTS_SCHEMA)
    return _write(df, "sprints")


if __name__ == "__main__":
    process_drivers()
    process_constructors()
    process_circuits()
    process_results()
    process_driver_standings()
    process_constructor_standings()
    process_qualifying()
    process_sprints()
