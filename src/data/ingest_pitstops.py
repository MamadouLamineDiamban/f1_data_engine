"""
Fetches pit stop data from the Jolpica API from 2012 to the current season
and processes it into a Parquet file.
"""
import json
import time
from datetime import date

import pandas as pd

from src.config import PROCESSED_DATA_DIR, RAW_DATA_DIR
from src.data.get_historical_data import IngestionError, fetch_page, save_raw_json

FIRST_PITSTOP_SEASON = 2012


def fetch_season_pitstops(season):
    """
    Fetch all pit stop data for a given season, round by round.
    Leve IngestionError si une requete echoue ou si le nombre d'arrets
    collectes pour une course differe du total annonce par l'API.
    """
    # First get the number of rounds in this season
    schedule = fetch_page(f"{season}", limit=100)
    try:
        races = schedule['MRData']['RaceTable']['Races']
    except (KeyError, TypeError) as e:
        raise IngestionError(f"Calendrier {season} inattendu : {e}")

    all_pitstops = []

    for race in races:
        round_num = race['round']
        race_name = race['raceName']
        race_date = race.get('date', '')
        race_stops = []
        total = None
        offset = 0

        while True:
            data = fetch_page(f"{season}/{round_num}/pitstops", limit=100, offset=offset)
            try:
                page_total = int(data['MRData']['total'])
                race_data = data['MRData']['RaceTable']['Races']
            except (KeyError, TypeError, ValueError) as e:
                raise IngestionError(f"Reponse inattendue {season} R{round_num} (offset {offset}) : {e}")

            if total is None:
                total = page_total
            elif page_total != total:
                raise IngestionError(
                    f"{season} R{round_num} : total modifie en cours de collecte ({total} -> {page_total})"
                )

            stops = race_data[0].get('PitStops', []) if race_data else []
            if not stops:
                break

            for stop in stops:
                race_stops.append({
                    'season': int(season),
                    'round': int(round_num),
                    'raceName': race_name,
                    'date': race_date,
                    'driverId': stop['driverId'],
                    'stop_number': int(stop['stop']),
                    'lap': int(stop['lap']),
                    'time': stop.get('time', ''),
                    'duration': stop['duration'],
                })

            offset += 100
            if offset >= total:
                break

        # Controle du nombre de lignes avant toute ecriture
        if len(race_stops) != total:
            raise IngestionError(f"{season} R{round_num} : {len(race_stops)} arrets collectes pour {total} attendus")

        all_pitstops.extend(race_stops)
        print(f"  {season} R{round_num} {race_name}: {len(race_stops)} stops")

    return all_pitstops


def run_pitstop_ingestion(refresh_years=None):
    """
    Ingest pit stop data from 2012 to the current season.

    refresh_years : saisons a re-telecharger meme si deja en cache.
    Par defaut l'annee en cours et la precedente, pour ne pas figer
    une saison inachevee (ou terminee apres la derniere collecte).
    """
    current_year = date.today().year
    if refresh_years is None:
        refresh_years = {current_year, current_year - 1}
    refresh_years = {int(y) for y in refresh_years}

    all_data = []
    failed = []

    for season in range(FIRST_PITSTOP_SEASON, current_year + 1):
        cache_file = RAW_DATA_DIR / "pitstops" / f"pitstops_{season}.json"
        if cache_file.exists() and season not in refresh_years:
            print(f"Season {season} already cached, loading...")
            with open(cache_file, 'r', encoding='utf-8') as f:
                season_data = json.load(f)
        else:
            print(f"\n=== Fetching pit stops for {season} ===")
            try:
                season_data = fetch_season_pitstops(season)
            except IngestionError as e:
                print(f"[ECHEC] Season {season} : {e}. Aucun fichier ecrit.")
                failed.append(str(season))
                continue
            # Ecriture atomique, uniquement si la saison est complete
            save_raw_json(season_data, f"pitstops/pitstops_{season}")
            print(f"  Saved {len(season_data)} stops to {cache_file}")
            time.sleep(1)  # Cooldown between seasons

        all_data.extend(season_data)

    if failed:
        raise IngestionError(f"Saisons d'arrets non collectees : {', '.join(failed)}. Relancer l'ingestion.")

    return all_data


def load_raw_pitstops():
    """Relit les saisons d'arrets deja collectees, sans appel reseau."""
    all_data = []
    for cache_file in sorted((RAW_DATA_DIR / "pitstops").glob("pitstops_*.json")):
        with open(cache_file, 'r', encoding='utf-8') as f:
            all_data.extend(json.load(f))
    return all_data


def process_pitstops(raw_data):
    """Convert raw pit stop data to a clean Parquet file."""
    df = pd.DataFrame(raw_data)

    if df.empty:
        print("No pit stop data to process.")
        return df

    # Parse duration to seconds
    def parse_duration(d):
        try:
            parts = str(d).split(':')
            if len(parts) == 2:
                return float(parts[0]) * 60 + float(parts[1])
            elif len(parts) == 1:
                return float(parts[0])
            else:
                return float(parts[0]) * 3600 + float(parts[1]) * 60 + float(parts[2])
        except (ValueError, IndexError):
            return None

    df['duration_seconds'] = df['duration'].apply(parse_duration)

    # Merge with driver names
    drivers_df = pd.read_parquet(PROCESSED_DATA_DIR / "drivers.parquet")
    # Use 'full_name' as it's the correct column in drivers.parquet
    driver_name_map = dict(zip(drivers_df['driverId'], drivers_df['full_name']))
    df['driver_fullname'] = df['driverId'].map(driver_name_map)

    # Save
    PROCESSED_DATA_DIR.mkdir(parents=True, exist_ok=True)
    out_path = PROCESSED_DATA_DIR / "pitstops.parquet"
    df.to_parquet(out_path, index=False)
    print(f"\nProcessed {len(df)} pit stops -> {out_path}")
    print(f"Seasons: {df['season'].min()}-{df['season'].max()}")
    print(f"Avg duration: {df['duration_seconds'].mean():.2f}s")

    return df


if __name__ == "__main__":
    raw = run_pitstop_ingestion()
    process_pitstops(raw)
