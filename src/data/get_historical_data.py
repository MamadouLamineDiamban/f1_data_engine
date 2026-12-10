import json
import os
import time
from datetime import date

import requests

from src.config import JOLPICA_BASE_URL, RAW_DATA_DIR


class IngestionError(Exception):
    """Collecte incomplete ou invalide : rien ne doit etre ecrit sur disque."""

def fetch_page(endpoint, limit=100, offset=0, retries=5):
    """
    Effectue une requete HTTP GET avec gestion robuste des erreurs et du Rate Limiting.
    """
    url = f"{JOLPICA_BASE_URL}/{endpoint}.json?limit={limit}&offset={offset}"

    for attempt in range(retries):
        try:
            # Rate limiting delay
            time.sleep(0.8)

            response = requests.get(url, timeout=20)

            if response.status_code == 429:
                wait_time = (attempt + 1) * 10
                print(f"[429] Rate limit reached. Waiting {wait_time}s...")
                time.sleep(wait_time)
                continue

            response.raise_for_status()
            return response.json()

        except requests.exceptions.RequestException as e:
            wait = (attempt + 1) * 2
            print(f"Attempt {attempt + 1}/{retries} failed ({e}). Waiting {wait}s...")
            time.sleep(wait)

    raise IngestionError(f"Echec definitif apres {retries} tentatives : {url}")


# Cle de la liste d'elements comptes par l'API dans chaque bloc (course ou classement)
NESTED_KEYS = {
    "results": "Results",
    "driverstandings": "DriverStandings",
    "constructorstandings": "ConstructorStandings",
    "qualifying": "QualifyingResults",
    "sprint": "SprintResults",
}


def count_items(items, resource_type):
    """
    Compte les elements comme l'API compte son champ 'total'.
    Pour results et standings, 'total' compte les lignes imbriquees
    (resultats, positions au classement), pas les courses.
    """
    nested_key = NESTED_KEYS.get(resource_type)
    if nested_key is None:
        return len(items)
    return sum(len(block.get(nested_key, [])) for block in items)


def merge_split_blocks(items, resource_type):
    """
    La pagination de l'API decoupe par ligne imbriquee : une meme course peut
    donc arriver en deux morceaux sur deux pages. On regroupe par (season, round).
    """
    nested_key = NESTED_KEYS.get(resource_type)
    if nested_key is None:
        return items
    merged = {}
    for block in items:
        key = (block.get("season"), block.get("round"))
        if key in merged:
            merged[key][nested_key].extend(block.get(nested_key, []))
        else:
            merged[key] = {**block, nested_key: list(block.get(nested_key, []))}
    return list(merged.values())

def get_all(endpoint):
    """
    Recupere l'integralite des donnees d'un endpoint via pagination.
    Leve IngestionError si une page echoue ou si le nombre d'elements
    collectes ne correspond pas au total annonce par l'API.
    """
    all_results = []
    limit = 100
    offset = 0

    # Mapping complet Table/List pour le standard Ergast/Jolpica
    mapping = {
        "drivers": ("DriverTable", "Drivers"),
        "circuits": ("CircuitTable", "Circuits"),
        "constructors": ("ConstructorTable", "Constructors"),
        "results": ("RaceTable", "Races"),
        "qualifying": ("RaceTable", "Races"),
        "sprint": ("RaceTable", "Races"),
        "seasons": ("SeasonTable", "Seasons"),
        "driverstandings": ("StandingsTable", "StandingsLists"),
        "constructorstandings": ("StandingsTable", "StandingsLists")
    }

    # On recupere le type de ressource (ex: 'results' si l'endpoint est '2026/results')
    resource_type = endpoint.split('/')[-1]
    table_key, list_key = mapping.get(resource_type, (f"{resource_type.capitalize()}Table", resource_type.capitalize()))

    total = None
    while True:
        data = fetch_page(endpoint, limit, offset)
        try:
            mr_data = data['MRData']
            new_items = mr_data[table_key][list_key]
            page_total = int(mr_data['total'])
        except (KeyError, TypeError, ValueError) as e:
            raise IngestionError(f"Reponse inattendue pour {endpoint} (offset {offset}) : {e}")

        # Le total ne doit pas changer pendant la pagination
        if total is None:
            total = page_total
        elif page_total != total:
            raise IngestionError(f"{endpoint} : total modifie en cours de collecte ({total} -> {page_total})")

        all_results.extend(new_items)
        current_count = count_items(all_results, resource_type)
        print(f"{endpoint} : {current_count} / {total}")

        # La pagination porte sur les memes lignes que 'total'
        if current_count >= total or not new_items:
            break
        offset += limit

    # Controle du nombre de lignes avant toute ecriture
    if current_count != total:
        raise IngestionError(f"{endpoint} : {current_count} elements collectes pour {total} attendus")

    return merge_split_blocks(all_results, resource_type)

def save_raw_json(data, resource_path):
    """
    Saves data in JSON format to RAW_DATA_DIR.
    Handles subdirectory creation (e.g., results/1950.json).
    """
    file_path = RAW_DATA_DIR / f"{resource_path}.json"

    # Creation automatique des sous-dossiers
    file_path.parent.mkdir(parents=True, exist_ok=True)

    # Ecriture atomique : fichier temporaire puis renommage.
    # Un arret en cours d'ecriture ne laisse jamais de JSON tronque.
    tmp_path = file_path.with_name(file_path.name + ".tmp")
    with open(tmp_path, "w", encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=4)
    os.replace(tmp_path, file_path)

    print(f"Sauvegarde : {file_path}")
    return file_path

# Premieres saisons couvertes par l'API pour ces ressources
FIRST_CONSTRUCTOR_STANDINGS = 1958
FIRST_QUALIFYING = 1994
FIRST_SPRINT = 2021


def season_targets(year):
    """Fichiers bruts attendus pour une saison : chemin (sans .json) -> endpoint Jolpica."""
    y = int(year)
    targets = {
        f"results/results_{year}": f"{year}/results",
        f"standings/drivers_{year}": f"{year}/driverstandings",
    }
    if y >= FIRST_CONSTRUCTOR_STANDINGS:
        targets[f"standings/constructors_{year}"] = f"{year}/constructorstandings"
    if y >= FIRST_QUALIFYING:
        targets[f"qualifying/qualifying_{year}"] = f"{year}/qualifying"
    if y >= FIRST_SPRINT:
        targets[f"sprint/sprint_{year}"] = f"{year}/sprint"
    return targets


def run_main_ingestion(refresh_years=None):
    """
    Executes the full historical ingestion pipeline.

    refresh_years : saisons a re-telecharger meme si deja archivees.
    Par defaut, la derniere saison connue de l'API et l'annee civile en cours,
    pour ne pas figer une saison inachevee.
    """
    # 1. Global reference data
    print("=== Phase 1: Reference Data ===")
    # 'seasons' est toujours rafraichi : c'est lui qui fait apparaitre une nouvelle saison
    always_refresh = {"seasons"}
    global_targets = ["drivers", "constructors", "circuits", "seasons"]
    for target in global_targets:
        if target in always_refresh or not (RAW_DATA_DIR / f"{target}.json").exists():
            data = get_all(target)
            save_raw_json(data, target)
        else:
            print(f"{target} already exists, skipping.")

    # 2. Granular resources (Season by season)
    print("\n=== Phase 2: Results and Standings (Per Season) ===")

    with open(RAW_DATA_DIR / "seasons.json", "r") as f:
        seasons = json.load(f)
        years = [s['season'] for s in seasons]

    if refresh_years is None:
        refresh_years = {max(years, key=int), str(date.today().year)}
    refresh_years = {str(y) for y in refresh_years}

    failed = []
    for year in sorted(years, reverse=True):
        targets = season_targets(year)
        missing = {path: ep for path, ep in targets.items() if not (RAW_DATA_DIR / f"{path}.json").exists()}
        if not missing and year not in refresh_years:
            print(f"Season {year} already archived.")
            continue
        todo = targets if year in refresh_years else missing

        print(f"\nSeason {year}{' (refresh)' if year in refresh_years else ''} : {', '.join(todo)}")
        try:
            # On collecte tout avant d'ecrire quoi que ce soit pour la saison
            collected = {path: get_all(endpoint) for path, endpoint in todo.items()}
        except IngestionError as e:
            print(f"[ECHEC] Season {year} : {e}. Aucun fichier ecrit.")
            failed.append(year)
            continue
        for path, data in collected.items():
            save_raw_json(data, path)

        # Cooldown between seasons
        time.sleep(2)

    if failed:
        raise IngestionError(f"Saisons non collectees : {', '.join(failed)}. Relancer l'ingestion.")

if __name__ == "__main__":
    run_main_ingestion()
