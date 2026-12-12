import json

import pandas as pd
import pytest

from src.data import process_f1_data as p

# --- drivers -----------------------------------------------------------------

def test_process_drivers_transforme_et_ecrit(data_dirs):
    _, processed = data_dirs
    df = p.process_drivers()

    assert len(df) == 6
    assert df.loc[df.driverId == "max_verstappen", "full_name"].item() == "Max Verstappen"
    assert df.loc[df.driverId == "perez", "full_name"].item() == "Sergio Pérez"
    assert not {"url", "givenName", "familyName"} & set(df.columns)
    # L'adresse Wikipedia est ramenee au titre de la page (pour la photo du pilote)
    assert df.loc[df.driverId == "farina", "wiki"].item() == "Nino_Farina"
    assert pd.api.types.is_datetime64_any_dtype(df["dateOfBirth"])
    # Pilotes des annees 1950 : pas de numero ni de code
    assert df.loc[df.driverId == "farina", "code"].isna().item()

    written = pd.read_parquet(processed / "drivers.parquet")
    assert len(written) == len(df)


def test_process_drivers_refuse_un_doublon(data_dirs):
    raw, processed = data_dirs
    drivers = json.loads((raw / "drivers.json").read_text(encoding="utf-8"))
    drivers.append(drivers[0])
    (raw / "drivers.json").write_text(json.dumps(drivers), encoding="utf-8")

    with pytest.raises(Exception, match="driverId"):
        p.process_drivers()
    assert not (processed / "drivers.parquet").exists()


# --- circuits ----------------------------------------------------------------

def test_process_circuits_aplatit_et_type(data_dirs):
    _, processed = data_dirs
    df = p.process_circuits()

    assert len(df) == 3
    assert {"latitude", "longitude", "city", "country"} <= set(df.columns)
    assert not any(c.startswith("Location") for c in df.columns)
    assert "url" not in df.columns
    assert pd.api.types.is_float_dtype(df["latitude"])
    row = df.set_index("circuitId").loc["interlagos"]
    assert row.latitude == pytest.approx(-23.7036)
    assert row.city == "São Paulo"
    assert (processed / "circuits.parquet").exists()


def test_process_circuits_refuse_une_latitude_hors_bornes(data_dirs):
    raw, processed = data_dirs
    circuits = json.loads((raw / "circuits.json").read_text(encoding="utf-8"))
    circuits[0]["Location"]["lat"] = "520.786"
    (raw / "circuits.json").write_text(json.dumps(circuits), encoding="utf-8")

    with pytest.raises(Exception, match="latitude"):
        p.process_circuits()
    assert not (processed / "circuits.parquet").exists()


# --- results -----------------------------------------------------------------

def test_process_results_une_ligne_par_resultat(data_dirs):
    df = p.process_results()
    # 3 resultats en 1950 + 3 en 2023
    assert len(df) == 6
    assert list(df.groupby("season").size()) == [3, 3]


def test_process_results_aplatit_les_structures(data_dirs):
    df = p.process_results()
    assert not {"Driver", "Constructor", "Time", "FastestLap"} & set(df.columns)

    ver = df[df.driverId == "max_verstappen"].iloc[0]
    assert ver.driver_fullname == "Max Verstappen"
    assert ver.constructorId == "red_bull"
    assert ver.constructor_name == "Red Bull"
    assert ver.circuitId == "bahrain"
    assert ver.time_millis == "5636736"
    assert ver.time_text == "1:33:56.736"
    assert ver.fastest_lap_rank == "6"
    assert ver.fastest_lap_time == "1:36.236"


def test_process_results_types(data_dirs):
    df = p.process_results()
    assert pd.api.types.is_integer_dtype(df["season"])
    assert pd.api.types.is_integer_dtype(df["round"])
    assert pd.api.types.is_float_dtype(df["points"])
    assert pd.api.types.is_datetime64_any_dtype(df["date"])
    assert df["points"].sum() == pytest.approx(9 + 6 + 25 + 18)


def test_process_results_cas_limites(data_dirs):
    df = p.process_results().set_index(["season", "driverId"])
    # Abandon : pas de temps
    assert pd.isna(df.loc[(1950, "fangio"), "time_millis"])
    assert df.loc[(1950, "fangio"), "status"] == "Oil leak"
    # 1950 : pas de meilleur tour dans les donnees
    assert pd.isna(df.loc[(1950, "farina"), "fastest_lap_rank"])
    # Depart des stands : grille 0 conservee
    assert df.loc[(2023, "leclerc"), "grid"] == 0


def test_process_results_ordre_deterministe(data_dirs):
    df = p.process_results()
    keys = list(zip(df.season, df["round"], df.position))
    assert keys == sorted(keys)


def test_process_results_ecrit_le_parquet(data_dirs):
    _, processed = data_dirs
    df = p.process_results()
    written = pd.read_parquet(processed / "results.parquet")
    assert written.shape == df.shape
    assert list(written.columns) == list(df.columns)
    cols = ["season", "round", "driverId", "position", "points", "date"]
    pd.testing.assert_frame_equal(written[cols], df[cols], check_dtype=False)


def test_process_results_sans_fichier_echoue_clairement(data_dirs):
    raw, _ = data_dirs
    for f in (raw / "results").glob("*.json"):
        f.unlink()
    with pytest.raises(FileNotFoundError, match="results_"):
        p.process_results()


def test_process_results_refuse_une_place_en_double(data_dirs):
    raw, processed = data_dirs
    path = raw / "results" / "results_2023.json"
    races = json.loads(path.read_text(encoding="utf-8"))
    races[0]["Results"][1]["position"] = "1"
    path.write_text(json.dumps(races), encoding="utf-8")

    with pytest.raises(Exception, match="position"):
        p.process_results()
    assert not (processed / "results.parquet").exists()


def test_process_results_accepte_une_voiture_partagee(data_dirs):
    raw, _ = data_dirs
    path = raw / "results" / "results_1950.json"
    races = json.loads(path.read_text(encoding="utf-8"))
    first = races[0]["Results"][0]
    # Deuxieme pilote dans la meme voiture : meme numero, meme place, points partages
    races[0]["Results"].append({**first, "Driver": {**first["Driver"], "driverId": "fagioli"}})
    path.write_text(json.dumps(races), encoding="utf-8")

    df = p.process_results()
    assert len(df[(df.season == 1950) & (df.position == 1)]) == 2


def test_process_results_refuse_des_points_negatifs(data_dirs):
    raw, _ = data_dirs
    path = raw / "results" / "results_1950.json"
    races = json.loads(path.read_text(encoding="utf-8"))
    races[0]["Results"][0]["points"] = "-1"
    path.write_text(json.dumps(races), encoding="utf-8")

    with pytest.raises(Exception, match="points"):
        p.process_results()


def test_wiki_title_garde_le_titre_de_la_page():
    assert p.wiki_title("http://en.wikipedia.org/wiki/Lewis_Hamilton") == "Lewis_Hamilton"
    assert p.wiki_title("https://en.wikipedia.org/wiki/Sergio_P%C3%A9rez#Career") == "Sergio Pérez".replace(" ", "_")
    assert p.wiki_title("") is None and p.wiki_title(None) is None and p.wiki_title("http://example.org/x") is None
