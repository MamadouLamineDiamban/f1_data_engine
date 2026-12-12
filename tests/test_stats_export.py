import json

import pytest

from src.data import process_f1_data as p
from src.stats import export_stats


def test_process_standings_qualifs_sprints(data_dirs):
    drivers = p.process_driver_standings()
    assert drivers.set_index("driverId").loc["max_verstappen", ["position", "points", "wins"]].tolist() == [
        1.0, 575.0, 19]
    teams = p.process_constructor_standings()
    assert teams.set_index("constructorId").loc["red_bull", "points"] == 860.0
    q = p.process_qualifying()
    ver = q.set_index("driverId").loc["max_verstappen"]
    assert ver.q3_s == pytest.approx(89.708) and ver.position == 1
    sprints = p.process_sprints()
    assert sprints.set_index("driverId").loc["perez", "points"] == 8.0


def test_process_standings_sans_fichier(data_dirs):
    raw, _ = data_dirs
    for f in (raw / "standings").glob("*.json"):
        f.unlink()
    assert p.process_driver_standings() is None


def test_lap_time_seconds():
    assert p.lap_time_seconds("1:29.708") == pytest.approx(89.708)
    assert p.lap_time_seconds("59.1") == pytest.approx(59.1)
    assert p.lap_time_seconds("") != p.lap_time_seconds("")  # NaN


def test_export_complet_sur_fixtures(data_dirs, tmp_path):
    _, processed = data_dirs
    for step in (p.process_drivers, p.process_constructors, p.process_circuits, p.process_results,
                 p.process_driver_standings, p.process_constructor_standings, p.process_qualifying,
                 p.process_sprints):
        step()
    web = tmp_path / "stats.js"
    db = tmp_path / "f1db.js"
    tables = export_stats.run(processed_dir=processed, out_dir=tmp_path / "out", web_path=web, db_path=db)

    d = tables["drivers"].set_index("driverId")
    # Bahrein 2023 : Verstappen gagne depuis la pole, Leclerc abandonne (moteur)
    assert d.loc["max_verstappen", "wins"] == 1 and d.loc["max_verstappen", "poles"] == 1
    assert d.loc["max_verstappen", "titles"] == 1
    assert d.loc["leclerc", "dnf_mechanical"] == 1
    # Points de course + sprint de Bakou
    assert d.loc["perez", "points"] == 18 + 8
    assert "elo_peak" in d.columns

    assert (tmp_path / "out" / "drivers.parquet").exists()
    text = web.read_text(encoding="utf-8")
    assert text.startswith("// Genere par python -m src.stats.export_stats")
    payload = json.loads(text.split("window.STATS = ", 1)[1].rstrip().rstrip(";"))
    assert payload["first_season"] == 1950 and payload["last_season"] == 2023
    drivers = payload["tables"]["drivers"]
    assert len(drivers["rows"][0]) == len(drivers["columns"])
    assert {r["key"] for r in payload["records"]} >= {"wins", "poles", "titles", "team_wins"}

    base = json.loads(db.read_text(encoding="utf-8").split("window.F1DB = ", 1)[1].rstrip().rstrip(";"))
    entries = base["entries"]
    assert len(entries["r"]) == len(entries["d"]) == 6
    drivers = [d[0] for d in base["drivers"]]
    assert all(len(d) == 5 for d in base["drivers"])
    assert dict((d[0], d[4]) for d in base["drivers"])["max_verstappen"] == "Max_Verstappen"
    ver = [i for i, d in enumerate(entries["d"]) if drivers[d] == "max_verstappen"][0]
    assert (entries["f"][ver], entries["pl"][ver], entries["o"][ver]) == (1, 1, 0)
    lec = [i for i, d in enumerate(entries["d"]) if drivers[d] == "leclerc"][0]
    assert entries["o"][lec] == base["outcomes"]["mechanical"]
    # Le sprint de Bakou n'a pas de Grand Prix dans le jeu reduit : il est ignore
    assert base["sprints"] == []


def test_fichiers_bruts_attendus_par_saison():
    from src.data.get_historical_data import season_targets

    assert set(season_targets("1950")) == {"results/results_1950", "standings/drivers_1950"}
    assert set(season_targets("2023")) == {
        "results/results_2023", "standings/drivers_2023", "standings/constructors_2023",
        "qualifying/qualifying_2023", "sprint/sprint_2023",
    }
    assert season_targets("2023")["sprint/sprint_2023"] == "2023/sprint"
