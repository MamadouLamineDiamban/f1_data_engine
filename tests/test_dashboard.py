"""Tableau de bord : calculs sur la course de demonstration et export pour le front web, sans reseau."""

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.dashboard import data, export

ROOT = Path(__file__).parent.parent


@pytest.fixture(scope="module")
def laps():
    return data.make_demo_laps()


def test_demo_format_et_determinisme(laps):
    assert list(laps.columns) == data.LAP_COLUMNS
    assert len(laps) == len(data.DEMO_GRID) * data.DEMO_TOTAL_LAPS
    pd.testing.assert_frame_equal(laps, data.make_demo_laps())


def test_ecarts(laps):
    gaps = data.compute_gaps(laps)
    par_tour = gaps.groupby("LapNumber")
    # Un seul leader par tour, a 0 s, et des ecarts positifs
    assert (par_tour["Gap_s"].min() == 0).all()
    assert (gaps["Gap_s"] >= 0).all()
    # Les positions de chaque tour vont de 1 a n
    for _, g in par_tour:
        assert sorted(g["Position"]) == list(range(1, len(g) + 1))
    # L'ordre d'arrivee est celui du dernier tour
    dernier = gaps[gaps["LapNumber"] == data.DEMO_TOTAL_LAPS]
    assert dernier.sort_values("Position")["Driver"].tolist() == data.finishing_order(laps)


def test_relais_couvrent_la_course(laps):
    stints = data.compute_stints(laps)
    assert (stints.groupby("Driver")["Laps"].sum() == data.DEMO_TOTAL_LAPS).all()
    attendus = {d: [c for c, _ in s] for (d, _), s in zip(data.DEMO_GRID, data.DEMO_STRATEGIES)}
    assert stints.groupby("Driver")["Compound"].apply(list).to_dict() == attendus


def test_arrets(laps):
    stops = data.compute_pit_stops(laps)
    assert len(stops) == sum(len(s) - 1 for s in data.DEMO_STRATEGIES)
    assert stops["PitLane_s"].between(15, 40).all()
    summary = data.team_pit_summary(stops)
    assert summary["Median_s"].is_monotonic_increasing
    assert summary["Stops"].sum() == len(stops)


def test_arret_sans_sortie_ignore(laps):
    """Un pilote qui rentre aux stands au dernier tour (abandon) n'a pas de duree d'arret."""
    one = laps[laps["Driver"] == "ALV"].copy()
    one.loc[one.index[-1], "PitIn_s"] = one["LapEnd_s"].iloc[-1]
    assert len(data.compute_pit_stops(one)) == 1


def test_normalisation_fastf1():
    td = pd.to_timedelta
    raw = pd.DataFrame(
        {
            "Driver": ["AAA", "AAA"],
            "Team": ["X", "X"],
            "LapNumber": [2.0, 1.0],
            "LapTime": td([91.5, np.nan], unit="s"),
            "Time": td([3700.0, 3608.5], unit="s"),
            "Stint": [1.0, 1.0],
            "Compound": ["soft", None],
            "TyreLife": [2.0, 1.0],
            "PitInTime": td([np.nan, np.nan], unit="s"),
            "PitOutTime": td([np.nan, 3500.0], unit="s"),
        }
    )
    out = data.normalize_fastf1_laps(raw)
    assert list(out.columns) == data.LAP_COLUMNS
    assert out["LapNumber"].tolist() == [1, 2]
    assert out["Compound"].tolist() == ["UNKNOWN", "SOFT"]
    assert out.at[1, "LapTime_s"] == pytest.approx(91.5)
    assert out.at[0, "PitOut_s"] == pytest.approx(3500.0)


def test_arrets_saison():
    pitstops = pd.DataFrame(
        {
            "season": [2023, 2023, 2023, 2022],
            "round": [1, 1, 1, 1],
            "driverId": ["a", "b", "c", "a"],
            "duration_seconds": [22.0, 900.0, 23.0, 21.0],
        }
    )
    results = pd.DataFrame(
        {
            "season": [2023, 2023, 2022],
            "round": [1, 1, 1],
            "driverId": ["a", "b", "a"],
            "constructor_name": ["Rouge", "Bleu", "Rouge"],
        }
    )
    stops = data.season_pit_stops(pitstops, results, 2023)
    assert stops["duration_seconds"].tolist() == [22.0, 23.0]  # 900 s (drapeau rouge) ecarte
    assert stops["Team"].tolist() == ["Rouge", "Inconnue"]


def _read_race_js(path):
    text = Path(path).read_text(encoding="utf-8")
    assert "window.RACE = " in text
    return json.loads(text[text.index("=") + 1 : text.rindex(";")])


def test_export_demo(laps):
    payload = export.build_payload(laps, "Demo", demo=True)
    n = data.DEMO_TOTAL_LAPS
    assert payload["laps"] == n and payload["demo"] is True
    assert payload["order"] == data.finishing_order(laps)
    assert all(len(payload["gaps"][d]) == n and len(payload["pos"][d]) == n for d in payload["order"])
    assert payload["pos"][payload["order"][0]][-1] == 1
    assert len(payload["stops"]) == len(data.compute_pit_stops(laps))
    assert "season" not in payload


def test_export_abandon_donne_des_trous(laps):
    """Apres un abandon, le pilote n'a plus ni ecart ni position (null dans le JSON)."""
    cut = laps[~((laps["Driver"] == "ALV") & (laps["LapNumber"] > 30))]
    payload = export.build_payload(cut, "Abandon")
    assert payload["gaps"]["ALV"][29] is not None
    assert payload["gaps"]["ALV"][30:] == [None] * (data.DEMO_TOTAL_LAPS - 30)
    assert payload["order"][-1] == "ALV"


def test_write_et_relire(tmp_path, laps):
    out = export.write_payload(export.build_payload(laps, "Demo", demo=True), tmp_path / "data" / "race.js")
    assert _read_race_js(out)["name"] == "Demo"
    assert not list(out.parent.glob("*.tmp"))


def test_main_demo(tmp_path):
    out = export.main(["--out", str(tmp_path / "race.js")])
    assert _read_race_js(out)["demo"] is True


def test_course_demo_du_depot_a_jour():
    """web/data/race.js (versionne) doit etre l'export actuel de la course de demonstration."""
    attendu = export.build_payload(data.make_demo_laps(), "Grand Prix de démonstration", demo=True)
    assert _read_race_js(ROOT / "web" / "data" / "race.js") == json.loads(json.dumps(attendu))


def test_front_charge_la_course():
    html = (ROOT / "web" / "index.html").read_text(encoding="utf-8")
    assert '<script src="data/race.js"></script>' in html
    for vue in ("v-ecarts", "v-pneus", "v-arrets"):
        assert f'id="{vue}"' in html


def test_resume_saison(tmp_path):
    assert export.season_pit_summary(2023, tmp_path) is None
    pd.DataFrame(
        {
            "season": [2023, 2023, 2023],
            "round": [1, 1, 2],
            "driverId": ["a", "b", "a"],
            "duration_seconds": [22.1, 23.4, 21.9],
        }
    ).to_parquet(tmp_path / "pitstops.parquet")
    pd.DataFrame(
        {
            "season": [2023, 2023, 2023],
            "round": [1, 1, 2],
            "driverId": ["a", "b", "a"],
            "constructor_name": ["Rouge", "Bleu", "Rouge"],
        }
    ).to_parquet(tmp_path / "results.parquet")
    summary = export.season_pit_summary(2023, tmp_path)
    assert summary["year"] == 2023
    assert summary["teams"][0] == {"t": "Rouge", "n": 2, "med": 22.0, "best": 21.9}
    assert export.season_pit_summary(2024, tmp_path) is None
