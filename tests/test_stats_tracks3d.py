"""Visite 3D des circuits : un tour mesuré devient une boucle de points réguliers, sans rien inventer."""

import json
import math

import numpy as np
import pandas as pd

from src.stats import export_tracks3d as t3


def circle_lap(radius=300.0, samples=400, hill=20.0):
    """Un tour de cercle, sens inverse des aiguilles, avec une bosse ; mesures en décimètres comme FastF1."""
    angle = np.linspace(0, 2 * math.pi, samples, endpoint=False)
    speed = 200 + 100 * np.cos(angle)
    return pd.DataFrame({
        "X": radius * np.cos(angle) * 10,
        "Y": radius * np.sin(angle) * 10,
        "Z": hill * (1 - np.cos(angle)) / 2 * 10,
        "Speed": speed,
        "nGear": np.where(speed > 200, 7, 4),
        "Brake": (angle > 1.0) & (angle < 1.5),
        "DRS": np.where(angle > 5.0, 12, 8),
        "Throttle": np.where(speed > 200, 100, 40),
    })  # fmt: skip


CORNERS = pd.DataFrame({"X": [0.0, -3000.0], "Y": [3000.0, 0.0], "Number": [1, 2], "Letter": ["", "A"]})
META = {"year": 2022, "ses": "qualifications", "name": "Pilote Test", "t": 60000}


def decode(values):
    return np.cumsum(values) / 10


def load(path):
    text = path.read_text(encoding="utf-8")
    return json.loads(text[text.index("window.TRACKS3D = ") + len("window.TRACKS3D = "):].rstrip().rstrip(";"))


def test_resample_gives_a_closed_loop_with_regular_steps():
    lap = circle_lap()
    length, pts = t3.resample_lap(lap["X"] / 10, lap["Y"] / 10, lap["Z"] / 10, {"v": lap["Speed"]}, step=10)
    assert abs(length - 2 * math.pi * 300) < 2
    steps = np.hypot(np.diff(pts["x"]), np.diff(pts["y"]))
    assert len(pts["x"]) == round(length / 10) and steps.max() - steps.min() < 0.05
    closing = math.hypot(pts["x"][0] - pts["x"][-1], pts["y"][0] - pts["y"][-1])
    assert abs(closing - steps.mean()) < 0.05  # le dernier point précède le premier d'un pas
    assert 99 < pts["v"].min() < 101 and 299 < pts["v"].max() <= 300


def test_resample_ignores_repeated_positions():
    x, y = [0, 0, 100, 100, 0], [0, 0, 0, 100, 100]
    length, pts = t3.resample_lap(x, y, [0] * 5, {"v": [10, 20, 30, 40, 50]}, step=50)
    assert length == 400 and len(pts["x"]) == 8
    assert not np.isnan(pts["v"]).any()


def test_runs_wrap_around_the_start_line():
    assert t3.runs([1, 1, 0, 0, 1, 0, 1]) == [(4, 1), (6, 3)]
    assert t3.runs([1, 1, 0, 0, 1, 0, 1], min_len=2) == [(6, 3)]
    assert t3.runs([0, 0, 0]) == [] and t3.runs([1, 1, 1]) == [(0, 3)]


def test_build_track_keeps_the_measures_and_places_the_corners():
    track = t3.build_track(dict(META), circle_lap(), CORNERS)
    n = track["n"]
    assert track["len"] == round(2 * math.pi * 300, -1) or abs(track["len"] - 2 * math.pi * 300) < 3
    assert len(track["x"]) == len(track["y"]) == len(track["z"]) == len(track["v"]) == n
    assert len(track["g"]) == len(track["b"]) == len(track["d"]) == n
    x, y, z = decode(track["x"]), decode(track["y"]), decode(track["z"])
    assert abs(np.hypot(x, y).mean() - 300) < 1.5  # le cercle n'est ni déformé ni retourné
    assert x[0] > 290 and y[n // 4] > 290  # départ à l'est, puis vers le nord : le sens du tour est gardé
    assert z.min() == 0 and 18 < z.max() <= 20
    assert set(track["g"]) == {"4", "7"} and set(track["b"]) == {"0", "1"}
    labels = dict((label, index) for index, label in track["c"])
    assert abs(labels["1"] - n / 4) <= 1 and abs(labels["2A"] - n / 2) <= 1
    assert track["name"] == "Pilote Test" and track["year"] == 2022


def test_lap_facts_come_from_the_measures_only():
    track = t3.build_track(dict(META), circle_lap(), CORNERS)
    k, n = track["k"], track["n"]
    assert k["vmax"][0] == 300 and k["vmax"][1] in (0, n - 1)
    assert k["vmin"][0] == 100 and abs(k["vmin"][1] - n / 2) <= 1
    assert 18 < k["dz"] <= 20 and abs(k["zmax"] - n / 2) <= 2
    assert k["brakes"] == 1 and 140 <= k["brake_m"] <= 160  # un demi-radian sur un rayon de 300 m
    assert k["drs"] == 1 and k["shifts"] == 2
    assert 45 <= k["full"] <= 55


def test_valid_laps_drop_unreliable_and_deleted_laps():
    laps = pd.DataFrame({
        "Driver": ["AAA", "BBB", "CCC", "DDD"],
        "LapTime": pd.to_timedelta([73.6, 88.2, 88.3, None], unit="s"),
        "IsAccurate": [False, True, True, True],
        "Deleted": [None, True, None, None],
    })  # fmt: skip
    assert list(t3.valid_laps(laps)["Driver"]) == ["CCC"]


def test_closes_refuses_a_truncated_lap():
    lap = circle_lap()
    assert t3.closes(lap)
    assert not t3.closes(lap.iloc[: len(lap) // 2])


def test_rank_sessions_looks_for_the_best_dry_lap_of_the_weekend():
    bests = [("Q", pd.Timedelta(seconds=109.4), False), ("FP2", pd.Timedelta(seconds=102.6), False),
             ("FP3", pd.Timedelta(seconds=98.0), True), ("R", pd.Timedelta(seconds=106.5), False)]  # fmt: skip
    assert t3.rank_sessions(bests) == ["FP2", "R", "Q", "FP3"]
    assert t3.rank_sessions([]) == []


def test_write_tracks_produces_a_script_the_page_can_load(tmp_path):
    track = t3.build_track(dict(META), circle_lap(), CORNERS)
    path = t3.write_tracks({"cercle": track}, tmp_path / "tracks3d.js")
    text = path.read_text(encoding="utf-8")
    assert text.startswith("/*") and "FastF1" in text
    assert load(path) == {"cercle": track}
