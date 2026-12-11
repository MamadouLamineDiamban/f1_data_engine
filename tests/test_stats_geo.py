"""Fonds de carte de la page de stats : terres du globe et tracés des circuits."""

import json

import pandas as pd

from src.stats import export_geo

LAND = {
    "features": [
        {"geometry": {"type": "Polygon", "coordinates": [[[0, 0], [10, 0], [10, 10], [0, 0]]]}},
        {"geometry": {"type": "MultiPolygon", "coordinates": [[[[-20, 40], [-10, 40], [-10, 50], [-20, 40]]]]}},
        {"geometry": {"type": "Polygon", "coordinates": [[[0, -80], [10, -80], [10, -70], [0, -80]]]}},
    ]
}
TRACKS = {
    "features": [
        {
            "properties": {"id": "xx-2000", "Name": "Circuit test", "length": 4000},
            "geometry": {
                "type": "LineString",
                "coordinates": [[7.40, 43.70], [7.44, 43.70], [7.44, 43.72], [7.40, 43.70]],
            },
        },
        {
            "properties": {"id": "yy-2000", "Name": "Trop loin", "length": 1000},
            "geometry": {"type": "LineString", "coordinates": [[100.0, 0.0], [100.1, 0.0], [100.1, 0.1], [100.0, 0.0]]},
        },
    ]
}
CIRCUITS = pd.DataFrame({"circuitId": ["monaco", "monza"], "latitude": [43.73, 45.62], "longitude": [7.42, 9.28]})


def test_land_path_drops_antarctica_and_shifts_coordinates():
    path = export_geo.land_path(LAND)
    assert path.count("M") == 2
    assert path.startswith("M180 90L190 90L190 80")
    assert "M160 50L170 50L170 40" in path


def test_track_is_matched_to_nearest_circuit_and_fits_the_square():
    tracks = export_geo.match_tracks(TRACKS, CIRCUITS)
    assert list(tracks) == ["monaco"]
    track = tracks["monaco"]
    assert track["m"] == 4000 and track["n"] == "Circuit test"
    points = [tuple(float(v) for v in p.split(",")) for p in track["p"].split(" ")]
    assert min(x for x, _ in points) == 0 and max(x for x, _ in points) == 100
    assert all(0 <= y <= 100 for _, y in points)
    # le nord est en haut : le point le plus au nord a le plus petit y
    assert points[2][1] < points[0][1]


def test_write_geo_produces_a_script_the_page_can_load(tmp_path):
    geo = export_geo.build_geo(LAND, TRACKS, CIRCUITS)
    path = export_geo.write_geo(geo, tmp_path / "geo.js")
    text = path.read_text()
    assert text.startswith("/*") and "licence MIT" in text
    body = text[text.index("window.GEO = ") + len("window.GEO = "):].rstrip().rstrip(";")
    assert json.loads(body) == geo


def test_versioned_geo_file_has_land_and_tracks():
    text = export_geo.WEB_GEO.read_text()
    geo = json.loads(text[text.index("window.GEO = ") + len("window.GEO = "):].rstrip().rstrip(";"))
    assert len(geo["land"]) > 10_000
    assert {"monaco", "monza", "spa", "silverstone"} <= set(geo["tracks"])
