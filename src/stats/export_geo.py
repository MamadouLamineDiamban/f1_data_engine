"""
Prepare les fonds de carte de la page web/stats.html.

    python -m src.stats.export_geo

Telecharge deux jeux de donnees libres, les allege et ecrit web/data/geo.js (window.GEO) :

    land    les terres emergees du globe (Natural Earth 1:110m, domaine public)
    tracks  le trace des circuits (bacinger/f1-circuits, licence MIT), ramene dans un carre de 100 x 100

Le fichier produit est versionne : relancer ce script seulement pour mettre les traces a jour.
"""

import argparse
import json
import math
import urllib.request
from pathlib import Path

import pandas as pd

from src import config

WEB_GEO = config.PROJECT_ROOT / "web" / "data" / "geo.js"
LAND_URL = "https://raw.githubusercontent.com/nvkelso/natural-earth-vector/master/geojson/ne_110m_land.geojson"
TRACKS_URL = "https://raw.githubusercontent.com/bacinger/f1-circuits/master/f1-circuits.geojson"

# Traces dont le circuit Jolpica le plus proche n'est pas le bon (deux circuits au meme endroit)
TRACK_OVERRIDES = {"us-2023": "las_vegas", "at-1969": "red_bull_ring", "es-2026": "madring"}
MAX_DISTANCE_DEG = 0.25

HEADER = (
    "/* Fonds de carte de web/stats.html, produits par python -m src.stats.export_geo.\n"
    "   Terres : Natural Earth 1:110m (domaine public, naturalearthdata.com).\n"
    "   Traces des circuits : github.com/bacinger/f1-circuits,\n"
    "   copyright (c) 2019-2025 Tomislav Bacinger, licence MIT. */\n"
)


def fetch_json(url):
    with urllib.request.urlopen(url, timeout=90) as response:
        return json.load(response)


def fmt(value):
    """Un nombre avec une decimale au plus, sans zero inutile."""
    text = f"{value:.1f}"
    return text[:-2] if text.endswith(".0") else text


def land_path(geojson, min_lat=-60.0):
    """Terres en un seul chemin SVG : x = longitude + 180, y = 90 - latitude. L'Antarctique est laisse de cote."""
    parts = []
    for feature in geojson["features"]:
        geometry = feature["geometry"]
        polygons = [geometry["coordinates"]] if geometry["type"] == "Polygon" else geometry["coordinates"]
        for polygon in polygons:
            ring = polygon[0]
            if max(lat for _, lat in ring) < min_lat:
                continue
            points = []
            for lon, lat in ring:
                point = f"{fmt(lon + 180)} {fmt(90 - max(lat, min_lat))}"
                if not points or points[-1] != point:
                    points.append(point)
            if len(points) >= 3:
                parts.append("M" + "L".join(points) + "Z")
    return "".join(parts)


def track_points(coordinates, size=100.0):
    """Trace ramene dans un carre de cote `size`, nord en haut, proportions conservees."""
    lat0 = sum(lat for _, lat in coordinates) / len(coordinates)
    k = math.cos(math.radians(lat0))
    xs = [lon * k for lon, _ in coordinates]
    ys = [-lat for _, lat in coordinates]
    width, height = max(xs) - min(xs), max(ys) - min(ys)
    scale = size / max(width, height)
    dx, dy = (size - width * scale) / 2, (size - height * scale) / 2
    points = []
    for x, y in zip(xs, ys):
        point = f"{fmt((x - min(xs)) * scale + dx)},{fmt((y - min(ys)) * scale + dy)}"
        if not points or points[-1] != point:
            points.append(point)
    return " ".join(points)


def match_tracks(geojson, circuits):
    """Associe chaque trace au circuit Jolpica le plus proche. `circuits` : circuitId, latitude, longitude."""
    known = {row.circuitId: (float(row.latitude), float(row.longitude)) for row in circuits.itertuples()}
    best = {}
    for feature in geojson["features"]:
        props, coords = feature["properties"], feature["geometry"]["coordinates"]
        lon = sum(c[0] for c in coords) / len(coords)
        lat = sum(c[1] for c in coords) / len(coords)
        circuit_id = TRACK_OVERRIDES.get(props["id"])
        distance = 0.0
        if circuit_id is None:
            circuit_id, distance = min(
                ((cid, math.hypot(lat - clat, lon - clon)) for cid, (clat, clon) in known.items()), key=lambda x: x[1]
            )
        if circuit_id not in known or distance > MAX_DISTANCE_DEG:
            continue
        if circuit_id in best and best[circuit_id][0] <= distance:
            continue
        best[circuit_id] = (distance, {"p": track_points(coords), "m": props.get("length"), "n": props.get("Name")})
    return {cid: track for cid, (_, track) in sorted(best.items())}


def build_geo(land_geojson, tracks_geojson, circuits):
    return {"land": land_path(land_geojson), "tracks": match_tracks(tracks_geojson, circuits)}


def write_geo(geo, path=WEB_GEO):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(HEADER + "window.GEO = " + json.dumps(geo, ensure_ascii=False, separators=(",", ":")) + ";\n")
    return path


def main():
    parser = argparse.ArgumentParser(description="Fonds de carte de web/stats.html")
    parser.add_argument("--land", help="GeoJSON des terres deja telecharge")
    parser.add_argument("--tracks", help="GeoJSON des circuits deja telecharge")
    args = parser.parse_args()
    land = json.loads(Path(args.land).read_text()) if args.land else fetch_json(LAND_URL)
    tracks = json.loads(Path(args.tracks).read_text()) if args.tracks else fetch_json(TRACKS_URL)
    circuits = pd.read_parquet(Path(config.PROCESSED_DATA_DIR) / "circuits.parquet")
    geo = build_geo(land, tracks, circuits)
    path = write_geo(geo)
    print(f"{path} : {len(geo['land']) // 1024} ko de terres, {len(geo['tracks'])} traces de circuits")


if __name__ == "__main__":
    main()
