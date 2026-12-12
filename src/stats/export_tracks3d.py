"""
Prepare la visite en 3D des circuits de web/stats.html.

    python -m src.stats.export_tracks3d

Pour chaque circuit, telecharge avec FastF1 un vrai tour mesure sur la voiture
(position, altitude, vitesse, rapport, frein, DRS) et les numeros officiels des virages,
puis ecrit web/data/tracks3d.js (window.TRACKS3D) : un point tous les 10 metres environ.

Tour retenu : le plus rapide du week-end de la saison la plus recente disponible, toutes
seances confondues (c'est presque toujours celui des qualifications, sauf quand la piste
etait mouillee ce jour-la). Un tour en pneus pluie ne sert qu'en dernier recours, apres la
saison precedente. Seuls les tours au chrono fiable et non annules comptent, et le trace
mesure doit se refermer sur lui-meme.
Rien n'est invente : un circuit sans mesures n'apparait pas dans le fichier.

Saisons disponibles : depuis octobre 2026, l'archive officielle demande un compte F1 TV.
Sans compte, FastF1 lit son propre miroir, qui ne contient que 2021 et 2022 (valeur par
defaut de --seasons). Avec un compte configure dans FastF1, on peut demander d'autres saisons.

Le fichier produit est versionne : relancer ce script seulement pour ajouter des circuits.
"""

import argparse
import json
import math
from pathlib import Path

import numpy as np
import pandas as pd

from src import config

WEB_TRACKS = config.PROJECT_ROOT / "web" / "data" / "tracks3d.js"
STEP = 10.0  # metres entre deux points
SEASONS = (2022, 2021)  # de la preferee a la solution de repli
RAIN_TYRES = {"INTERMEDIATE", "WET"}
SESSIONS = ("Q", "R", "S", "SQ", "FP3", "FP2", "FP1")
SESSION_LABELS = {"Q": "qualifications", "R": "course", "S": "course sprint", "SQ": "course sprint",
                  "FP1": "essais libres 1", "FP2": "essais libres 2", "FP3": "essais libres 3"}  # fmt: skip
MAX_CLOSING_GAP = 120.0  # metres tolerees entre le premier et le dernier point d'un tour

HEADER = (
    "/* Visite 3D des circuits de web/stats.html, produite par python -m src.stats.export_tracks3d.\n"
    "   Mesures : chronometrage F1 lu avec FastF1 (github.com/theOehrly/Fast-F1) ;\n"
    "   numeros des virages : api.multiviewer.app. Un point tous les 10 m environ.\n"
    "   x, y, z : decimetres, en ecarts d'un point au suivant. v : km/h. g : rapport.\n"
    "   b : frein (1 = serre). d : DRS (1 = ouvert). c : [indice du point, numero du virage]. */\n"
)


# ---------- calculs purs (testes sans reseau) ----------


def smooth_loop(values, window):
    """Moyenne glissante sur une boucle fermee (le dernier point precede le premier)."""
    values = np.asarray(values, dtype=float)
    if window <= 1 or len(values) < window:
        return values
    half = window // 2
    padded = np.concatenate([values[-half:], values, values[:half]])
    return np.convolve(padded, np.ones(2 * half + 1) / (2 * half + 1), mode="valid")


def resample_lap(x, y, z, channels, step=STEP):
    """
    Reechantillonne un tour a pas constant le long de la piste.

    x, y, z : positions en metres, dans l'ordre du tour, de la ligne a la ligne.
    channels : {nom: valeurs} mesurees aux memes instants (vitesse, rapport...).
    Retourne (longueur du tour, {x, y, z, canaux}) ; le tour est une boucle fermee,
    le point d'arrivee (confondu avec le depart) n'est pas repete.
    """
    x, y, z = (np.asarray(a, dtype=float) for a in (x, y, z))
    seg = np.hypot(np.diff(x), np.diff(y))
    keep = np.concatenate([[True], seg > 1e-6])  # points en double (voiture immobile ou mesure repetee)
    x, y, z = x[keep], y[keep], z[keep]
    dist = np.concatenate([[0.0], np.cumsum(np.hypot(np.diff(x), np.diff(y)))])
    # la boucle se referme sur le premier point
    closing = math.hypot(x[0] - x[-1], y[0] - y[-1])
    length = float(dist[-1] + closing)
    count = max(8, round(length / step))
    targets = np.arange(count) * (length / count)
    xs = np.concatenate([x, [x[0]]])
    ys = np.concatenate([y, [y[0]]])
    zs = np.concatenate([z, [z[0]]])
    ds = np.concatenate([dist, [length]])
    out = {"x": np.interp(targets, ds, xs), "y": np.interp(targets, ds, ys), "z": np.interp(targets, ds, zs)}
    for name, values in channels.items():
        values = np.asarray(values, dtype=float)[keep]
        out[name] = np.interp(targets, ds, np.concatenate([values, [values[0]]]))
    return length, out


def runs(flags, min_len=1):
    """Suites de valeurs vraies sur une boucle : liste de (debut, longueur). Une suite peut passer la ligne."""
    flags = [bool(f) for f in flags]
    n = len(flags)
    if all(flags):
        return [(0, n)]
    if not any(flags):
        return []
    start = next(i for i in range(n) if flags[i] and not flags[i - 1])
    found, i = [], 0
    while i < n:
        j = (start + i) % n
        if flags[j]:
            length = 1
            while flags[(j + length) % n]:
                length += 1
            if length >= min_len:
                found.append((j, length))
            i += length
        else:
            i += 1
    return sorted(found)


def nearest_point(xs, ys, px, py):
    """Indice du point de la piste le plus proche de (px, py)."""
    return int(np.argmin((np.asarray(xs) - px) ** 2 + (np.asarray(ys) - py) ** 2))


def lap_facts(points, length, throttle=None):
    """Chiffres du tour, tous tires des mesures : pointe, point le plus lent, denivele, freinages..."""
    v = np.asarray(points["v"], dtype=float)
    z = np.asarray(points["z"], dtype=float)
    gears = [int(g) for g in points["g"]]
    n = len(v)
    step = length / n
    braking = runs(points["b"], min_len=2)
    facts = {
        "vmax": [int(round(v.max())), int(v.argmax())],
        "vmin": [int(round(v.min())), int(v.argmin())],
        "dz": round(float(z.max() - z.min()), 1),
        "zmax": int(z.argmax()),
        "zmin": int(z.argmin()),
        "brakes": len(braking),
        "brake_m": int(round(sum(length_ for _, length_ in braking) * step)),
        "drs": len(runs(points["d"], min_len=3)),
        "shifts": sum(1 for i in range(n) if gears[i] != gears[i - 1]),
    }
    if throttle is not None:
        facts["full"] = int(round(100 * float(np.mean(np.asarray(throttle) >= 98))))
    return facts


def deltas(values):
    """Premiere valeur puis ecarts successifs : les nombres restent petits dans le fichier."""
    values = [int(v) for v in values]
    return values[:1] + [b - a for a, b in zip(values, values[1:])]


def encode_track(meta, length, points, corners, facts):
    """Met un tour au format du fichier. points : x, y, z en metres, v, g, b, d ; corners : [(indice, numero)]."""
    x0, y0 = float(np.mean(points["x"])), float(np.mean(points["y"]))
    z0 = float(np.min(points["z"]))
    return {
        **meta,
        "len": int(round(length)),
        "n": len(points["x"]),
        "x": deltas(np.round((np.asarray(points["x"]) - x0) * 10)),
        "y": deltas(np.round((np.asarray(points["y"]) - y0) * 10)),
        "z": deltas(np.round((np.asarray(points["z"]) - z0) * 10)),
        "v": [int(round(float(s))) for s in points["v"]],
        "g": "".join(str(int(g)) for g in points["g"]),
        "b": "".join("1" if b else "0" for b in points["b"]),
        "d": "".join("1" if d else "0" for d in points["d"]),
        "c": [[int(i), str(label)] for i, label in corners],
        "k": facts,
    }


def build_track(meta, telemetry, corners, step=STEP):
    """
    Construit un circuit a partir de la telemetrie d'un tour.

    telemetry : colonnes X, Y, Z (decimetres), Speed, nGear, Brake, DRS, Throttle.
    corners : colonnes X, Y (decimetres), Number, Letter.
    """
    channels = {
        "v": telemetry["Speed"].to_numpy(dtype=float),
        "g": telemetry["nGear"].to_numpy(dtype=float),
        "b": telemetry["Brake"].to_numpy(dtype=float),
        "d": (telemetry["DRS"].to_numpy(dtype=float) >= 10).astype(float),
        "t": telemetry["Throttle"].to_numpy(dtype=float),
    }
    length, pts = resample_lap(
        telemetry["X"].to_numpy(dtype=float) / 10,
        telemetry["Y"].to_numpy(dtype=float) / 10,
        telemetry["Z"].to_numpy(dtype=float) / 10,
        channels,
        step,
    )
    pts["x"], pts["y"] = smooth_loop(pts["x"], 3), smooth_loop(pts["y"], 3)
    pts["z"] = smooth_loop(pts["z"], 9)  # l'altitude mesuree tremble : lissee sur 90 m
    pts["g"] = np.clip(np.round(pts["g"]), 1, 8)
    pts["b"] = pts["b"] >= 0.5
    pts["d"] = pts["d"] >= 0.5
    throttle = pts.pop("t")
    marks = []
    for row in corners.itertuples():
        index = nearest_point(pts["x"], pts["y"], float(row.X) / 10, float(row.Y) / 10)
        marks.append((index, f"{int(row.Number)}{str(row.Letter or '').strip()}"))
    marks.sort()
    return encode_track(meta, length, pts, marks, lap_facts(pts, length, throttle))


def write_tracks(tracks, path=WEB_TRACKS):
    """Un circuit par ligne, pour que les differences restent lisibles dans git."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        json.dumps(cid, ensure_ascii=False) + ":" + json.dumps(tracks[cid], ensure_ascii=False, separators=(",", ":"))
        for cid in sorted(tracks)
    ]
    path.write_text(HEADER + "window.TRACKS3D = {\n" + ",\n".join(lines) + "\n};\n", encoding="utf-8")
    return path


# ---------- telechargement (FastF1, reseau requis) ----------


def valid_laps(laps):
    """Tours qui comptent : chrono present et fiable, tour non annule. Du plus rapide au plus lent."""
    laps = laps[laps["LapTime"].notna()]
    if "IsAccurate" in laps.columns:
        laps = laps[laps["IsAccurate"] == True]  # noqa: E712 - colonne pandas avec des valeurs manquantes
    if "Deleted" in laps.columns:
        laps = laps[laps["Deleted"] != True]  # noqa: E712
    return laps.sort_values("LapTime")


def closes(telemetry, max_gap=MAX_CLOSING_GAP):
    """Un tour complet finit ou il a commence : sinon les mesures sont tronquees (X, Y en decimetres)."""
    x, y = telemetry["X"].to_numpy(dtype=float), telemetry["Y"].to_numpy(dtype=float)
    return math.hypot(x[0] - x[-1], y[0] - y[-1]) / 10 <= max_gap


def is_wet(lap):
    return str(lap.get("Compound", "")).upper() in RAIN_TYRES


def rank_sessions(bests):
    """
    Ordre dans lequel essayer les seances d'un week-end.

    bests : [(seance, chrono du meilleur tour valable, pneus pluie ?)]. Un tour sec passe avant un tour
    en pneus pluie, puis le plus rapide d'abord : c'est le meilleur tour du week-end qu'on cherche.
    """
    return [kind for kind, _, _ in sorted(bests, key=lambda best: (bool(best[2]), best[1]))]


def session_best(session):
    """Le meilleur tour valable d'une seance, sans telecharger ses mesures : (chrono, pneus pluie ?) ou None."""
    try:
        session.load(laps=True, telemetry=False, weather=False, messages=True)
        laps = valid_laps(session.laps)
    except Exception:  # noqa: BLE001 - seance absente de l'archive
        return None
    if laps.empty:
        return None
    lap = laps.iloc[0]
    return lap["LapTime"], is_wet(lap)


def fastest_lap(session):
    """Le tour valable le plus rapide de la seance avec ses mesures completes : (tour, mesures, rang) ou None."""
    try:
        session.load(laps=True, telemetry=True, weather=False, messages=True)
        laps = valid_laps(session.laps)
    except Exception:  # noqa: BLE001 - seance absente de l'archive
        return None
    for rank, (_, lap) in enumerate(laps.head(5).iterrows(), start=1):
        try:
            telemetry = lap.get_telemetry()
        except Exception:  # noqa: BLE001 - mesures manquantes pour ce tour
            continue
        needed = telemetry[["X", "Y", "Z", "Speed", "nGear", "Brake", "DRS", "Throttle"]]
        if len(needed) > 100 and not needed.isna().any().any() and closes(needed):
            return lap, needed, rank
    return None


def choose_lap(year, round_number):
    """Le meilleur tour du week-end, toutes seances confondues, pour lequel les mesures existent."""
    import fastf1

    bests = []
    for kind in SESSIONS:
        try:
            best = session_best(fastf1.get_session(year, round_number, kind))
        except Exception:  # noqa: BLE001 - pas de telle seance ce week-end (format sprint)
            continue
        if best is not None:
            bests.append((kind, *best))
    for position, kind in enumerate(rank_sessions(bests)):
        session = fastf1.get_session(year, round_number, kind)
        found = fastest_lap(session)
        if found is None:
            continue
        lap, telemetry, rank = found
        return {"lap": lap, "telemetry": telemetry, "session": session, "kind": kind, "wet": is_wet(lap),
                "best": position == 0 and rank == 1}  # fmt: skip
    return None


def describe(entry, year, known_drivers, known_teams):
    """Qui a fait ce tour, quand, en combien de temps."""
    lap, session = entry["lap"], entry["session"]
    info = session.get_driver(lap["Driver"])
    millis = lambda value: None if pd.isna(value) else int(round(value.total_seconds() * 1000))  # noqa: E731
    driver_id, team_id = info.get("DriverId"), info.get("TeamId")
    return {
        "year": int(year),
        "ses": SESSION_LABELS.get(entry["kind"], entry["kind"]),
        "wet": bool(entry["wet"]),
        "best": bool(entry["best"]),
        "drv": driver_id if driver_id in known_drivers else None,
        "name": info.get("FullName") or lap["Driver"],
        "team": info.get("TeamName") or lap.get("Team"),
        "teamId": team_id if team_id in known_teams else None,
        "t": millis(lap["LapTime"]),
        "s": [millis(lap.get(f"Sector{i}Time")) for i in (1, 2, 3)],
        "tyre": str(lap.get("Compound", "") or "").upper() or None,
    }


def main():
    parser = argparse.ArgumentParser(description="Ecrit web/data/tracks3d.js (un vrai tour mesure par circuit).")
    parser.add_argument("--out", default=str(WEB_TRACKS), help="fichier produit")
    parser.add_argument("--seasons", type=int, nargs="+", default=list(SEASONS), help="de la preferee au repli")
    parser.add_argument("--only", nargs="+", help="limiter a ces circuits (circuitId)")
    args = parser.parse_args()

    config.enable_fastf1_cache()
    results = pd.read_parquet(Path(config.PROCESSED_DATA_DIR) / "results.parquet")
    known_drivers, known_teams = set(results["driverId"]), set(results["constructorId"])
    rounds = results.drop_duplicates(["season", "round"])[["season", "round", "circuitId"]]

    tracks = {}
    for year in args.seasons:
        for row in rounds[rounds["season"] == year].sort_values("round").itertuples():
            cid = row.circuitId
            if args.only and cid not in args.only:
                continue
            if cid in tracks and not tracks[cid]["wet"]:
                continue
            entry = choose_lap(year, int(row.round))
            if entry is None:
                print(f"{year} manche {row.round} ({cid}) : pas de mesures")
                continue
            if cid in tracks and entry["wet"]:
                continue
            try:
                corners = entry["session"].get_circuit_info().corners
            except Exception:  # noqa: BLE001 - numeros des virages indisponibles
                corners = pd.DataFrame(columns=["X", "Y", "Number", "Letter"])
            meta = describe(entry, year, known_drivers, known_teams)
            tracks[cid] = build_track(meta, entry["telemetry"], corners)
            t = tracks[cid]
            note = "" if t["best"] else ", pas le meilleur tour du week-end"
            print(f"{year} {cid} : {t['name']} en {t['ses']}, {t['len']} m, {len(t['c'])} virages{note}")
    path = write_tracks(tracks, args.out)
    print(f"{len(tracks)} circuits ecrits dans {path} ({path.stat().st_size // 1024} ko)")


if __name__ == "__main__":
    main()
