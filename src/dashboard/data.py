"""
Donnees du tableau de bord, sans Streamlit : tout ce qui est ici est testable.

Toutes les pages travaillent sur un meme format de tours ("laps"), une ligne par
pilote et par tour :

    Driver      code pilote (str)
    Team        equipe (str)
    LapNumber   numero du tour (int, a partir de 1)
    LapTime_s   duree du tour en secondes (float, NaN si inconnue)
    LapEnd_s    heure de session a la fin du tour, en secondes (float)
    Stint       numero de relais (int, a partir de 1)
    Compound    gomme (SOFT, MEDIUM, HARD, INTERMEDIATE, WET)
    TyreLife    age du train de pneus en tours (float)
    PitIn_s     heure d'entree aux stands sur ce tour, sinon NaN
    PitOut_s    heure de sortie des stands sur ce tour, sinon NaN

Deux sources produisent ce format : FastF1 (load_fastf1_laps) et une course de
demonstration synthetique (make_demo_laps), utilisee quand le reseau est
indisponible et par les tests.
"""

import numpy as np
import pandas as pd

LAP_COLUMNS = [
    "Driver",
    "Team",
    "LapNumber",
    "LapTime_s",
    "LapEnd_s",
    "Stint",
    "Compound",
    "TyreLife",
    "PitIn_s",
    "PitOut_s",
]

COMPOUND_ORDER = ["SOFT", "MEDIUM", "HARD", "INTERMEDIATE", "WET"]

# Pilotes et equipes fictifs : la course de demonstration ne doit pas passer pour une vraie course.
DEMO_GRID = [
    ("ALV", "Aurora"),
    ("BRN", "Aurora"),
    ("CAS", "Boreal"),
    ("DUV", "Boreal"),
    ("EKO", "Cobalt"),
    ("FAR", "Cobalt"),
    ("GIL", "Dune"),
    ("HAS", "Dune"),
    ("IRO", "Ember"),
    ("JUN", "Ember"),
]
DEMO_TOTAL_LAPS = 52
# Strategies : (gomme, nombre de tours) par relais
DEMO_STRATEGIES = [
    [("MEDIUM", 20), ("HARD", 32)],
    [("SOFT", 14), ("HARD", 38)],
    [("MEDIUM", 24), ("HARD", 28)],
    [("SOFT", 12), ("MEDIUM", 20), ("SOFT", 20)],
    [("MEDIUM", 18), ("HARD", 34)],
    [("HARD", 30), ("MEDIUM", 22)],
    [("SOFT", 15), ("HARD", 22), ("SOFT", 15)],
    [("MEDIUM", 22), ("HARD", 30)],
    [("HARD", 34), ("SOFT", 18)],
    [("SOFT", 13), ("MEDIUM", 19), ("MEDIUM", 20)],
]
# Ecart de base (s/tour) et degradation (s/tour d'age) par gomme
_COMPOUND_PACE = {"SOFT": (0.0, 0.085), "MEDIUM": (0.45, 0.05), "HARD": (0.85, 0.03)}


def make_demo_laps(seed=7):
    """Course synthetique deterministe (10 pilotes fictifs, 52 tours) au format LAP_COLUMNS."""
    rng = np.random.default_rng(seed)
    base_lap = 92.0
    team_pace = {team: i * 0.12 for i, team in enumerate(dict.fromkeys(t for _, t in DEMO_GRID))}
    rows = []
    for grid_pos, ((driver, team), strategy) in enumerate(zip(DEMO_GRID, DEMO_STRATEGIES)):
        assert sum(n for _, n in strategy) == DEMO_TOTAL_LAPS
        driver_pace = team_pace[team] + rng.normal(0, 0.08)
        clock = 3600.0 + grid_pos * 0.25  # depart a 1 h de session, decale par place sur la grille
        lap_number = 0
        last_pit_in = np.nan
        for stint_idx, (compound, n_laps) in enumerate(strategy, start=1):
            offset, wear = _COMPOUND_PACE[compound]
            for age in range(1, n_laps + 1):
                lap_number += 1
                fuel = 0.055 * (DEMO_TOTAL_LAPS - lap_number)  # la voiture s'allege
                lap_time = base_lap + driver_pace + offset + wear * age + fuel + rng.normal(0, 0.25)
                if lap_number == 1:
                    lap_time += 4.0 + grid_pos * 0.15
                pit_in = pit_out = np.nan
                is_last_of_stint = age == n_laps and stint_idx < len(strategy)
                is_first_of_stint = age == 1 and stint_idx > 1
                if is_first_of_stint:
                    # Temps dans la voie des stands : ~19,5 s de roulage + immobilisation, parfois un arret rate
                    stop = 2.4 + abs(rng.normal(0, 0.35)) + (3.5 if rng.random() < 0.08 else 0.0)
                    lane = 19.5 + stop
                    pit_out = last_pit_in + lane
                    lap_time += lane - 10.0  # perte nette par rapport a un tour sans arret
                if is_last_of_stint:
                    lap_time += 2.0  # ralentissement a l'entree des stands
                clock += lap_time
                if is_last_of_stint:
                    pit_in = last_pit_in = clock - 6.0  # entree dans la voie avant la ligne
                rows.append(
                    {
                        "Driver": driver,
                        "Team": team,
                        "LapNumber": lap_number,
                        "LapTime_s": lap_time,
                        "LapEnd_s": clock,
                        "Stint": stint_idx,
                        "Compound": compound,
                        "TyreLife": float(age),
                        "PitIn_s": pit_in,
                        "PitOut_s": pit_out,
                    }
                )
    return pd.DataFrame(rows, columns=LAP_COLUMNS)


def load_fastf1_laps(year, round_num, session_type="R"):
    """Charge les tours d'une session FastF1 et les ramene au format LAP_COLUMNS (necessite le reseau)."""
    import fastf1

    from src.config import enable_fastf1_cache

    enable_fastf1_cache()
    session = fastf1.get_session(year, round_num, session_type)
    session.load(laps=True, telemetry=False, weather=False, messages=False)
    return normalize_fastf1_laps(session.laps)


def normalize_fastf1_laps(laps):
    """Convertit un tableau de tours FastF1 (timedelta) au format LAP_COLUMNS."""

    def seconds(col):
        return pd.to_timedelta(laps[col]).dt.total_seconds()

    out = pd.DataFrame(
        {
            "Driver": laps["Driver"].astype(str),
            "Team": laps["Team"].astype(str),
            "LapNumber": laps["LapNumber"].astype(int),
            "LapTime_s": seconds("LapTime"),
            "LapEnd_s": seconds("Time"),
            "Stint": laps["Stint"].fillna(0).astype(int),
            "Compound": laps["Compound"].fillna("UNKNOWN").astype(str).str.upper(),
            "TyreLife": laps["TyreLife"].astype(float),
            "PitIn_s": seconds("PitInTime"),
            "PitOut_s": seconds("PitOutTime"),
        }
    )
    return out.sort_values(["Driver", "LapNumber"]).reset_index(drop=True)


def finishing_order(laps):
    """Pilotes dans l'ordre d'arrivee : plus de tours d'abord, puis heure de fin la plus tot."""
    last = laps.groupby("Driver").agg(laps_done=("LapNumber", "max"), end=("LapEnd_s", "max"))
    return last.sort_values(["laps_done", "end"], ascending=[False, True]).index.tolist()


def compute_gaps(laps):
    """
    Ecart au leader (s) a la fin de chaque tour.

    Le leader d'un tour est le premier a le boucler : l'ecart d'un pilote est son
    heure de fin de tour moins celle du leader sur ce meme tour. Ajoute aussi la
    position en piste a la fin du tour.
    """
    df = laps[["Driver", "Team", "LapNumber", "LapEnd_s"]].dropna(subset=["LapEnd_s"]).copy()
    leader_time = df.groupby("LapNumber")["LapEnd_s"].transform("min")
    df["Gap_s"] = df["LapEnd_s"] - leader_time
    df["Position"] = df.groupby("LapNumber")["LapEnd_s"].rank(method="first").astype(int)
    return df.sort_values(["LapNumber", "Position"]).reset_index(drop=True)


def compute_stints(laps):
    """Un relais par ligne : gomme, premier et dernier tour, longueur, rythme median (hors tours de stand)."""
    df = laps.copy()
    clean = df["PitIn_s"].isna() & df["PitOut_s"].isna() & (df["LapNumber"] > 1)
    df["CleanLap_s"] = df["LapTime_s"].where(clean)
    stints = df.groupby(["Driver", "Team", "Stint"], as_index=False).agg(
        Compound=("Compound", "first"),
        FirstLap=("LapNumber", "min"),
        LastLap=("LapNumber", "max"),
        MedianLap_s=("CleanLap_s", "median"),
    )
    stints["Laps"] = stints["LastLap"] - stints["FirstLap"] + 1
    return stints.sort_values(["Driver", "Stint"]).reset_index(drop=True)


def compute_pit_stops(laps):
    """
    Passages aux stands deduits des tours : temps dans la voie des stands = sortie
    (premier tour du relais suivant) moins entree (dernier tour du relais).
    """
    df = laps.sort_values(["Driver", "LapNumber"])
    stops = []
    for driver, g in df.groupby("Driver", sort=False):
        g = g.reset_index(drop=True)
        for i in g.index[g["PitIn_s"].notna()]:
            if i + 1 >= len(g) or pd.isna(g.at[i + 1, "PitOut_s"]):
                continue  # abandon ou sortie inconnue : pas de duree fiable
            stops.append(
                {
                    "Driver": driver,
                    "Team": g.at[i, "Team"],
                    "Lap": int(g.at[i, "LapNumber"]),
                    "From": g.at[i, "Compound"],
                    "To": g.at[i + 1, "Compound"],
                    "PitLane_s": g.at[i + 1, "PitOut_s"] - g.at[i, "PitIn_s"],
                }
            )
    out = pd.DataFrame(stops, columns=["Driver", "Team", "Lap", "From", "To", "PitLane_s"])
    if not out.empty:
        out["StopNumber"] = out.groupby("Driver").cumcount() + 1
    return out


def team_pit_summary(stops, duration_col="PitLane_s"):
    """Par equipe : nombre d'arrets, mediane et meilleur temps, triees de la plus rapide a la plus lente."""
    summary = stops.groupby("Team")[duration_col].agg(Stops="count", Median_s="median", Best_s="min").reset_index()
    return summary.sort_values(["Median_s", "Best_s"]).reset_index(drop=True)


def season_pit_stops(pitstops, results, season):
    """
    Arrets d'une saison issus de la pipeline (pitstops.parquet), avec l'equipe
    prise dans results.parquet. Ecarte les durees aberrantes (drapeau rouge).
    """
    ps = pitstops[(pitstops["season"] == season) & pitstops["duration_seconds"].between(0, 120, inclusive="neither")]
    teams = results[["season", "round", "driverId", "constructor_name"]].drop_duplicates(
        ["season", "round", "driverId"]
    )
    merged = ps.merge(teams, on=["season", "round", "driverId"], how="left")
    merged["Team"] = merged["constructor_name"].fillna("Inconnue")
    return merged
