"""
Catalogue de statistiques F1 (1950 a aujourd'hui), calcule depuis les Parquet de data/processed.

Tout part de la table des resultats (une ligne par pilote et par course). prepare()
y ajoute les indicateurs de base, puis chaque fonction *_table() produit une table :

    drivers         carriere de chaque pilote (victoires, poles, ages, series, Elo...)
    teammates       coequipiers face a face, par saison et par equipe
    constructors    carriere de chaque equipe (victoires, doubles, titres, disettes...)
    seasons         une ligne par saison (champion, marge, domination, abandons...)
    circuits        une ligne par circuit (rois du circuit, poids de la pole...)
    nationalities   pilotes et victoires par nationalite
    decades         domination par decennie
    qualifying      stats de qualification par pilote (1994+)
    pitstops        arrets au stand par equipe et par saison (2011+)
    records         top 10 de chaque record

Definitions (choisies pour coller aux decomptes officiels de la FIA) :
    depart      pilote engage qui a pris le depart : positionText n'est ni W (forfait)
                ni F (non qualifie), et le statut n'indique pas une non-qualification
    classe      positionText numerique
    victoire    classe 1er ; podium : classe dans les 3 premiers
    pole        1er des qualifications quand elles sont connues (1994+), sinon 1er sur la grille
    meilleur tour  rang 1 du meilleur tour : l'API ne le donne qu'a partir de 2004
    abandon     depart, non classe ; cause deduite du statut (accident, mecanique, autre)
"""

import re

import numpy as np
import pandas as pd

# Bareme actuel (sans point du meilleur tour) : sert a comparer les epoques
MODERN_POINTS = {1: 25, 2: 18, 3: 15, 4: 12, 5: 10, 6: 8, 7: 6, 8: 4, 9: 2, 10: 1}

NON_STARTER_CODES = {"W", "F"}
NON_STARTER_STATUS = re.compile(r"did not (?:pre-?)?qualify|did not start|withdr|not started|excluded from qual",
                                re.IGNORECASE)
FINISHED_STATUS = re.compile(r"^(finished|\+\d+ laps?)$", re.IGNORECASE)
ACCIDENT_STATUS = re.compile(r"accident|collision|spun|crash|damage|debris|puncture|tyre|wheel nut|fire",
                             re.IGNORECASE)
NON_MECHANICAL_STATUS = re.compile(
    r"disqualif|excluded|retired|illness|injur|physical|fatigue|not classified|driver|withdr|eye|"
    r"safety concerns|underweight|fuel rig|did not",
    re.IGNORECASE,
)

# Nationalite d'un pilote -> pays des circuits (orthographe de l'API) pour les victoires a domicile
NATIONALITY_COUNTRY = {
    "American": {"USA", "United States"}, "Argentine": {"Argentina"}, "Australian": {"Australia"},
    "Austrian": {"Austria"}, "Belgian": {"Belgium"}, "Brazilian": {"Brazil"}, "British": {"UK"},
    "Canadian": {"Canada"}, "Chinese": {"China"}, "Dutch": {"Netherlands"}, "Finnish": {"Finland"},
    "French": {"France"}, "German": {"Germany"}, "Hungarian": {"Hungary"}, "Indian": {"India"},
    "Italian": {"Italy"}, "Japanese": {"Japan"}, "Mexican": {"Mexico"}, "Monegasque": {"Monaco"},
    "Portuguese": {"Portugal"}, "Russian": {"Russia"}, "South African": {"South Africa"},
    "Spanish": {"Spain"}, "Swedish": {"Sweden"}, "Swiss": {"Switzerland"}, "Malaysian": {"Malaysia"},
    "Thai": {"Thailand"}, "New Zealander": {"New Zealand"}, "Danish": {"Denmark"}, "Polish": {"Poland"},
    "Venezuelan": {"Venezuela"}, "Colombian": {"Colombia"}, "Korean": {"Korea"}, "Moroccan": {"Morocco"},
}


# --- preparation ---------------------------------------------------------------------------------

def prepare(results, drivers=None, qualifying=None):
    """
    Ajoute a results les indicateurs de base. Ne garde que les departs (voir definitions).
    drivers (optionnel) apporte la date de naissance et la nationalite ; qualifying la vraie pole.
    """
    df = results.copy()
    df["date"] = pd.to_datetime(df["date"])
    pos_text = df["positionText"].astype(str)
    status = df["status"].fillna("").astype(str)
    df["started"] = ~pos_text.isin(NON_STARTER_CODES) & ~status.str.contains(NON_STARTER_STATUS)
    df = df[df["started"]].copy()
    pos_text = df["positionText"].astype(str)
    status = df["status"].fillna("").astype(str)

    df["classified"] = pos_text.str.fullmatch(r"\d+")
    df["finish"] = np.where(df["classified"], df["position"], np.nan)
    df["win"] = df["finish"] == 1
    df["podium"] = df["finish"] <= 3
    df["points_finish"] = df["points"] > 0
    df["finished"] = status.str.match(FINISHED_STATUS)
    df["dsq"] = pos_text.isin({"D", "E"})
    df["dnf"] = ~df["classified"]
    df["dnf_accident"] = df["dnf"] & ~df["dsq"] & status.str.contains(ACCIDENT_STATUS)
    df["dnf_mechanical"] = (df["dnf"] & ~df["dsq"] & ~df["dnf_accident"]
                            & ~status.str.contains(NON_MECHANICAL_STATUS))
    df["fastest_lap"] = df.get("fastest_lap_rank", pd.Series(index=df.index, dtype=object)).astype(str) == "1"
    df["laps"] = pd.to_numeric(df.get("laps"), errors="coerce")
    # grid 0 = depart des stands : traite comme le fond de grille pour les remontees
    grid = df["grid"].where(df["grid"] > 0)
    df["grid_pos"] = grid
    df["gained"] = grid - df["finish"]
    df["front_row"] = df["grid"].isin([1, 2])
    df["modern_points"] = df["finish"].map(MODERN_POINTS).fillna(0.0)

    df["pole"] = df["grid"] == 1
    if qualifying is not None and len(qualifying):
        q = qualifying[["season", "round", "driverId", "position"]].rename(columns={"position": "qual_pos"})
        df = df.merge(q, on=["season", "round", "driverId"], how="left")
        has_quali = df.groupby(["season", "round"])["qual_pos"].transform(lambda s: s.notna().any())
        df["pole"] = np.where(has_quali, df["qual_pos"] == 1, df["grid"] == 1)
        df["pole"] = df["pole"].astype(bool)
    df["hat_trick"] = df["pole"] & df["win"] & df["fastest_lap"]

    if drivers is not None:
        info = drivers[["driverId", "dateOfBirth", "nationality"]]
        df = df.merge(info, on="driverId", how="left")
        df["age"] = (df["date"] - pd.to_datetime(df["dateOfBirth"])).dt.days / 365.25
    df["race_key"] = df["season"] * 100 + df["round"]
    return df.sort_values(["date", "race_key", "finish"], kind="stable").reset_index(drop=True)


# --- outils ---------------------------------------------------------------------------------------

def longest_run(flags):
    """Plus longue suite de True dans une sequence de booleens."""
    best = cur = 0
    for f in flags:
        cur = cur + 1 if f else 0
        best = max(best, cur)
    return best


def _streaks(df, key, flag_cols):
    """Plus longues series par entite (key), les courses etant dans l'ordre chronologique."""
    out = {}
    for col in flag_cols:
        out[f"streak_{col}"] = df.groupby(key, sort=False)[col].agg(lambda s: longest_run(s.tolist()))
    return pd.DataFrame(out)


def _race_level(df, key):
    """Une ligne par entite et par course (une equipe a plusieurs voitures par course)."""
    flags = ["win", "podium", "points_finish", "pole", "fastest_lap"]
    return df.groupby([key, "race_key"], sort=False)[flags].any().reset_index().sort_values([key, "race_key"])


def _first_date(df, mask, key, col="date"):
    return df[mask].groupby(key)[col].min()


def _age_at(df, mask, key, how="min"):
    sub = df[mask & df["age"].notna()] if "age" in df else df.iloc[0:0]
    if sub.empty:
        return pd.Series(dtype=float)
    return sub.groupby(key)["age"].agg(how)


def _add_sprints(t, sprints, key):
    """Ajoute les points et victoires en sprint (2021+) ; les points de carriere les incluent."""
    if sprints is None or not len(sprints):
        t["sprint_points"], t["sprint_wins"] = 0.0, 0
        return
    g = sprints.groupby(key)
    t["sprint_points"] = g["points"].sum().reindex(t.index).fillna(0.0)
    t["sprint_wins"] = sprints[sprints["position"] == 1].groupby(key).size().reindex(t.index).fillna(0).astype(int)
    t["points"] = t["points"] + t["sprint_points"]


# --- pilotes -------------------------------------------------------------------------------------

def driver_table(df, driver_standings=None, elo=None, sprints=None):
    """Carriere de chaque pilote. df : sortie de prepare(). Les points incluent les sprints (2021+)."""
    g = df.groupby("driverId")
    t = pd.DataFrame({
        "name": g["driver_fullname"].last(),
        "nationality": g["nationality"].last() if "nationality" in df else None,
        "starts": g.size(),
        "wins": g["win"].sum(),
        "poles": g["pole"].sum(),
        "podiums": g["podium"].sum(),
        "points_finishes": g["points_finish"].sum(),
        "fastest_laps": g["fastest_lap"].sum(),
        "hat_tricks": g["hat_trick"].sum(),
        "front_rows": g["front_row"].sum(),
        "points": g["points"].sum(),
        "modern_points": g["modern_points"].sum(),
        "dnfs": g["dnf"].sum(),
        "dnf_mechanical": g["dnf_mechanical"].sum(),
        "dnf_accident": g["dnf_accident"].sum(),
        "dsq": g["dsq"].sum(),
        "laps": g["laps"].sum(),
        "avg_grid": g["grid_pos"].mean(),
        "avg_finish": g["finish"].mean(),
        "avg_gained": g["gained"].mean(),
        "first_season": g["season"].min(),
        "last_season": g["season"].max(),
        "seasons": g["season"].nunique(),
        "teams": g["constructorId"].nunique(),
        "wins_from_pole": df[df["win"] & df["pole"]].groupby("driverId").size(),
        "circuits_won": df[df["win"]].groupby("driverId")["circuitId"].nunique(),
        "teams_won_with": df[df["win"]].groupby("driverId")["constructorId"].nunique(),
        "lowest_grid_win": df[df["win"]].groupby("driverId")["grid_pos"].max(),
    })
    count_cols = ["wins", "poles", "podiums", "points_finishes", "fastest_laps", "hat_tricks", "front_rows",
                  "dnfs", "dnf_mechanical", "dnf_accident", "dsq", "wins_from_pole", "circuits_won",
                  "teams_won_with"]
    t[count_cols] = t[count_cols].fillna(0).astype(int)
    t["win_rate"] = t["wins"] / t["starts"]
    t["pole_rate"] = t["poles"] / t["starts"]
    t["podium_rate"] = t["podiums"] / t["starts"]
    t["finish_rate"] = 1 - t["dnfs"] / t["starts"]
    t["pole_conversion"] = (t["wins_from_pole"] / t["poles"]).where(t["poles"] > 0)

    # Premieres fois : course de la 1re victoire et nombre de departs avant
    df = df.assign(start_no=df.groupby("driverId").cumcount() + 1)
    first_win = df[df["win"]].groupby("driverId").first()
    t["first_win_race"] = first_win["season"].astype(str) + " " + first_win["raceName"]
    t["starts_before_first_win"] = first_win["start_no"] - 1
    last_win = df[df["win"]].groupby("driverId")["season"].max()
    t["first_win_season"] = df[df["win"]].groupby("driverId")["season"].min()
    t["win_span_years"] = last_win - t["first_win_season"]

    if "age" in df:
        t["age_debut"] = _age_at(df, df["age"].notna(), "driverId", "min")
        t["age_last_race"] = _age_at(df, df["age"].notna(), "driverId", "max")
        t["age_first_win"] = _age_at(df, df["win"], "driverId", "min")
        t["age_last_win"] = _age_at(df, df["win"], "driverId", "max")
        t["age_first_pole"] = _age_at(df, df["pole"], "driverId", "min")
        t["age_first_podium"] = _age_at(df, df["podium"], "driverId", "min")
        t["age_first_points"] = _age_at(df, df["points_finish"], "driverId", "min")
        home = df.apply(lambda r: r.get("country") in NATIONALITY_COUNTRY.get(r.get("nationality"), ()),
                        axis=1) if "country" in df else pd.Series(False, index=df.index)
        t["home_wins"] = df[df["win"] & home].groupby("driverId").size().reindex(t.index).fillna(0).astype(int)

    t = t.join(_streaks(df, "driverId", ["win", "podium", "points_finish", "classified"]))
    _add_sprints(t, sprints, "driverId")

    if driver_standings is not None and len(driver_standings):
        final = final_standings(driver_standings)
        champs = final[final["position"] == 1]
        t["titles"] = champs.groupby("driverId").size().reindex(t.index).fillna(0).astype(int)
        t["runner_up"] = final[final["position"] == 2].groupby("driverId").size().reindex(t.index).fillna(0)
        t["runner_up"] = t["runner_up"].astype(int)
        t["title_years"] = champs.groupby("driverId")["season"].agg(lambda s: ",".join(map(str, sorted(s))))
        first_title = champs.groupby("driverId")["season"].min()
        if "dateOfBirth" in df:
            dob = df.groupby("driverId")["dateOfBirth"].first()
            # Age au soir de la derniere course de la saison du 1er titre
            season_end = df.groupby("season")["date"].max()
            ft = first_title.to_frame("season").join(dob)
            ft["age"] = (ft["season"].map(season_end) - pd.to_datetime(ft["dateOfBirth"])).dt.days / 365.25
            t["age_first_title"] = ft["age"]
    else:
        t["titles"] = 0

    if elo is not None and len(elo):
        t["elo_final"] = elo.groupby("driverId")["elo_rating"].last()
        t["elo_peak"] = elo.groupby("driverId")["elo_rating"].max()

    return t.reset_index().sort_values(["wins", "podiums", "starts"], ascending=False).reset_index(drop=True)


def final_standings(standings):
    """Garde le classement de la derniere manche connue de chaque saison."""
    last = standings.groupby("season")["round"].transform("max")
    return standings[standings["round"] == last]


# --- coequipiers ---------------------------------------------------------------------------------

def teammate_table(df):
    """
    Duels entre coequipiers (meme equipe, meme course), par saison.
    Course : le mieux classe gagne ; deux non classes = pas de decision.
    Grille : le mieux place sur la grille (depart des stands = dernier).
    """
    cols = ["season", "race_key", "constructorId", "driverId", "driver_fullname", "finish", "grid_pos", "points"]
    a = df[cols]
    pairs = a.merge(a, on=["season", "race_key", "constructorId"], suffixes=("_a", "_b"))
    pairs = pairs[pairs["driverId_a"] < pairs["driverId_b"]].copy()
    fa, fb = pairs["finish_a"].fillna(np.inf), pairs["finish_b"].fillna(np.inf)
    decided = ~(pairs["finish_a"].isna() & pairs["finish_b"].isna())
    pairs["race_a"] = decided & (fa < fb)
    pairs["race_b"] = decided & (fb < fa)
    ga, gb = pairs["grid_pos_a"].fillna(np.inf), pairs["grid_pos_b"].fillna(np.inf)
    gdec = ~(pairs["grid_pos_a"].isna() & pairs["grid_pos_b"].isna())
    pairs["grid_a"] = gdec & (ga < gb)
    pairs["grid_b"] = gdec & (gb < ga)
    out = pairs.groupby(["season", "constructorId", "driverId_a", "driverId_b"]).agg(
        name_a=("driver_fullname_a", "last"),
        name_b=("driver_fullname_b", "last"),
        races=("race_key", "nunique"),
        race_a=("race_a", "sum"),
        race_b=("race_b", "sum"),
        grid_a=("grid_a", "sum"),
        grid_b=("grid_b", "sum"),
        points_a=("points_a", "sum"),
        points_b=("points_b", "sum"),
    ).reset_index()
    return out


def teammate_career(duels):
    """Bilan de carriere de chaque pilote face a tous ses coequipiers."""
    a = duels.rename(columns={"driverId_a": "driverId", "race_a": "won", "race_b": "lost",
                              "grid_a": "grid_won", "grid_b": "grid_lost"})
    b = duels.rename(columns={"driverId_b": "driverId", "race_b": "won", "race_a": "lost",
                              "grid_b": "grid_won", "grid_a": "grid_lost"})
    both = pd.concat([a, b])[["driverId", "races", "won", "lost", "grid_won", "grid_lost"]]
    t = both.groupby("driverId").sum()
    t["race_h2h_rate"] = t["won"] / (t["won"] + t["lost"]).replace(0, np.nan)
    t["grid_h2h_rate"] = t["grid_won"] / (t["grid_won"] + t["grid_lost"]).replace(0, np.nan)
    return t.add_prefix("tm_").reset_index()


# --- equipes -------------------------------------------------------------------------------------

def constructor_table(df, constructor_standings=None, sprints=None):
    g = df.groupby("constructorId")
    per_race = df.groupby(["constructorId", "race_key"])
    one_two = per_race["finish"].agg(lambda s: {1.0, 2.0} <= set(s.dropna())).groupby("constructorId").sum()
    lockout = per_race["grid"].agg(lambda s: {1.0, 2.0} <= set(s.dropna())).groupby("constructorId").sum()
    t = pd.DataFrame({
        "name": g["constructor_name"].last(),
        "races": g["race_key"].nunique(),
        "entries": g.size(),
        "wins": g["win"].sum(),
        "one_twos": one_two,
        "podiums": g["podium"].sum(),
        "poles": g["pole"].sum(),
        "front_row_lockouts": lockout,
        "fastest_laps": g["fastest_lap"].sum(),
        "points": g["points"].sum(),
        "modern_points": g["modern_points"].sum(),
        "dnfs": g["dnf"].sum(),
        "dnf_mechanical": g["dnf_mechanical"].sum(),
        "first_season": g["season"].min(),
        "last_season": g["season"].max(),
        "seasons": g["season"].nunique(),
        "drivers": g["driverId"].nunique(),
        "winning_drivers": df[df["win"]].groupby("constructorId")["driverId"].nunique(),
    })
    t = t.fillna({"winning_drivers": 0})
    for c in ["wins", "one_twos", "podiums", "poles", "front_row_lockouts", "fastest_laps", "dnfs",
              "dnf_mechanical", "winning_drivers"]:
        t[c] = t[c].astype(int)
    _add_sprints(t, sprints, "constructorId")
    t["win_rate"] = t["wins"] / t["races"]
    t["dnf_rate"] = t["dnfs"] / t["entries"]
    t["mechanical_rate"] = t["dnf_mechanical"] / t["entries"]

    races = _race_level(df, "constructorId")
    t = t.join(_streaks(races, "constructorId", ["win", "podium", "points_finish"]))
    t["longest_drought"] = races.groupby("constructorId")["win"].agg(
        lambda s: longest_run((~s).tolist()) if s.any() else np.nan)

    by_season = df.groupby(["constructorId", "season"]).agg(w=("win", "sum"), r=("race_key", "nunique"))
    by_season["rate"] = by_season["w"] / by_season["r"]
    best = by_season.sort_values(["rate", "w"], ascending=False).reset_index().groupby("constructorId").first()
    t["best_season"] = best["season"]
    t["best_season_wins"] = best["w"].astype(int)

    if constructor_standings is not None and len(constructor_standings):
        final = final_standings(constructor_standings)
        champs = final[final["position"] == 1]
        t["titles"] = champs.groupby("constructorId").size().reindex(t.index).fillna(0).astype(int)
        t["title_years"] = champs.groupby("constructorId")["season"].agg(lambda s: ",".join(map(str, sorted(s))))
    else:
        t["titles"] = 0
    return t.reset_index().sort_values(["wins", "podiums"], ascending=False).reset_index(drop=True)


# --- saisons -------------------------------------------------------------------------------------

def clinch_round(season_df, season_sprints=None):
    """
    Manche apres laquelle le titre pilotes est mathematiquement acquis, en cumulant les points
    (courses + sprints). Valable seulement quand tous les resultats comptent (1991+).
    Points encore en jeu par manche restante : le maximum observe sur une course de la saison
    (ou plus si la manche en a distribue davantage, comme les points doubles de 2014), plus le sprint.
    """
    pts = season_df[["round", "driverId", "points"]]
    sprint_max = pd.Series(dtype=float)
    if season_sprints is not None and len(season_sprints):
        sp = season_sprints[["round", "driverId", "points"]]
        sprint_max = sp.groupby("round")["points"].max()
        pts = pd.concat([pts, sp])
    rounds = sorted(season_df["round"].unique())
    cum = pts.groupby(["round", "driverId"])["points"].sum().unstack(fill_value=0).reindex(rounds).fillna(0).cumsum()
    race_max = season_df.groupby(["round", "driverId"])["points"].sum().groupby("round").max()
    typical = race_max.mode().max()
    at_stake = np.maximum(race_max, typical) + sprint_max.reindex(race_max.index).fillna(0)
    for i, rnd in enumerate(rounds):
        remaining = at_stake.loc[rounds[i + 1:]].sum()
        top = cum.loc[rnd].sort_values(ascending=False)
        if len(top) >= 2 and top.iloc[0] - top.iloc[1] > remaining:
            return int(rnd)
    return int(rounds[-1])


def season_table(df, driver_standings=None, constructor_standings=None, sprints=None):
    rows = []
    for season, s in df.groupby("season"):
        n = s["race_key"].nunique()
        winners = s[s["win"]]
        row = {
            "season": int(season),
            "races": n,
            "drivers": s["driverId"].nunique(),
            "teams": s["constructorId"].nunique(),
            "different_winners": winners["driverId"].nunique(),
            "different_polesitters": s[s["pole"]]["driverId"].nunique(),
            "winning_teams": winners["constructorId"].nunique(),
            "dnf_rate": s["dnf"].mean(),
            "mechanical_rate": s["dnf_mechanical"].mean(),
            "pole_win_rate": (s["win"] & s["pole"]).sum() / max(n, 1),
            "lowest_grid_win": winners["grid_pos"].max(),
            "avg_gained": s["gained"].mean(),
        }
        top = winners["driverId"].value_counts()
        if len(top):
            row["most_wins_driver"] = top.index[0]
            row["most_wins"] = int(top.iloc[0])
        if "age" in s:
            row["youngest_winner_age"] = winners["age"].min()
            row["oldest_winner_age"] = winners["age"].max()
        first_seen = df.groupby("driverId")["season"].min()
        row["rookies"] = int((first_seen == season).sum())
        rows.append(row)
    t = pd.DataFrame(rows).set_index("season")

    if driver_standings is not None and len(driver_standings):
        final = final_standings(driver_standings).sort_values(["season", "position"])
        first = final[final["position"] == 1].set_index("season")
        second = final[final["position"] == 2].set_index("season")
        t["champion"] = first["driverId"]
        t["champion_points"] = first["points"]
        t["champion_wins"] = first["wins"]
        t["margin"] = first["points"] - second["points"]
        t["champion_win_share"] = t["champion_wins"] / t["races"]
        # Sans points retires (1991+), le titre peut se jouer avant la fin
        clinch = {
            int(y): clinch_round(df[df["season"] == y], None if sprints is None else sprints[sprints["season"] == y])
            for y in t.index if y >= 1991
        }
        t["clinched_round"] = pd.Series(clinch)
        t["races_to_spare"] = t["races"] - t["clinched_round"]
    if constructor_standings is not None and len(constructor_standings):
        final = final_standings(constructor_standings)
        t["constructor_champion"] = final[final["position"] == 1].set_index("season")["constructorId"]
    return t.reset_index()


# --- circuits ------------------------------------------------------------------------------------

def circuit_table(df, circuits=None):
    g = df.groupby("circuitId")
    winners = df[df["win"]]
    king = winners.groupby(["circuitId", "driverId"]).size().reset_index(name="n")
    king = king.sort_values("n", ascending=False).groupby("circuitId").first()
    king_team = winners.groupby(["circuitId", "constructorId"]).size().reset_index(name="n")
    king_team = king_team.sort_values("n", ascending=False).groupby("circuitId").first()
    t = pd.DataFrame({
        "races": g["race_key"].nunique(),
        "first_season": g["season"].min(),
        "last_season": g["season"].max(),
        "different_winners": winners.groupby("circuitId")["driverId"].nunique(),
        "top_driver": king["driverId"],
        "top_driver_wins": king["n"],
        "top_team": king_team["constructorId"],
        "top_team_wins": king_team["n"],
        "pole_win_rate": (df["win"] & df["pole"]).groupby(df["circuitId"]).sum() / g["race_key"].nunique(),
        "lowest_grid_win": winners.groupby("circuitId")["grid_pos"].max(),
        "dnf_rate": g["dnf"].mean(),
        "avg_gained": g["gained"].mean(),
    })
    if circuits is not None:
        t = t.join(circuits.set_index("circuitId")[["circuitName", "city", "country"]])
    return t.reset_index().sort_values("races", ascending=False).reset_index(drop=True)


# --- nationalites, decennies ---------------------------------------------------------------------

def nationality_table(drivers_t):
    g = drivers_t.groupby("nationality")
    t = pd.DataFrame({
        "drivers": g.size(),
        "winners": g["wins"].agg(lambda s: int((s > 0).sum())),
        "wins": g["wins"].sum(),
        "poles": g["poles"].sum(),
        "podiums": g["podiums"].sum(),
        "titles": g["titles"].sum(),
        "champions": g["titles"].agg(lambda s: int((s > 0).sum())),
    })
    return t.reset_index().sort_values(["wins", "drivers"], ascending=False).reset_index(drop=True)


def decade_table(df):
    df = df.assign(decade=(df["season"] // 10) * 10)
    rows = []
    for decade, d in df.groupby("decade"):
        races = d["race_key"].nunique()
        wins_d = d[d["win"]]["driverId"].value_counts()
        wins_c = d[d["win"]]["constructorId"].value_counts()
        rows.append({
            "decade": int(decade),
            "races": races,
            "top_driver": wins_d.index[0] if len(wins_d) else None,
            "top_driver_wins": int(wins_d.iloc[0]) if len(wins_d) else 0,
            "top_driver_share": wins_d.iloc[0] / races if len(wins_d) else 0,
            "top_team": wins_c.index[0] if len(wins_c) else None,
            "top_team_wins": int(wins_c.iloc[0]) if len(wins_c) else 0,
            "top_team_share": wins_c.iloc[0] / races if len(wins_c) else 0,
            "different_winners": d[d["win"]]["driverId"].nunique(),
            "dnf_rate": d["dnf"].mean(),
            "mechanical_rate": d["dnf_mechanical"].mean(),
        })
    return pd.DataFrame(rows)


# --- qualifications, arrets ----------------------------------------------------------------------

def qualifying_table(qualifying):
    """Par pilote : qualifs disputees, poles, Q3 atteintes, ecart moyen a la pole en %, duel qualif coequipier."""
    q = qualifying.copy()
    q["best_s"] = q[["q1_s", "q2_s", "q3_s"]].min(axis=1)
    pole_time = q.groupby(["season", "round"])["best_s"].transform("min")
    q["gap_pct"] = (q["best_s"] / pole_time - 1) * 100
    q["in_q3"] = q["q3_s"].notna()
    team = q.merge(q[["season", "round", "constructorId", "driverId", "position"]],
                   on=["season", "round", "constructorId"], suffixes=("", "_tm"))
    team = team[team["driverId"] != team["driverId_tm"]]
    team["beat"] = team["position"] < team["position_tm"]
    g = q.groupby("driverId")
    t = pd.DataFrame({
        "sessions": g.size(),
        "q_poles": g["position"].agg(lambda s: int((s == 1).sum())),
        "q3_appearances": q[q["season"] >= 2006].groupby("driverId")["in_q3"].sum(),
        "avg_qual_pos": g["position"].mean(),
        "median_gap_to_pole_pct": g["gap_pct"].median(),
        "q_h2h_rate": team.groupby("driverId")["beat"].mean(),
    })
    t["q3_appearances"] = t["q3_appearances"].fillna(0).astype(int)
    return t.reset_index().sort_values("q_poles", ascending=False).reset_index(drop=True)


def pitstop_table(pitstops, results):
    """Arrets par equipe et par saison : nombre, plus rapide, mediane (temps dans la voie des stands)."""
    teams = results[["season", "round", "driverId", "constructorId", "constructor_name"]].drop_duplicates(
        ["season", "round", "driverId"])
    p = pitstops.merge(teams, on=["season", "round", "driverId"], how="left")
    p = p[p["duration_seconds"].between(10, 60)]  # hors arrets avec drapeau rouge ou reparation
    t = p.groupby(["season", "constructorId"]).agg(
        team=("constructor_name", "last"),
        stops=("duration_seconds", "size"),
        fastest_s=("duration_seconds", "min"),
        median_s=("duration_seconds", "median"),
    ).reset_index()
    per_race = p.groupby(["season", "round"]).size().groupby("season").mean().rename("stops_per_race")
    return t, per_race.reset_index()


# --- records -------------------------------------------------------------------------------------

RECORD_SPECS = [
    # (cle, libelle, table, colonne, ordre decroissant, filtre minimal)
    ("wins", "Victoires", "drivers", "wins", True, None),
    ("poles", "Pole positions", "drivers", "poles", True, None),
    ("podiums", "Podiums", "drivers", "podiums", True, None),
    ("titles", "Titres mondiaux", "drivers", "titles", True, None),
    ("starts", "Départs", "drivers", "starts", True, None),
    ("points", "Points", "drivers", "points", True, None),
    ("modern_points", "Points au barème actuel", "drivers", "modern_points", True, None),
    ("fastest_laps", "Meilleurs tours (2004+)", "drivers", "fastest_laps", True, None),
    ("hat_tricks", "Hat-tricks (2004+)", "drivers", "hat_tricks", True, None),
    ("win_rate", "Taux de victoire (50 départs min.)", "drivers", "win_rate", True, ("starts", 50)),
    ("pole_rate", "Taux de pole (50 départs min.)", "drivers", "pole_rate", True, ("starts", 50)),
    ("streak_win", "Victoires consécutives", "drivers", "streak_win", True, None),
    ("streak_podium", "Podiums consécutifs", "drivers", "streak_podium", True, None),
    ("streak_points_finish", "Arrivées dans les points consécutives", "drivers", "streak_points_finish", True, None),
    ("seasons", "Saisons disputées", "drivers", "seasons", True, None),
    ("circuits_won", "Circuits différents gagnés", "drivers", "circuits_won", True, None),
    ("age_first_win", "Plus jeune vainqueur", "drivers", "age_first_win", False, None),
    ("age_last_win", "Plus vieux vainqueur", "drivers", "age_last_win", True, None),
    ("age_debut", "Plus jeune au départ", "drivers", "age_debut", False, None),
    ("age_first_title", "Plus jeune champion", "drivers", "age_first_title", False, None),
    ("starts_before_first_win", "Plus longue attente avant la 1re victoire", "drivers",
     "starts_before_first_win", True, None),
    ("elo_peak", "Elo le plus haut", "drivers", "elo_peak", True, None),
    ("team_wins", "Victoires (équipes)", "constructors", "wins", True, None),
    ("team_titles", "Titres constructeurs", "constructors", "titles", True, None),
    ("team_one_twos", "Doublés", "constructors", "one_twos", True, None),
    ("team_poles", "Poles (équipes)", "constructors", "poles", True, None),
    ("team_streak", "Victoires consécutives (équipes)", "constructors", "streak_win", True, None),
    ("season_margin", "Plus large marge au championnat", "seasons", "margin", True, None),
    ("season_close", "Championnat le plus serré", "seasons", "margin", False, None),
    ("season_dominance", "Saison la plus dominée (part des victoires du champion)", "seasons",
     "champion_win_share", True, None),
    ("season_winners", "Plus de vainqueurs différents en une saison", "seasons", "different_winners", True, None),
]


def records(tables, n=10):
    """Top n de chaque record (liste de dicts, prete pour le JSON)."""
    out = []
    for key, label, table, col, desc, minimum in RECORD_SPECS:
        t = tables.get(table)
        if t is None or col not in t:
            continue
        sub = t[t[col].notna()]
        if minimum:
            sub = sub[sub[minimum[0]] >= minimum[1]]
        sub = sub.sort_values(col, ascending=not desc).head(n)
        id_col = {"drivers": "driverId", "constructors": "constructorId", "seasons": "season"}[table]
        name_col = {"drivers": "name", "constructors": "name", "seasons": "champion"}[table]
        out.append({
            "key": key, "label": label, "table": table,
            "rows": [{"id": _plain(r[id_col]), "name": _plain(r.get(name_col)), "value": _plain(r[col])}
                     for _, r in sub.iterrows()],
        })
    return out


def _plain(v):
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return None
    if isinstance(v, (np.integer,)):
        return int(v)
    if isinstance(v, (np.floating, float)):
        return round(float(v), 4)
    if isinstance(v, (np.bool_,)):
        return bool(v)
    return v


# --- tout ----------------------------------------------------------------------------------------

def compute_all(results, drivers=None, constructors=None, circuits=None, driver_standings=None,
                constructor_standings=None, qualifying=None, pitstops=None, elo=None, sprints=None):
    """Calcule toutes les tables. Les entrees optionnelles absentes donnent des tables en moins."""
    if circuits is not None:
        results = results.merge(circuits[["circuitId", "country"]], on="circuitId", how="left")
    df = prepare(results, drivers, qualifying)
    tables = {}
    drivers_t = driver_table(df, driver_standings, elo, sprints)
    duels = teammate_table(df)
    tables["drivers"] = drivers_t.merge(teammate_career(duels), on="driverId", how="left")
    tables["teammates"] = duels
    tables["constructors"] = constructor_table(df, constructor_standings, sprints)
    if constructors is not None:
        nat = constructors.set_index("constructorId")["nationality"]
        tables["constructors"]["nationality"] = tables["constructors"]["constructorId"].map(nat)
    tables["seasons"] = season_table(df, driver_standings, constructor_standings, sprints)
    tables["circuits"] = circuit_table(df, circuits)
    if "nationality" in tables["drivers"]:
        tables["nationalities"] = nationality_table(tables["drivers"])
    tables["decades"] = decade_table(df)
    if qualifying is not None and len(qualifying):
        tables["qualifying"] = qualifying_table(qualifying)
    if pitstops is not None and len(pitstops):
        tables["pitstops"], tables["pitstops_per_race"] = pitstop_table(pitstops, results)
    return tables
