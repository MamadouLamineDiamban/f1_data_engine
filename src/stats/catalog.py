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
    qualifying      stats de qualification par pilote (saisons completes : 2003+)
    pitstops        arrets au stand par equipe et par saison (2012+)
    records         top 10 de chaque record

Definitions (choisies pour coller aux decomptes officiels de la FIA) :
    depart      pilote engage qui a pris le depart : positionText n'est ni W (forfait)
                ni F (non qualifie), et le statut n'indique pas une non-qualification
    classe      positionText numerique
    victoire    classe 1er ; podium : classe dans les 3 premiers
    pole        1er sur la grille de depart, comme dans les statistiques officielles (un pilote
                penalise apres les qualifications perd la pole) ; exception : les week-ends sprint
                de 2022, ou la pole revenait au plus rapide des qualifications et non au vainqueur du sprint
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


# Avant 1980, l'API nomme une equipe par son chassis et son moteur (lotus-climax, cooper-maserati...).
# Les statistiques officielles comptent par constructeur (le chassis) : regroupement sous le chassis.
CHASSIS_ALIASES = {"lotus": "team_lotus"}


def constructor_family(constructor_id):
    """'lotus-climax' -> 'team_lotus', 'cooper-maserati' -> 'cooper', 'ferrari' -> 'ferrari'."""
    base = str(constructor_id).split("-")[0]
    return CHASSIS_ALIASES.get(base, base) if "-" in str(constructor_id) else constructor_id


def group_constructors(frame, name_col=None):
    """Remplace constructorId par le constructeur (chassis) ; garde l'entree d'origine dans constructor_entry."""
    if frame is None or "constructorId" not in frame:
        return frame
    out = frame.copy()
    out["constructor_entry"] = out["constructorId"]
    out["constructorId"] = out["constructorId"].map(constructor_family)
    if name_col and name_col in out:
        # Nom du chassis : celui de l'entree sans moteur si elle existe, sinon la partie avant le tiret
        plain = out.loc[out["constructor_entry"] == out["constructorId"]].groupby("constructorId")[name_col].last()
        fallback = out[name_col].astype(str).str.split("-").str[0]
        out[name_col] = out["constructorId"].map(plain).fillna(fallback)
    return out


# --- preparation ---------------------------------------------------------------------------------

def prepare(results, drivers=None, qualifying=None, sprints=None):
    """
    Ajoute a results les indicateurs de base. Ne garde que les departs (voir definitions).
    drivers (optionnel) apporte la date de naissance et la nationalite ; qualifying et sprints
    servent a la pole des week-ends sprint 2022.
    """
    df = results.copy()
    df["date"] = pd.to_datetime(df["date"])
    df["started"] = started_mask(df)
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
    if qualifying is not None and len(qualifying) and sprints is not None and len(sprints):
        sprint_2022 = sprints.loc[sprints["season"] == 2022, ["season", "round"]].drop_duplicates()
        q = qualifying[["season", "round", "driverId", "position"]].rename(columns={"position": "qual_pos"})
        q = q.merge(sprint_2022, on=["season", "round"])
        df = df.merge(q, on=["season", "round", "driverId"], how="left")
        in_sprint_2022 = df.set_index(["season", "round"]).index.isin(sprint_2022.set_index(["season", "round"]).index)
        df["pole"] = np.where(in_sprint_2022, df["qual_pos"] == 1, df["pole"]).astype(bool)
        df = df.drop(columns="qual_pos")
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


def started_mask(results):
    """
    Vrai pour chaque pilote qui a pris le depart. L'API marque W (forfait) ou F (non qualifie)
    ceux qui ne l'ont pas pris, mais aussi parfois un pilote qui a abandonne en course
    (Lauda, Japon 1976, 2 tours) : un W avec des tours parcourus compte comme un depart.
    Un statut "Withdrew" peut aussi accompagner un pilote classe (Frentzen, Monaco 1996).
    """
    pos_text = results["positionText"].astype(str)
    status = results["status"].fillna("").astype(str)
    laps = pd.to_numeric(results.get("laps"), errors="coerce").fillna(0)
    classified = pos_text.str.fullmatch(r"\d+")
    flagged = pos_text.isin(NON_STARTER_CODES) | (~classified & status.str.contains(NON_STARTER_STATUS))
    return ~flagged | (laps > 0)


def non_starter_poles(results):
    """
    Poles des pilotes qui n'ont pas pris le depart. La pole se gagne en qualifications : un poleman
    qui ne prend pas le depart la garde (Schumacher, France 1996, moteur casse au tour de formation).
    """
    started = started_mask(results)
    out = results.loc[~started & (results["grid"] == 1), ["season", "round", "driverId", "constructorId"]].copy()
    out["race_key"] = out["season"] * 100 + out["round"]
    return out


def driver_races(df):
    """
    Une ligne par pilote et par course. Dans les annees 1950, un pilote pouvait courir dans deux
    voitures (la sienne, puis celle d'un coequipier) : il ne compte qu'un depart, ses points
    s'additionnent, et une victoire ou un podium dans l'une des voitures compte une fois.
    """
    if not df.duplicated(["driverId", "race_key"]).any():
        return df
    any_cols = [c for c in ["win", "podium", "points_finish", "pole", "fastest_lap", "hat_trick", "front_row",
                            "classified", "finished", "dsq", "dnf_accident", "dnf_mechanical"] if c in df]
    sum_cols = [c for c in ["points", "modern_points", "laps"] if c in df]
    min_cols = [c for c in ["finish", "grid_pos"] if c in df]
    first_cols = [c for c in df.columns if c not in any_cols + sum_cols + min_cols + ["driverId", "race_key"]]
    g = df.groupby(["driverId", "race_key"], sort=False)
    out = pd.concat([g[any_cols].any(), g[sum_cols].sum(min_count=1), g[min_cols].min(), g[first_cols].first()],
                    axis=1).reset_index()
    out["dnf"] = ~out["classified"]
    out["gained"] = out["grid_pos"] - out["finish"]
    return out.sort_values(["date", "race_key", "finish"], kind="stable").reset_index(drop=True)


# --- pilotes -------------------------------------------------------------------------------------

def driver_table(df, driver_standings=None, elo=None, sprints=None, extra_poles=None):
    """Carriere de chaque pilote. df : sortie de prepare(). Les points incluent les sprints (2021+)."""
    df = driver_races(df)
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
        "second_places": (df["finish"] == 2).groupby(df["driverId"]).sum(),
        "seasons_with_win": df[df["win"]].groupby("driverId")["season"].nunique(),
    })
    if extra_poles is not None and len(extra_poles):
        extra = extra_poles
        t["poles"] = t["poles"].add(extra.groupby("driverId").size(), fill_value=0)
    count_cols = ["second_places", "seasons_with_win",
                  "wins", "poles", "podiums", "points_finishes", "fastest_laps", "hat_tricks", "front_rows",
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

    fav = df[df["win"]].groupby(["driverId", "circuitId"]).size().reset_index(name="n")
    fav = fav.sort_values("n", ascending=False, kind="stable").groupby("driverId").first()
    t["best_circuit"], t["best_circuit_wins"] = fav["circuitId"], fav["n"]
    t = t.join(_streaks(df, "driverId", ["win", "podium", "points_finish", "classified"]))
    _add_sprints(t, sprints, "driverId")

    if driver_standings is not None and len(driver_standings):
        final = final_standings(driver_standings)
        champs = final[final["position"] == 1]
        t["titles"] = champs.groupby("driverId").size().reindex(t.index).fillna(0).astype(int)
        t["runner_up"] = final[final["position"] == 2].groupby("driverId").size().reindex(t.index).fillna(0)
        t["runner_up"] = t["runner_up"].astype(int)
        t["title_years"] = champs.groupby("driverId")["season"].agg(lambda s: ",".join(map(str, sorted(s))))
        t["best_championship"] = final.groupby("driverId")["position"].min()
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
    Casses exclues : meme duel, sans les courses ou l'un des deux a casse (abandon mecanique),
    qui ne disent rien du pilote. Un accident reste compte contre celui qui l'a eu.
    Grille : le mieux place sur la grille (depart des stands = dernier).
    """
    cols = ["season", "race_key", "constructorId", "driverId", "driver_fullname", "finish", "grid_pos", "points",
            "dnf_mechanical"]
    a = driver_races(df)
    # Indianapolis 500 (1950-1960) : les voitures y sont classees par chassis (Kurtis Kraft...), des dizaines
    # d'engages independants passeraient pour des coequipiers
    if "raceName" in a:
        a = a[~a["raceName"].astype(str).str.contains("Indianapolis")]
    a = a[cols]
    pairs = a.merge(a, on=["season", "race_key", "constructorId"], suffixes=("_a", "_b"))
    pairs = pairs[pairs["driverId_a"] < pairs["driverId_b"]].copy()
    fa, fb = pairs["finish_a"].fillna(np.inf), pairs["finish_b"].fillna(np.inf)
    decided = ~(pairs["finish_a"].isna() & pairs["finish_b"].isna())
    pairs["race_a"] = decided & (fa < fb)
    pairs["race_b"] = decided & (fb < fa)
    clean = ~(pairs["dnf_mechanical_a"].astype(bool) | pairs["dnf_mechanical_b"].astype(bool))
    pairs["clean_a"] = pairs["race_a"] & clean
    pairs["clean_b"] = pairs["race_b"] & clean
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
        clean_a=("clean_a", "sum"),
        clean_b=("clean_b", "sum"),
        grid_a=("grid_a", "sum"),
        grid_b=("grid_b", "sum"),
        points_a=("points_a", "sum"),
        points_b=("points_b", "sum"),
    ).reset_index()
    return out


def teammate_career(duels):
    """Bilan de carriere de chaque pilote face a tous ses coequipiers."""
    a = duels.rename(columns={"driverId_a": "driverId", "race_a": "won", "race_b": "lost",
                              "clean_a": "clean_won", "clean_b": "clean_lost",
                              "grid_a": "grid_won", "grid_b": "grid_lost"})
    b = duels.rename(columns={"driverId_b": "driverId", "race_b": "won", "race_a": "lost",
                              "clean_b": "clean_won", "clean_a": "clean_lost",
                              "grid_b": "grid_won", "grid_a": "grid_lost"})
    both = pd.concat([a, b])[["driverId", "races", "won", "lost", "clean_won", "clean_lost", "grid_won",
                              "grid_lost"]]
    t = both.groupby("driverId").sum()
    t["race_h2h_rate"] = t["won"] / (t["won"] + t["lost"]).replace(0, np.nan)
    t["clean_h2h_rate"] = t["clean_won"] / (t["clean_won"] + t["clean_lost"]).replace(0, np.nan)
    t["grid_h2h_rate"] = t["grid_won"] / (t["grid_won"] + t["grid_lost"]).replace(0, np.nan)
    return t.add_prefix("tm_").reset_index()


# --- equipes -------------------------------------------------------------------------------------

def constructor_table(df, constructor_standings=None, sprints=None, extra_poles=None):
    g = df.groupby("constructorId")
    per_race = df.groupby(["constructorId", "race_key"])
    one_two = per_race["finish"].agg(lambda s: {1.0, 2.0} <= set(s.dropna())).groupby("constructorId").sum()
    lockout = per_race["grid"].agg(lambda s: {1.0, 2.0} <= set(s.dropna())).groupby("constructorId").sum()
    t = pd.DataFrame({
        "name": g["constructor_name"].last(),
        "races": g["race_key"].nunique(),
        "entries": g.size(),
        # Par course : une voiture partagee qui gagne ne compte qu'une victoire
        "wins": per_race["win"].any().groupby("constructorId").sum(),
        "one_twos": one_two,
        # Un podium = une marche occupee (deux pilotes d'une meme voiture partagee = une marche)
        "podiums": df[df["podium"]].drop_duplicates(["constructorId", "race_key", "finish"]).groupby(
            "constructorId").size(),
        "poles": pd.concat([per_race["pole"].any().reset_index().query("pole")[["constructorId", "race_key"]],
                            (extra_poles if extra_poles is not None else df.iloc[0:0])[["constructorId", "race_key"]]])
        .drop_duplicates()
        .groupby("constructorId").size(),
        "front_row_lockouts": lockout,
        "fastest_laps": per_race["fastest_lap"].any().groupby("constructorId").sum(),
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
    t = t.fillna({"winning_drivers": 0, "podiums": 0, "poles": 0})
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
    Points encore en jeu par manche restante : le maximum marque sur une course de la saison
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
    # Le maximum par course de la saison (vainqueur + point du meilleur tour quand il existe),
    # sans les manches a points doubles (Abu Dhabi 2014)
    typical = race_max[race_max <= 1.5 * race_max.median()].max()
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
            "pole_win_rate": s[s["win"] & s["pole"]]["race_key"].nunique() / max(n, 1),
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
    team_wins = winners.drop_duplicates(["race_key", "constructorId"])
    king_team = team_wins.groupby(["circuitId", "constructorId"]).size().reset_index(name="n")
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
        "pole_win_rate": df[df["win"] & df["pole"]].groupby("circuitId")["race_key"].nunique()
        / g["race_key"].nunique(),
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
        wins_c = d[d["win"]].drop_duplicates(["race_key", "constructorId"])["constructorId"].value_counts()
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

def complete_seasons(qualifying, results):
    """Ne garde que les saisons ou chaque Grand Prix a ses qualifications (l'API a des trous en 1996-2002)."""
    have = qualifying.groupby("season")["round"].nunique()
    races = results.groupby("season")["round"].nunique()
    full = [y for y in have.index if have[y] >= races.get(y, 0)]
    return qualifying[qualifying["season"].isin(full)]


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


# --- saisons par pilote et par equipe, courses ---------------------------------------------------

def driver_season_table(df, driver_standings=None, elo=None, sprints=None):
    """Une ligne par pilote et par saison : equipe, departs, victoires, poles, podiums, points, rang."""
    d = driver_races(df)
    g = d.groupby(["driverId", "season"])
    t = pd.DataFrame({
        "name": g["driver_fullname"].last(),
        "team": g["constructor_name"].last(),
        "constructorId": g["constructorId"].last(),
        "starts": g.size(),
        "wins": g["win"].sum(),
        "poles": g["pole"].sum(),
        "podiums": g["podium"].sum(),
        "points": g["points"].sum(),
        "modern_points": g["modern_points"].sum(),
        "best_finish": g["finish"].min(),
        "dnfs": g["dnf"].sum(),
    })
    if sprints is not None and len(sprints):
        sp = sprints.groupby(["driverId", "season"])["points"].sum()
        t["points"] = t["points"].add(sp.reindex(t.index).fillna(0))
    t["win_rate"] = t["wins"] / t["starts"]
    if driver_standings is not None and len(driver_standings):
        final = final_standings(driver_standings).drop_duplicates(["driverId", "season"]).set_index(
            ["driverId", "season"])
        t["position"] = final["position"].reindex(t.index)
        t["official_points"] = final["points"].reindex(t.index)
    if elo is not None and len(elo):
        last = elo.sort_values(["season", "round"]).groupby(["driverId", "season"])["elo_rating"].last()
        t["elo"] = last.reindex(t.index)
    order = ["season", "position", "wins"] if "position" in t else ["season", "wins"]
    return t.reset_index().sort_values(order, ascending=[True] + [c == "position" for c in order[1:]])


def driver_peaks(seasons, years=3, min_starts=15):
    """
    Le meilleur pic de chaque pilote : ses `years` saisons d'affilee (annees civiles consecutives)
    au meilleur rendement, en points par depart au bareme actuel (25, 18, 15...), pour comparer les
    epoques. Il faut au moins `min_starts` departs sur la periode (ecarte les pilotes de la seule Indy 500).
    """
    out = []
    for driver, g in seasons.sort_values("season").groupby("driverId", sort=False):
        by_year = g.set_index("season")
        best = None
        for y in by_year.index:
            span = [y + k for k in range(years)]
            if not all(k in by_year.index for k in span):
                continue
            w = by_year.loc[span]
            starts = int(w["starts"].sum())
            if starts < min_starts:
                continue
            rate = float(w["modern_points"].sum()) / starts
            if best is None or rate > best["rate"]:
                teams = list(dict.fromkeys(w["team"]))
                best = {"driverId": driver, "name": w["name"].iloc[-1], "season": f"{span[0]} à {span[-1]}",
                        "team": " puis ".join(teams), "first": span[0], "last": span[-1], "starts": starts,
                        "wins": int(w["wins"].sum()), "modern_points": float(w["modern_points"].sum()),
                        "rate": rate}
        if best:
            out.append(best)
    cols = ["driverId", "name", "season", "team", "first", "last", "starts", "wins", "modern_points", "rate"]
    return pd.DataFrame(out, columns=cols).sort_values("rate", ascending=False, kind="stable").reset_index(drop=True)


def constructor_season_table(df, constructor_standings=None):
    per_race = df.groupby(["constructorId", "season", "race_key"])
    races = per_race.agg(win=("win", "any"), pole=("pole", "any"),
                         one_two=("finish", lambda s: {1.0, 2.0} <= set(s.dropna())))
    g = races.groupby(["constructorId", "season"])
    t = pd.DataFrame({
        "name": df.groupby(["constructorId", "season"])["constructor_name"].last(),
        "races": g.size(),
        "wins": g["win"].sum(),
        "poles": g["pole"].sum(),
        "one_twos": g["one_two"].sum(),
        "podiums": df[df["podium"]].drop_duplicates(["constructorId", "race_key", "finish"])
        .groupby(["constructorId", "season"]).size(),
        "points": df.groupby(["constructorId", "season"])["points"].sum(),
    }).fillna({"podiums": 0})
    t["podiums"] = t["podiums"].astype(int)
    t["win_rate"] = t["wins"] / t["races"]
    if constructor_standings is not None and len(constructor_standings):
        final = final_standings(constructor_standings).sort_values("position").drop_duplicates(
            ["constructorId", "season"]).set_index(["constructorId", "season"])
        t["position"] = final["position"].reindex(t.index)
    return t.reset_index()


def race_table(df):
    """
    Une ligne par Grand Prix : vainqueur, place de depart du vainqueur, ecart avec le 2e (secondes,
    quand les deux temps sont connus), pilotes au depart, classes, arrives, abandons.
    """
    millis = pd.to_numeric(df.get("time_millis"), errors="coerce")
    df = df.assign(millis=millis)
    rows = []
    for key, r in df.groupby("race_key", sort=True):
        w = r[r["win"]]
        second = r[r["finish"] == 2]
        margin = np.nan
        if len(w) and len(second) and w["millis"].notna().any() and second["millis"].notna().any():
            margin = (second["millis"].min() - w["millis"].min()) / 1000
        pole = r[r["pole"]]
        fl = r[r["fastest_lap"]]
        rows.append({
            "race_key": int(key), "season": int(r["season"].iloc[0]), "round": int(r["round"].iloc[0]),
            "raceName": r["raceName"].iloc[0], "circuitId": r["circuitId"].iloc[0],
            "date": r["date"].iloc[0],
            "winner": w["driverId"].iloc[0] if len(w) else None,
            "winner_name": " / ".join(w["driver_fullname"]) if len(w) else None,
            "winner_team": w["constructor_name"].iloc[0] if len(w) else None,
            "winner_grid": w["grid_pos"].min() if len(w) else np.nan,
            "pole": pole["driverId"].iloc[0] if len(pole) else None,
            "fastest_lap": fl["driverId"].iloc[0] if len(fl) else None,
            "margin_s": margin if margin == margin and margin >= 0 else np.nan,
            "starters": r["driverId"].nunique(),
            "classified": int(r["classified"].sum()),
            "finished": int(r["finished"].sum()),
            "dnfs": int(r["dnf"].sum()),
            "mechanical": int(r["dnf_mechanical"].sum()),
        })
    return pd.DataFrame(rows)


def wins_by_grid(races):
    """Nombre de victoires selon la place de depart du vainqueur (toutes saisons et par decennie)."""
    r = races.dropna(subset=["winner_grid"]).assign(decade=lambda x: (x["season"] // 10) * 10)
    r["grid"] = r["winner_grid"].astype(int)
    t = r.groupby("grid").size().rename("wins").to_frame()
    by_dec = r.pivot_table(index="grid", columns="decade", values="race_key", aggfunc="count", fill_value=0)
    by_dec.columns = [f"d{c}" for c in by_dec.columns]
    return t.join(by_dec).reset_index()


# --- records -------------------------------------------------------------------------------------

def _rec(key, label, table, col, desc=True, where=None, unit="", kind="n"):
    return {"key": key, "label": label, "table": table, "col": col, "desc": desc, "where": where,
            "unit": unit, "kind": kind}


def _no_win(t):
    return t["wins"] == 0


RECORD_GROUPS = [
    ("Carrière", [
        _rec("wins", "Victoires", "drivers", "wins", unit="victoires"),
        _rec("poles", "Pole positions", "drivers", "poles", unit="poles"),
        _rec("podiums", "Podiums", "drivers", "podiums", unit="podiums"),
        _rec("titles", "Titres mondiaux", "drivers", "titles", unit="titres"),
        _rec("runner_up", "Titres de vice-champion", "drivers", "runner_up", unit="fois 2e"),
        _rec("second_places", "Deuxièmes places", "drivers", "second_places", unit="fois 2e"),
        _rec("starts", "Départs", "drivers", "starts", unit="départs"),
        _rec("points", "Points (sprints inclus)", "drivers", "points", unit="pts"),
        _rec("modern_points", "Points au barème actuel", "drivers", "modern_points", unit="pts"),
        _rec("points_finishes", "Arrivées dans les points", "drivers", "points_finishes", unit="fois"),
        _rec("front_rows", "Départs en première ligne", "drivers", "front_rows", unit="fois"),
        _rec("fastest_laps", "Meilleurs tours (2004+)", "drivers", "fastest_laps", unit="tours"),
        _rec("hat_tricks", "Hat-tricks : pole, victoire, meilleur tour (2004+)", "drivers", "hat_tricks",
             unit="fois"),
        _rec("laps", "Tours parcourus", "drivers", "laps", unit="tours"),
        _rec("seasons", "Saisons disputées", "drivers", "seasons", unit="saisons"),
        _rec("teams", "Équipes différentes", "drivers", "teams", unit="équipes"),
        _rec("circuits_won", "Circuits différents gagnés", "drivers", "circuits_won", unit="circuits"),
        _rec("teams_won_with", "Équipes différentes avec qui gagner", "drivers", "teams_won_with", unit="équipes"),
        _rec("home_wins", "Victoires à domicile", "drivers", "home_wins", unit="victoires"),
        _rec("sprint_wins", "Victoires en sprint", "drivers", "sprint_wins", unit="sprints"),
        _rec("elo_peak", "Elo le plus haut", "drivers", "elo_peak", unit="Elo"),
    ]),
    ("Efficacité", [
        _rec("win_rate", "Taux de victoire (50 départs min.)", "drivers", "win_rate",
             where=lambda t: t["starts"] >= 50, kind="pct"),
        _rec("pole_rate", "Taux de pole (50 départs min.)", "drivers", "pole_rate",
             where=lambda t: t["starts"] >= 50, kind="pct"),
        _rec("podium_rate", "Taux de podium (50 départs min.)", "drivers", "podium_rate",
             where=lambda t: t["starts"] >= 50, kind="pct"),
        _rec("pole_conversion", "Poles transformées en victoire (20 poles min.)", "drivers", "pole_conversion",
             where=lambda t: t["poles"] >= 20, kind="pct"),
        _rec("tm_race_h2h_rate", "Devant le coéquipier en course (50 duels min.)", "drivers", "tm_race_h2h_rate",
             where=lambda t: (t["tm_won"] + t["tm_lost"]) >= 50, kind="pct"),
        _rec("tm_clean_h2h_rate", "Devant le coéquipier, casses exclues (50 duels min.)", "drivers",
             "tm_clean_h2h_rate", where=lambda t: (t["tm_clean_won"] + t["tm_clean_lost"]) >= 50, kind="pct"),
        _rec("peak3", "Meilleur pic sur 3 saisons, au barème actuel", "driver_peaks", "rate", kind="dec",
             unit="pts par course"),
        _rec("tm_grid_h2h_rate", "Devant le coéquipier sur la grille (50 duels min.)", "drivers",
             "tm_grid_h2h_rate", where=lambda t: (t["tm_grid_won"] + t["tm_grid_lost"]) >= 50, kind="pct"),
        _rec("finish_rate", "Courses classées (100 départs min.)", "drivers", "finish_rate",
             where=lambda t: t["starts"] >= 100, kind="pct"),
        _rec("avg_gained", "Places gagnées par course (100 départs min.)", "drivers", "avg_gained",
             where=lambda t: t["starts"] >= 100, kind="dec", unit="places"),
    ]),
    ("Séries", [
        _rec("streak_win", "Victoires consécutives", "drivers", "streak_win", unit="d'affilée"),
        _rec("streak_podium", "Podiums consécutifs", "drivers", "streak_podium", unit="d'affilée"),
        _rec("streak_points_finish", "Courses dans les points d'affilée", "drivers", "streak_points_finish",
             unit="d'affilée"),
        _rec("streak_classified", "Courses classé d'affilée", "drivers", "streak_classified", unit="d'affilée"),
        _rec("team_streak", "Victoires consécutives d'une équipe", "constructors", "streak_win", unit="d'affilée"),
        _rec("team_podium_streak", "Courses avec un podium d'affilée (équipe)", "constructors", "streak_podium",
             unit="d'affilée"),
    ]),
    ("Âges", [
        _rec("age_debut", "Plus jeune au départ", "drivers", "age_debut", desc=False, kind="age"),
        _rec("age_first_points", "Plus jeune à marquer", "drivers", "age_first_points", desc=False, kind="age"),
        _rec("age_first_podium", "Plus jeune sur le podium", "drivers", "age_first_podium", desc=False, kind="age"),
        _rec("age_first_pole", "Plus jeune en pole", "drivers", "age_first_pole", desc=False, kind="age"),
        _rec("age_first_win", "Plus jeune vainqueur", "drivers", "age_first_win", desc=False, kind="age"),
        _rec("age_first_title", "Plus jeune champion", "drivers", "age_first_title", desc=False, kind="age"),
        _rec("age_last_win", "Plus vieux vainqueur", "drivers", "age_last_win", kind="age"),
        _rec("age_last_race", "Plus vieux au départ", "drivers", "age_last_race", kind="age"),
        _rec("win_span_years", "Plus longue carrière victorieuse (1re à dernière victoire)", "drivers",
             "win_span_years", unit="ans"),
    ]),
    ("Malchance", [
        _rec("starts_before_first_win", "Plus longue attente avant la 1re victoire", "drivers",
             "starts_before_first_win", unit="départs"),
        _rec("starts_no_win", "Départs sans jamais gagner", "drivers", "starts", where=_no_win, unit="départs"),
        _rec("podiums_no_win", "Podiums sans jamais gagner", "drivers", "podiums", where=_no_win, unit="podiums"),
        _rec("points_no_win", "Points sans jamais gagner", "drivers", "points", where=_no_win, unit="pts"),
        _rec("starts_no_points", "Départs sans jamais marquer", "drivers", "starts",
             where=lambda t: t["points"] == 0, unit="départs"),
        _rec("dnfs", "Abandons", "drivers", "dnfs", unit="abandons"),
        _rec("dnf_mechanical", "Casses mécaniques", "drivers", "dnf_mechanical", unit="casses"),
        _rec("dnf_accident", "Abandons sur accident", "drivers", "dnf_accident", unit="accidents"),
        _rec("dsq", "Disqualifications", "drivers", "dsq", unit="fois"),
    ]),
    ("En une saison", [
        _rec("season_wins", "Victoires en une saison", "driver_seasons", "wins", unit="victoires"),
        _rec("season_poles", "Poles en une saison", "driver_seasons", "poles", unit="poles"),
        _rec("season_podiums", "Podiums en une saison", "driver_seasons", "podiums", unit="podiums"),
        _rec("season_points", "Points en une saison", "driver_seasons", "points", unit="pts"),
        _rec("season_win_rate", "Taux de victoire sur une saison (8 départs min.)", "driver_seasons", "win_rate",
             where=lambda t: t["starts"] >= 8, kind="pct"),
        _rec("season_margin", "Plus large marge au championnat", "seasons", "margin", unit="pts"),
        _rec("season_close", "Championnat le plus serré", "seasons", "margin", desc=False, unit="pt"),
        _rec("season_dominance", "Part des victoires du champion", "seasons", "champion_win_share", kind="pct"),
        _rec("season_spare", "Titre joué le plus tôt (1991+)", "seasons", "races_to_spare",
             unit="courses avant la fin"),
        _rec("season_winners", "Vainqueurs différents en une saison", "seasons", "different_winners",
             unit="vainqueurs"),
        _rec("season_dnf", "Saison la plus meurtrière (taux d'abandon)", "seasons", "dnf_rate", kind="pct"),
        _rec("team_season_wins", "Victoires d'une équipe en une saison", "constructor_seasons", "wins",
             unit="victoires"),
        _rec("team_season_rate", "Taux de victoire d'une équipe sur une saison", "constructor_seasons", "win_rate",
             where=lambda t: t["races"] >= 8, kind="pct"),
        _rec("team_season_one_twos", "Doublés d'une équipe en une saison", "constructor_seasons", "one_twos",
             unit="doublés"),
    ]),
    ("Courses", [
        _rec("race_close", "Arrivée la plus serrée", "races", "margin_s", desc=False, kind="sec"),
        _rec("race_gap", "Plus large victoire", "races", "margin_s", kind="sec"),
        _rec("race_comeback", "Vainqueur parti le plus loin", "races", "winner_grid", kind="grid"),
        _rec("race_survivors", "Moins de pilotes à l'arrivée", "races", "finished", desc=False,
             where=lambda t: t["season"] != 2005, unit="à l'arrivée"),
        _rec("race_dnfs", "Plus d'abandons dans une course", "races", "dnfs", unit="abandons"),
    ]),
    ("Équipes", [
        _rec("team_wins", "Victoires", "constructors", "wins", unit="victoires"),
        _rec("team_titles", "Titres constructeurs", "constructors", "titles", unit="titres"),
        _rec("team_poles", "Pole positions", "constructors", "poles", unit="poles"),
        _rec("team_podiums", "Podiums", "constructors", "podiums", unit="podiums"),
        _rec("team_one_twos", "Doublés", "constructors", "one_twos", unit="doublés"),
        _rec("team_lockouts", "Premières lignes monopolisées", "constructors", "front_row_lockouts", unit="fois"),
        _rec("team_races", "Grands Prix disputés", "constructors", "races", unit="GP"),
        _rec("team_winning_drivers", "Pilotes différents vainqueurs", "constructors", "winning_drivers",
             unit="pilotes"),
        _rec("team_win_rate", "Taux de victoire (50 GP min.)", "constructors", "win_rate",
             where=lambda t: t["races"] >= 50, kind="pct"),
        _rec("team_drought", "Plus longue disette (équipes qui ont déjà gagné)", "constructors", "longest_drought",
             unit="GP"),
        _rec("team_fastest", "Meilleurs tours (2004+)", "constructors", "fastest_laps", unit="tours"),
    ]),
]
RECORD_SPECS = [spec for _, specs in RECORD_GROUPS for spec in specs]

ID_COLUMNS = {"drivers": "driverId", "constructors": "constructorId", "seasons": "season",
              "driver_seasons": "driverId", "driver_peaks": "driverId", "constructor_seasons": "constructorId",
              "races": "race_key"}


def _record_row(table, r, col):
    if table == "drivers":
        name, sub = r.get("name"), r.get("nationality")
    elif table == "constructors":
        name, sub = r.get("name"), None
    elif table == "seasons":
        name, sub = r.get("champion"), str(r["season"])
    elif table in ("driver_seasons", "driver_peaks", "constructor_seasons"):
        name, sub = r.get("name"), f"{r['season']}" + (f", {r['team']}" if r.get("team") else "")
    else:  # races
        name, sub = r.get("winner_name"), f"{r['season']} {r['raceName']}"
    return {"id": _plain(r[ID_COLUMNS[table]]), "name": _plain(name), "sub": _plain(sub), "value": _plain(r[col])}


def records(tables, n=10):
    """Top n de chaque record (liste de dicts, prete pour le JSON), groupes par famille."""
    out = []
    for group, specs in RECORD_GROUPS:
        for spec in specs:
            t = tables.get(spec["table"])
            if t is None or spec["col"] not in t:
                continue
            sub = t[t[spec["col"]].notna()]
            if spec["where"] is not None:
                try:
                    sub = sub[spec["where"](sub)]
                except KeyError:
                    continue
            sub = sub.sort_values(spec["col"], ascending=not spec["desc"], kind="stable").head(n)
            out.append({
                "key": spec["key"], "group": group, "label": spec["label"], "table": spec["table"],
                "unit": spec["unit"], "kind": spec["kind"],
                "rows": [_record_row(spec["table"], r, spec["col"]) for _, r in sub.iterrows()],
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
    if isinstance(v, pd.Timestamp):
        return v.date().isoformat()
    return v


# --- tout ----------------------------------------------------------------------------------------

def compute_all(results, drivers=None, constructors=None, circuits=None, driver_standings=None,
                constructor_standings=None, qualifying=None, pitstops=None, elo=None, sprints=None):
    """Calcule toutes les tables. Les entrees optionnelles absentes donnent des tables en moins."""
    results = group_constructors(results, "constructor_name")
    constructor_standings = group_constructors(constructor_standings, "constructor_name")
    qualifying = group_constructors(qualifying)
    sprints = group_constructors(sprints)
    if pitstops is not None and "constructorId" in pitstops:
        pitstops = group_constructors(pitstops)
    if circuits is not None:
        results = results.merge(circuits[["circuitId", "country"]], on="circuitId", how="left")
    df = prepare(results, drivers, qualifying, sprints)
    tables = {}
    extra_poles = non_starter_poles(results)
    drivers_t = driver_table(df, driver_standings, elo, sprints, extra_poles)
    duels = teammate_table(df)
    tables["drivers"] = drivers_t.merge(teammate_career(duels), on="driverId", how="left")
    tables["teammates"] = duels
    tables["constructors"] = constructor_table(df, constructor_standings, sprints, extra_poles)
    if constructors is not None:
        fam = constructors.assign(family=constructors["constructorId"].map(constructor_family))
        nat = fam.sort_values("family").drop_duplicates("family").set_index("family")["nationality"]
        nat.update(constructors.set_index("constructorId")["nationality"])
        tables["constructors"]["nationality"] = tables["constructors"]["constructorId"].map(nat)
    tables["seasons"] = season_table(df, driver_standings, constructor_standings, sprints)
    tables["circuits"] = circuit_table(df, circuits)
    if "nationality" in tables["drivers"]:
        tables["nationalities"] = nationality_table(tables["drivers"])
    tables["decades"] = decade_table(df)
    tables["driver_seasons"] = driver_season_table(df, driver_standings, elo, sprints)
    tables["driver_peaks"] = driver_peaks(tables["driver_seasons"])
    peaks = tables["driver_peaks"].set_index("driverId")
    tables["drivers"]["peak3_rate"] = tables["drivers"]["driverId"].map(peaks["rate"])
    tables["drivers"]["peak3_years"] = tables["drivers"]["driverId"].map(peaks["season"])
    tables["constructor_seasons"] = constructor_season_table(df, constructor_standings)
    tables["races"] = race_table(df)
    tables["wins_by_grid"] = wins_by_grid(tables["races"])
    if qualifying is not None and len(qualifying):
        tables["qualifying"] = qualifying_table(complete_seasons(qualifying, results))
    if pitstops is not None and len(pitstops):
        tables["pitstops"], tables["pitstops_per_race"] = pitstop_table(pitstops, results)
    return tables
