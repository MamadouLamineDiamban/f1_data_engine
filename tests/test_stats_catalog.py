"""
Tests du catalogue de statistiques sur une mini-saison ecrite a la main :
chaque valeur attendue se recompte a l'oeil dans RACES ci-dessous.
"""
import numpy as np
import pandas as pd
import pytest

from src.stats import catalog

# (round, driverId, constructorId, grid, positionText, points, status, fastest_lap_rank)
RACES = [
    (1, "ana", "red", 1, "1", 25, "Finished", "1"),
    (1, "bob", "red", 2, "2", 18, "Finished", "2"),
    (1, "cid", "blue", 3, "3", 15, "+1 Lap", "3"),
    (1, "dan", "blue", 4, "R", 0, "Engine", "4"),
    (2, "ana", "red", 1, "1", 25, "Finished", "2"),
    (2, "cid", "blue", 2, "2", 18, "Finished", "1"),
    (2, "bob", "red", 4, "3", 15, "Finished", "3"),
    (2, "dan", "blue", 3, "R", 0, "Collision", "4"),
    (3, "cid", "blue", 6, "1", 25, "Finished", "1"),
    (3, "dan", "blue", 2, "2", 18, "Finished", "2"),
    (3, "bob", "red", 1, "R", 0, "Gearbox", "3"),
    (3, "ana", "red", 0, "D", 0, "Disqualified", "4"),
    # Classe malgre un statut "Withdrew" (cas reel : Frentzen, Monaco 1996) : c'est un depart
    (3, "fay", "blue", 9, "3", 15, "Withdrew", "5"),
    # Forfait sans un tour : ne compte pas comme depart
    (3, "eve", "red", 0, "W", 0, "Withdrew", None),
]


def make_results():
    rows = []
    for rnd, d, c, grid, ptext, pts, status, fl in RACES:
        rows.append({
            "season": 2030, "round": rnd, "raceName": f"GP {rnd}", "date": pd.Timestamp(2030, 3, rnd * 7),
            "circuitId": "alpha" if rnd < 3 else "beta", "driverId": d, "driver_fullname": d.title(),
            "constructorId": c, "constructor_name": c.title(), "grid": float(grid),
            "position": float(ptext) if ptext.isdigit() else np.nan, "positionText": ptext,
            "points": float(pts), "status": status, "laps": 0 if ptext == "W" else 50, "fastest_lap_rank": fl,
        })
    return pd.DataFrame(rows)


DRIVERS = pd.DataFrame({
    "driverId": ["ana", "bob", "cid", "dan", "eve"],
    "dateOfBirth": pd.to_datetime(["2010-03-07", "2000-01-01", "1995-01-01", "1990-01-01", "1990-01-01"]),
    "nationality": ["Italian", "British", "French", "German", "Dutch"],
})
CIRCUITS = pd.DataFrame({"circuitId": ["alpha", "beta"], "circuitName": ["Alpha", "Beta"],
                         "city": ["A", "B"], "country": ["Italy", "France"]})
STANDINGS = pd.DataFrame({
    "season": [2030] * 4, "round": [3] * 4, "position": [1.0, 2.0, 3.0, 4.0],
    "points": [58.0, 50.0, 33.0, 18.0], "wins": [1, 2, 0, 0], "driverId": ["cid", "ana", "bob", "dan"],
})
TEAM_STANDINGS = pd.DataFrame({
    "season": [2030] * 2, "round": [3] * 2, "position": [1.0, 2.0], "points": [83.0, 76.0],
    "wins": [2, 1], "constructorId": ["red", "blue"],
})


@pytest.fixture
def tables():
    return catalog.compute_all(make_results(), drivers=DRIVERS, circuits=CIRCUITS,
                               driver_standings=STANDINGS, constructor_standings=TEAM_STANDINGS)


def row(table, key, value):
    t = table.set_index(key)
    return t.loc[value]


def test_longest_run():
    assert catalog.longest_run([True, True, False, True, True, True, False]) == 3
    assert catalog.longest_run([]) == 0


def test_prepare_exclut_les_forfaits_et_classe_les_abandons():
    df = catalog.prepare(make_results())
    assert "eve" not in set(df["driverId"])
    assert "fay" in set(df["driverId"])
    assert len(df) == 13
    dan = df[df["driverId"] == "dan"].set_index("round")
    assert dan.loc[1, "dnf_mechanical"] and not dan.loc[1, "dnf_accident"]
    assert dan.loc[2, "dnf_accident"] and not dan.loc[2, "dnf_mechanical"]
    ana3 = df[(df["driverId"] == "ana") & (df["round"] == 3)].iloc[0]
    assert ana3["dsq"] and ana3["dnf"] and not ana3["dnf_mechanical"]
    # '+1 Lap' : arrive, classe
    assert df[(df["driverId"] == "cid") & (df["round"] == 1)]["finished"].item()


def test_carriere_pilote(tables):
    ana = row(tables["drivers"], "driverId", "ana")
    assert (ana.starts, ana.wins, ana.poles, ana.podiums) == (3, 2, 2, 2)
    assert ana.fastest_laps == 1 and ana.hat_tricks == 1
    assert ana.points == 50 and ana.dsq == 1
    assert ana.streak_win == 2 and ana.wins_from_pole == 2 and ana.pole_conversion == 1
    # Ne a 20 ans pile le jour de la course 1 (7 mars 2030)
    assert ana.age_first_win == pytest.approx(20.0, abs=0.01)
    # Italienne, deux victoires en Italie
    assert ana.home_wins == 2

    cid = row(tables["drivers"], "driverId", "cid")
    assert cid.titles == 1 and cid.wins == 1 and cid.lowest_grid_win == 6
    assert cid.podiums == 3 and cid.streak_podium == 3
    # Victoire en France pour un Francais
    assert cid.home_wins == 1
    assert cid.modern_points == 15 + 18 + 25
    assert cid.starts_before_first_win == 2

    dan = row(tables["drivers"], "driverId", "dan")
    assert dan.dnfs == 2 and dan.dnf_mechanical == 1 and dan.dnf_accident == 1
    assert dan.finish_rate == pytest.approx(1 / 3)


def test_coequipiers(tables):
    duels = tables["teammates"].set_index(["constructorId", "driverId_a", "driverId_b"])
    red = duels.loc[("red", "ana", "bob")]
    # Course 3 : Ana disqualifiee et Bob abandonne -> pas de decision
    assert (red.races, red.race_a, red.race_b) == (3, 2, 0)
    # Grille : Ana devant en 1 et 2 ; course 3, Ana part des stands (grid 0) -> Bob devant
    assert (red.grid_a, red.grid_b) == (2, 1)
    blue = duels.loc[("blue", "cid", "dan")]
    assert (blue.race_a, blue.race_b) == (3, 0)
    d = tables["drivers"].set_index("driverId")
    assert d.loc["cid", "tm_race_h2h_rate"] == 1.0
    # Casses exclues : course 1, Dan casse -> le duel ne compte pas ; course 2, son accident compte
    assert (blue.clean_a, blue.clean_b) == (2, 0)
    # Cid : 2 duels gagnes contre Dan, 1 contre Fay
    assert d.loc["cid", "tm_clean_won"] == 3 and d.loc["cid", "tm_clean_h2h_rate"] == 1.0


def test_meilleur_pic_sur_trois_saisons():
    seasons = pd.DataFrame({
        "driverId": ["x"] * 4 + ["y"] * 3 + ["z"] * 3,
        "season": [2001, 2002, 2003, 2004, 2001, 2003, 2004, 2001, 2002, 2003],
        "name": ["X"] * 4 + ["Y"] * 3 + ["Z"] * 3,
        "team": ["A", "A", "B", "B", "A", "A", "A", "C", "C", "C"],
        "starts": [10, 10, 10, 10, 10, 10, 10, 2, 2, 2],
        "wins": [0, 5, 5, 5, 0, 0, 0, 2, 2, 2],
        "modern_points": [50, 150, 200, 250, 100, 100, 100, 50, 50, 50],
    })
    peaks = catalog.driver_peaks(seasons).set_index("driverId")
    # X : 2002 a 2004 (600 points en 30 departs) bat 2001 a 2003 (400 en 30)
    assert peaks.loc["x", "rate"] == pytest.approx(20.0) and peaks.loc["x", "season"] == "2002 à 2004"
    assert peaks.loc["x", "team"] == "A puis B" and peaks.loc["x", "wins"] == 15
    # Y n'a pas trois saisons d'affilee ; Z n'a que 6 departs
    assert "y" not in peaks.index and "z" not in peaks.index


def test_equipes(tables):
    red = row(tables["constructors"], "constructorId", "red")
    assert (red.races, red.wins, red.one_twos, red.front_row_lockouts) == (3, 2, 1, 1)
    assert red.titles == 1 and red.streak_win == 2 and red.longest_drought == 1
    assert red.podiums == 4 and red.winning_drivers == 1
    blue = row(tables["constructors"], "constructorId", "blue")
    assert blue.one_twos == 1 and blue.wins == 1 and blue.longest_drought == 2
    assert blue.mechanical_rate == pytest.approx(1 / 7)


def test_saison(tables):
    s = tables["seasons"].iloc[0]
    assert (s.races, s.drivers, s.different_winners, s.different_polesitters) == (3, 5, 2, 2)
    assert s.champion == "cid" and s.margin == 8 and s.champion_win_share == pytest.approx(1 / 3)
    assert s.constructor_champion == "red"
    assert s.lowest_grid_win == 6 and s.rookies == 5
    # 4 non classes (dont la disqualification) sur 13 departs
    assert s.dnf_rate == pytest.approx(4 / 13)


def test_circuits_nationalites_decennies(tables):
    alpha = row(tables["circuits"], "circuitId", "alpha")
    assert (alpha.races, alpha.top_driver, alpha.top_driver_wins, alpha.pole_win_rate) == (2, "ana", 2, 1.0)
    assert alpha.country == "Italy"
    nat = row(tables["nationalities"], "nationality", "French")
    assert (nat.drivers, nat.wins, nat.titles) == (1, 1, 1)
    dec = tables["decades"].iloc[0]
    assert (dec.decade, dec.top_driver, dec.top_team, dec.top_team_wins) == (2030, "ana", "red", 2)


def test_records(tables):
    recs = {r["key"]: r for r in catalog.records(tables)}
    assert recs["wins"]["rows"][0] == {"id": "ana", "name": "Ana", "sub": "Italian", "value": 2}
    assert recs["titles"]["rows"][0]["id"] == "cid"
    assert recs["age_first_win"]["rows"][0]["id"] == "ana"
    # Filtre de 50 departs : personne ici
    assert recs["win_rate"]["rows"] == []


def test_titre_joue_avant_la_fin():
    # 4 manches a 10 points max : apres la manche 2, 20-0 avec 20 points en jeu -> pas encore ;
    # apres la manche 3, 30-0 avec 10 en jeu -> joue
    rows = []
    for rnd in range(1, 5):
        rows += [{"round": rnd, "driverId": "a", "points": 10.0}, {"round": rnd, "driverId": "b", "points": 0.0}]
    assert catalog.clinch_round(pd.DataFrame(rows)) == 2 + 1
    # Un sprint par manche (5 points max) repousse le titre a la derniere manche
    sprints = pd.DataFrame([{"round": r, "driverId": "b", "points": 5.0} for r in range(1, 5)])
    assert catalog.clinch_round(pd.DataFrame(rows), sprints) == 4


def test_sprints_ajoutes_aux_points():
    sprints = pd.DataFrame({"season": [2030], "round": [2], "driverId": ["dan"], "constructorId": ["blue"],
                            "position": [1.0], "points": [8.0]})
    t = catalog.compute_all(make_results(), drivers=DRIVERS, sprints=sprints)
    dan = row(t["drivers"], "driverId", "dan")
    assert dan.points == 18 + 8 and dan.sprint_wins == 1 and dan.wins == 0


def test_qualifications():
    q = pd.DataFrame({
        "season": [2030] * 4, "round": [1] * 4, "driverId": ["ana", "bob", "cid", "dan"],
        "constructorId": ["red", "red", "blue", "blue"], "position": [1.0, 2.0, 3.0, 4.0],
        "q1_s": [80.0, 80.5, 81.0, 82.0], "q2_s": [79.0, 79.5, 80.0, np.nan], "q3_s": [78.0, 78.78, np.nan, np.nan],
    })
    t = catalog.qualifying_table(q).set_index("driverId")
    assert t.loc["ana", "q_poles"] == 1 and t.loc["ana", "q3_appearances"] == 1
    assert t.loc["bob", "median_gap_to_pole_pct"] == pytest.approx(1.0)
    assert t.loc["cid", "q_h2h_rate"] == 1.0 and t.loc["dan", "q_h2h_rate"] == 0.0
    # Pole officielle = 1er sur la grille, meme si un autre a ete plus rapide en qualifs
    res = make_results()
    res.loc[(res["round"] == 1) & (res["driverId"] == "ana"), "grid"] = 5.0
    res.loc[(res["round"] == 1) & (res["driverId"] == "bob"), "grid"] = 1.0
    df = catalog.prepare(res, qualifying=q)
    assert df[(df["round"] == 1) & df["pole"]]["driverId"].tolist() == ["bob"]
    # Week-end sprint 2022 : la pole revient au plus rapide des qualifications
    res22, q22 = res.assign(season=2022), q.assign(season=2022)
    sprints = pd.DataFrame({"season": [2022], "round": [1], "driverId": ["bob"], "points": [8.0]})
    df = catalog.prepare(res22, qualifying=q22, sprints=sprints)
    assert df[(df["round"] == 1) & df["pole"]]["driverId"].tolist() == ["ana"]


def test_forfait_apres_quelques_tours_compte_comme_depart():
    # Cas reel : Lauda, Japon 1976, marque W par l'API apres 2 tours
    res = make_results()
    res.loc[res["driverId"] == "eve", "laps"] = 2
    assert "eve" in set(catalog.prepare(res)["driverId"])


def test_pole_gardee_sans_prendre_le_depart():
    # Le poleman casse au tour de formation (forfait W) : pas de depart, mais la pole compte
    res = make_results()
    res.loc[res["driverId"] == "eve", "grid"] = 1.0
    res.loc[(res["round"] == 3) & (res["driverId"] == "bob"), "grid"] = 2.0
    t = catalog.compute_all(res, drivers=DRIVERS)
    eve = row(t["drivers"], "driverId", "eve") if "eve" in set(t["drivers"]["driverId"]) else None
    assert eve is None  # aucun depart : pas de fiche
    assert row(t["constructors"], "constructorId", "red").poles == 3


def test_victoire_partagee_compte_une_fois_pour_l_equipe():
    res = make_results()
    shared = res[(res["round"] == 1) & (res["driverId"] == "ana")].assign(driverId="gus", driver_fullname="Gus")
    res = pd.concat([res, shared], ignore_index=True)
    t = catalog.compute_all(res, drivers=DRIVERS)
    assert row(t["constructors"], "constructorId", "red").wins == 2
    assert row(t["drivers"], "driverId", "gus").wins == 1


def test_equipes_regroupees_par_chassis():
    assert catalog.constructor_family("lotus-climax") == "team_lotus"
    assert catalog.constructor_family("cooper-maserati") == "cooper"
    assert catalog.constructor_family("red_bull") == "red_bull"
    res = make_results()
    reds = res.index[res["constructorId"] == "red"]
    res.loc[reds, "constructorId"] = ["red-alpha" if i % 2 else "red-beta" for i in range(len(reds))]
    res.loc[res["constructorId"].str.startswith("red"), "constructor_name"] = "Red-Alpha"
    t = catalog.compute_all(res, drivers=DRIVERS)
    red = row(t["constructors"], "constructorId", "red")
    assert red.wins == 2 and red["name"] == "Red"


def test_saisons_par_pilote_courses_et_places_de_depart(tables):
    ds = tables["driver_seasons"].set_index("driverId")
    assert (ds.loc["ana", "wins"], ds.loc["ana", "position"], ds.loc["ana", "points"]) == (2, 2.0, 50.0)
    cs = tables["constructor_seasons"].set_index("constructorId")
    assert (cs.loc["red", "wins"], cs.loc["red", "one_twos"], cs.loc["red", "position"]) == (2, 1, 1.0)
    races = tables["races"].set_index("round")
    assert races.loc[3, "winner"] == "cid" and races.loc[3, "winner_grid"] == 6
    assert (races.loc[3, "finished"], races.loc[3, "dnfs"], races.loc[1, "starters"]) == (2, 2, 4)
    grid = tables["wins_by_grid"].set_index("grid")["wins"]
    assert grid.to_dict() == {1: 2, 6: 1}
    recs = {r["key"]: r for r in catalog.records(tables)}
    assert recs["race_comeback"]["rows"][0]["value"] == 6
    assert recs["season_wins"]["rows"][0]["id"] == "ana"


def test_ecart_a_l_arrivee():
    res = make_results()
    res["time_millis"] = None
    res.loc[(res["round"] == 1) & (res["driverId"] == "ana"), "time_millis"] = "5000000"
    res.loc[(res["round"] == 1) & (res["driverId"] == "bob"), "time_millis"] = "5000250"
    races = catalog.compute_all(res)["races"].set_index("round")
    assert races.loc[1, "margin_s"] == pytest.approx(0.25)
    assert np.isnan(races.loc[2, "margin_s"])
