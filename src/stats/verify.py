"""
Recoupe le catalogue de statistiques avec des chiffres officiels connus.

    python -m src.stats.verify          # ou : make verify

Trois familles de controles, sur les Parquet de data/processed :

1. References publiques : champions pilotes et constructeurs de chaque saison,
   bilans de carriere de pilotes (arretes a la fin 2025 pour que les chiffres des
   pilotes en activite ne bougent plus), manche du titre.
2. Coherence interne : pour chaque pilote et chaque saison, victoires recomptees
   depuis les resultats = victoires du classement officiel ; et, quand tous les
   resultats comptent (1991+), points course + sprint = points du classement.
3. Integrite : un seul vainqueur par course.

Ecrit exports/stats/verification.md et renvoie le nombre d'ecarts non expliques.
"""

import sys
import unicodedata

import pandas as pd

from src import config
from src.stats import catalog
from src.stats.export_stats import load_inputs

# Bilans de carriere arretes a la fin de la saison REFERENCE_CUTOFF (sources : formula1.com, FIA,
# fiches Wikipedia des pilotes). Les poles sont les poles officielles.
REFERENCE_CUTOFF = 2025
DRIVER_CAREERS = {
    # driverId: {colonne: valeur}
    "hamilton": {"wins": 105, "poles": 104, "podiums": 202, "titles": 7},
    "michael_schumacher": {"wins": 91, "poles": 68, "podiums": 155, "titles": 7},
    "max_verstappen": {"wins": 71, "titles": 4},
    "vettel": {"wins": 53, "poles": 57, "podiums": 122, "titles": 4},
    "prost": {"wins": 51, "poles": 33, "podiums": 106, "titles": 4},
    "senna": {"wins": 41, "poles": 65, "podiums": 80, "titles": 3},
    "alonso": {"wins": 32, "poles": 22, "podiums": 106, "titles": 2},
    "mansell": {"wins": 31, "poles": 32, "podiums": 59, "titles": 1},
    "stewart": {"wins": 27, "poles": 17, "podiums": 43, "titles": 3},
    "clark": {"wins": 25, "poles": 33, "podiums": 32, "titles": 2},
    "lauda": {"wins": 25, "poles": 24, "podiums": 54, "titles": 3},
    "fangio": {"wins": 24, "poles": 29, "podiums": 35, "titles": 5},
    "piquet": {"wins": 23, "poles": 24, "podiums": 60, "titles": 3},
    "rosberg": {"wins": 23, "poles": 30, "podiums": 57, "titles": 1},
    "damon_hill": {"wins": 22, "poles": 20, "podiums": 42, "titles": 1},
    "raikkonen": {"wins": 21, "poles": 18, "podiums": 103, "titles": 1},
    "hakkinen": {"wins": 20, "poles": 26, "podiums": 51, "titles": 2},
    "button": {"wins": 15, "poles": 8, "podiums": 50, "titles": 1},
}

# Departs (courses reellement disputees, sans les forfaits ni les non-qualifications) de pilotes retraites
DRIVER_STARTS = {
    "michael_schumacher": 306, "raikkonen": 349, "button": 306, "vettel": 299, "rosberg": 206,
    "prost": 199, "senna": 161, "piquet": 204, "mansell": 187, "lauda": 171, "hakkinen": 161,
    "damon_hill": 115, "stewart": 99, "clark": 72, "fangio": 51,
}

# Bilans des constructeurs a la fin de REFERENCE_CUTOFF (equipes regroupees par chassis : Lotus-Climax et
# Lotus-Ford comptent pour Team Lotus)
CONSTRUCTOR_CAREERS = {
    "ferrari": {"wins": 248, "titles": 16}, "mclaren": {"wins": 203, "titles": 10},
    "williams": {"wins": 114, "titles": 9}, "mercedes": {"wins": 131, "titles": 8},
    "red_bull": {"wins": 130, "titles": 6}, "team_lotus": {"wins": 79, "titles": 7},
    "brabham": {"wins": 35, "titles": 2}, "renault": {"wins": 35, "titles": 2},
    "benetton": {"wins": 27, "titles": 1}, "tyrrell": {"wins": 23, "titles": 1},
    "brm": {"wins": 17, "titles": 1}, "cooper": {"wins": 16, "titles": 2},
    "matra": {"wins": 9, "titles": 1},
}

# Victoires officiellement partagees entre deux pilotes d'une meme voiture
SHARED_WINS = {
    195104: "France 1951, Fangio et Fagioli",
    195601: "Argentine 1956, Fangio et Musso",
    195705: "Grande-Bretagne 1957, Moss et Brooks",
}

# Champions du monde pilotes (nom complet) et constructeurs (mot du nom de l'equipe)
DRIVER_CHAMPIONS = {
    1950: "Nino Farina", 1951: "Juan Fangio", 1952: "Alberto Ascari", 1953: "Alberto Ascari",
    1954: "Juan Fangio", 1955: "Juan Fangio", 1956: "Juan Fangio", 1957: "Juan Fangio",
    1958: "Mike Hawthorn", 1959: "Jack Brabham", 1960: "Jack Brabham", 1961: "Phil Hill",
    1962: "Graham Hill", 1963: "Jim Clark", 1964: "John Surtees", 1965: "Jim Clark", 1966: "Jack Brabham",
    1967: "Denny Hulme", 1968: "Graham Hill", 1969: "Jackie Stewart", 1970: "Jochen Rindt",
    1971: "Jackie Stewart", 1972: "Emerson Fittipaldi", 1973: "Jackie Stewart", 1974: "Emerson Fittipaldi",
    1975: "Niki Lauda", 1976: "James Hunt", 1977: "Niki Lauda", 1978: "Mario Andretti",
    1979: "Jody Scheckter", 1980: "Alan Jones", 1981: "Nelson Piquet", 1982: "Keke Rosberg",
    1983: "Nelson Piquet", 1984: "Niki Lauda", 1985: "Alain Prost", 1986: "Alain Prost",
    1987: "Nelson Piquet", 1988: "Ayrton Senna", 1989: "Alain Prost", 1990: "Ayrton Senna",
    1991: "Ayrton Senna", 1992: "Nigel Mansell", 1993: "Alain Prost", 1994: "Michael Schumacher",
    1995: "Michael Schumacher", 1996: "Damon Hill", 1997: "Jacques Villeneuve", 1998: "Mika Hakkinen",
    1999: "Mika Hakkinen", 2000: "Michael Schumacher", 2001: "Michael Schumacher",
    2002: "Michael Schumacher", 2003: "Michael Schumacher", 2004: "Michael Schumacher",
    2005: "Fernando Alonso", 2006: "Fernando Alonso", 2007: "Kimi Raikkonen", 2008: "Lewis Hamilton",
    2009: "Jenson Button", 2010: "Sebastian Vettel", 2011: "Sebastian Vettel", 2012: "Sebastian Vettel",
    2013: "Sebastian Vettel", 2014: "Lewis Hamilton", 2015: "Lewis Hamilton", 2016: "Nico Rosberg",
    2017: "Lewis Hamilton", 2018: "Lewis Hamilton", 2019: "Lewis Hamilton", 2020: "Lewis Hamilton",
    2021: "Max Verstappen", 2022: "Max Verstappen", 2023: "Max Verstappen", 2024: "Max Verstappen",
    2025: "Lando Norris",
    # Sacre a Mexico le 1er novembre 2026 (aljazeera.com, 02/11/2026)
    2026: "Kimi Antonelli",
}
CONSTRUCTOR_CHAMPIONS = {
    1958: "Vanwall", 1959: "Cooper", 1960: "Cooper", 1961: "Ferrari", 1962: "BRM", 1963: "Lotus",
    1964: "Ferrari", 1965: "Lotus", 1966: "Brabham", 1967: "Brabham", 1968: "Lotus", 1969: "Matra",
    1970: "Lotus", 1971: "Tyrrell", 1972: "Lotus", 1973: "Lotus", 1974: "McLaren", 1975: "Ferrari",
    1976: "Ferrari", 1977: "Ferrari", 1978: "Lotus", 1979: "Ferrari", 1980: "Williams", 1981: "Williams",
    1982: "Ferrari", 1983: "Ferrari", 1984: "McLaren", 1985: "McLaren", 1986: "Williams", 1987: "Williams",
    1988: "McLaren", 1989: "McLaren", 1990: "McLaren", 1991: "McLaren", 1992: "Williams", 1993: "Williams",
    1994: "Williams", 1995: "Benetton", 1996: "Williams", 1997: "Williams", 1998: "McLaren", 1999: "Ferrari",
    2000: "Ferrari", 2001: "Ferrari", 2002: "Ferrari", 2003: "Ferrari", 2004: "Ferrari", 2005: "Renault",
    2006: "Renault", 2007: "Ferrari", 2008: "Ferrari", 2009: "Brawn", 2010: "Red Bull", 2011: "Red Bull",
    2012: "Red Bull", 2013: "Red Bull", 2014: "Mercedes", 2015: "Mercedes", 2016: "Mercedes",
    2017: "Mercedes", 2018: "Mercedes", 2019: "Mercedes", 2020: "Mercedes", 2021: "Mercedes",
    2022: "Red Bull", 2023: "Red Bull", 2024: "McLaren", 2025: "McLaren",
    # Titre acquis au Bresil le 8 novembre 2026, 9e de Mercedes (formula1.com)
    2026: "Mercedes",
}
# Manche ou le titre pilotes a ete mathematiquement acquis (calendriers officiels)
CLINCH_ROUNDS = {
    2019: 19,  # Etats-Unis
    2020: 14,  # Turquie
    2021: 22,  # Abu Dhabi
    2022: 18,  # Japon
    2023: 17,  # Qatar (des le sprint)
    2024: 22,  # Las Vegas
    2025: 24,  # Abu Dhabi
    2026: 19,  # Mexico
}


def _norm(text):
    text = unicodedata.normalize("NFKD", str(text)).encode("ascii", "ignore").decode()
    return set(text.lower().replace("-", " ").split())


def check_references(tables, tables_cutoff, constructor_names):
    out = []
    seasons = tables["seasons"].set_index("season")
    names = tables["drivers"].set_index("driverId")["name"]
    for year, expected in DRIVER_CHAMPIONS.items():
        if year not in seasons.index or "champion" not in seasons:
            out.append(("absent", f"Champion {year}", expected, None))
            continue
        got = names.get(seasons.loc[year, "champion"], seasons.loc[year, "champion"])
        ok = _norm(expected) <= _norm(got)
        out.append(("ok" if ok else "ecart", f"Champion pilotes {year}", expected, got))
    for year, expected in CONSTRUCTOR_CHAMPIONS.items():
        if year not in seasons.index or "constructor_champion" not in seasons:
            out.append(("absent", f"Champion constructeurs {year}", expected, None))
            continue
        cid = seasons.loc[year, "constructor_champion"]
        got = constructor_names.get(cid, cid)
        ok = expected.lower() in str(got).lower()
        out.append(("ok" if ok else "ecart", f"Champion constructeurs {year}", expected, got))
    for year, expected in CLINCH_ROUNDS.items():
        if year in seasons.index and "clinched_round" in seasons:
            got = seasons.loc[year, "clinched_round"]
            out.append(("ok" if got == expected else "ecart", f"Titre joue a la manche ({year})", expected,
                        None if pd.isna(got) else int(got)))
    careers = tables_cutoff["drivers"].set_index("driverId")
    for did, expected in DRIVER_STARTS.items():
        got = careers.loc[did, "starts"] if did in careers.index else None
        # Les departs dependent de la source : l'API ne distingue pas toujours un abandon avant le
        # depart d'un abandon au 1er tour (Schumacher, Belgique 1991 ; Prost, Australie 1989)
        status = "ok" if got == expected else ("proche" if got is not None and abs(got - expected) <= 2 else "ecart")
        out.append((status, f"{did} : starts (fin {REFERENCE_CUTOFF})", expected, None if got is None else int(got)))
    for did, values in DRIVER_CAREERS.items():
        for col, expected in values.items():
            got = careers.loc[did, col] if did in careers.index else None
            label = f"{did} : {col} (fin {REFERENCE_CUTOFF})"
            out.append(("ok" if got == expected else "ecart", label, expected,
                        None if got is None else int(got)))
    teams = tables_cutoff["constructors"].set_index("constructorId")
    for cid, values in CONSTRUCTOR_CAREERS.items():
        for col, expected in values.items():
            got = teams.loc[cid, col] if cid in teams.index else None
            out.append(("ok" if got == expected else "ecart", f"{cid} : {col} (fin {REFERENCE_CUTOFF})", expected,
                        None if got is None else int(got)))
    return out


def check_consistency(df, driver_standings, sprints):
    """Victoires et points recomptes depuis les resultats contre le classement officiel."""
    out = []
    final = catalog.final_standings(driver_standings).set_index(["season", "driverId"])
    wins = df[df["win"]].groupby(["season", "driverId"]).size()
    joined = final[["wins"]].join(wins.rename("computed"), how="left").fillna({"computed": 0})
    bad = joined[joined["wins"] != joined["computed"]]
    out.append(("ok" if bad.empty else "ecart", "Victoires par pilote et par saison = classement officiel",
                len(joined), f"{len(bad)} ecart(s)" + (f" : {_sample(bad)}" if len(bad) else "")))

    pts = df.groupby(["season", "driverId"])["points"].sum()
    if sprints is not None and len(sprints):
        pts = pts.add(sprints.groupby(["season", "driverId"])["points"].sum(), fill_value=0)
    modern = final.reset_index()
    modern = modern[modern["season"] >= 1991].set_index(["season", "driverId"])
    joined = modern[["points"]].join(pts.rename("computed"), how="left").fillna({"computed": 0})
    bad = joined[(joined["points"] - joined["computed"]).abs() > 0.01]
    out.append(("ok" if bad.empty else "ecart", "Points course + sprint = classement officiel (1991+)",
                len(joined), f"{len(bad)} ecart(s)" + (f" : {_sample(bad)}" if len(bad) else "")))

    winners = df[df["win"]].groupby("race_key").size()
    races = df["race_key"].nunique()
    multi = winners[winners > 1]
    unexplained = [k for k in multi.index if k not in SHARED_WINS]
    missing = races - len(winners)
    detail = f"{len(unexplained)} course(s) a plusieurs vainqueurs, {missing} sans vainqueur"
    if len(multi) and not unexplained:
        detail += f" (hors {len(multi)} victoires partagees officielles : {'; '.join(SHARED_WINS.values())})"
    elif unexplained:
        detail += f" : {unexplained[:10]}"
    out.append(("ok" if not unexplained and missing == 0 else "ecart", "Un vainqueur par course", races, detail))
    return out


def _sample(frame, n=8):
    return ", ".join(f"{s} {d} ({r.iloc[0]:g} vs {r.iloc[1]:g})" for (s, d), r in frame.head(n).iterrows())


def run(processed_dir=None, report_path=None):
    inputs = load_inputs(processed_dir)
    kwargs = dict(
        drivers=inputs["drivers"], constructors=inputs["constructors"], circuits=inputs["circuits"],
        driver_standings=inputs["driver_standings"], constructor_standings=inputs["constructor_standings"],
        qualifying=inputs["qualifying"], sprints=inputs["sprints"],
    )
    tables = catalog.compute_all(inputs["results"], **kwargs)

    def upto(frame):
        return None if frame is None else frame[frame["season"] <= REFERENCE_CUTOFF]

    cut = {k: upto(v) if k in ("driver_standings", "constructor_standings", "qualifying", "sprints") else v
           for k, v in kwargs.items()}
    tables_cutoff = catalog.compute_all(upto(inputs["results"]), **cut)

    constructor_names = tables["constructors"].set_index("constructorId")["name"].to_dict()
    checks = check_references(tables, tables_cutoff, constructor_names)
    df = catalog.prepare(inputs["results"], inputs["drivers"], inputs["qualifying"], inputs["sprints"])
    if inputs["driver_standings"] is not None:
        checks += check_consistency(df, inputs["driver_standings"], inputs["sprints"])

    n_bad = sum(1 for c in checks if c[0] not in ("ok", "proche"))
    n_close = sum(1 for c in checks if c[0] == "proche")
    lines = [
        "# Vérification des statistiques",
        "",
        f"{len(checks) - n_bad - n_close} contrôles conformes sur {len(checks)}, {n_close} à 2 près (départs, "
        f"voir la note), {n_bad} écart(s). Saisons {inputs['results']['season'].min()}"
        f"-{inputs['results']['season'].max()}.",
        "",
        "Note sur les départs : les sources officielles ne s'accordent pas toujours, et l'API ne distingue pas "
        "toujours un abandon avant le départ d'un abandon au premier tour. Un écart d'un ou deux départs "
        "est classé « à 2 près ».",
        "",
        "Références : listes officielles des champions et bilans de carrière (formula1.com, fiches Wikipedia "
        "des pilotes et des écuries), titre pilotes 2026 (Al Jazeera, 02/11/2026), titre constructeurs 2026 "
        "(formula1.com). Données calculées : API Jolpica.",
        "",
        "| Statut | Contrôle | Attendu | Calculé |",
        "|---|---|---|---|",
    ]
    order = {"ecart": 0, "absent": 1, "proche": 2, "ok": 3}
    for status, label, expected, got in sorted(checks, key=lambda c: order[c[0]]):
        mark = {"ok": "OK", "ecart": "ÉCART", "absent": "ABSENT", "proche": "À 2 PRÈS"}[status]
        lines.append(f"| {mark} | {label} | {expected} | {got} |")
    text = "\n".join(lines) + "\n"
    report_path = report_path or config.EXPORT_DIR / "stats" / "verification.md"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(text, encoding="utf-8")
    print(text)
    print(f"Rapport : {report_path}")
    return n_bad


if __name__ == "__main__":
    sys.exit(1 if run() else 0)
