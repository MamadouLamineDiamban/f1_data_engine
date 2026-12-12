"""
Prepare les drapeaux de la page web/stats.html.

    python -m src.stats.export_flags

Telecharge les drapeaux simplifies (format 3:2) des pays presents dans les donnees
et ecrit web/data/flags.js (window.FLAGS) :

    codes  nationalite ou pays, tel qu'il est ecrit dans les donnees, vers son code ISO a deux lettres
    svg    code ISO vers le dessin SVG du drapeau

Deux nationalites n'ont volontairement pas de drapeau : « East German » et « Rhodesian »,
des Etats disparus dont le drapeau n'est pas dans le jeu. Mieux vaut rien qu'un drapeau faux.

Le fichier produit est versionne : relancer ce script seulement si un nouveau pays apparait.
"""

import argparse
import json
import re
import urllib.request
from pathlib import Path

from src import config

WEB_FLAGS = config.PROJECT_ROOT / "web" / "data" / "flags.js"
FLAG_URL = "https://raw.githubusercontent.com/catamphetamine/country-flag-icons/master/flags/3x2/{code}.svg"

# Nationalites (pilotes, ecuries) telles que Jolpica les ecrit
NATIONALITIES = {
    "American": "US", "Argentine": "AR", "Australian": "AU", "Austrian": "AT", "Belgian": "BE",
    "Brazilian": "BR", "British": "GB", "Canadian": "CA", "Chilean": "CL", "Chinese": "CN",
    "Colombian": "CO", "Czech": "CZ", "Danish": "DK", "Dutch": "NL", "Finnish": "FI",
    "French": "FR", "German": "DE", "Hong Kong": "HK", "Hungarian": "HU", "Indian": "IN",
    "Indonesian": "ID", "Irish": "IE", "Italian": "IT", "Japanese": "JP", "Liechtensteiner": "LI",
    "Malaysian": "MY", "Mexican": "MX", "Monegasque": "MC", "New Zealander": "NZ", "Polish": "PL",
    "Portuguese": "PT", "Russian": "RU", "South African": "ZA", "Spanish": "ES", "Swedish": "SE",
    "Swiss": "CH", "Thai": "TH", "Uruguayan": "UY", "Venezuelan": "VE",
}  # fmt: skip
# Pays des circuits
COUNTRIES = {
    "Argentina": "AR", "Australia": "AU", "Austria": "AT", "Azerbaijan": "AZ", "Bahrain": "BH",
    "Belgium": "BE", "Brazil": "BR", "Canada": "CA", "China": "CN", "France": "FR", "Germany": "DE",
    "Hungary": "HU", "India": "IN", "Italy": "IT", "Japan": "JP", "Korea": "KR", "Malaysia": "MY",
    "Mexico": "MX", "Monaco": "MC", "Morocco": "MA", "Netherlands": "NL", "Portugal": "PT",
    "Qatar": "QA", "Russia": "RU", "Saudi Arabia": "SA", "Singapore": "SG", "South Africa": "ZA",
    "Spain": "ES", "Sweden": "SE", "Switzerland": "CH", "Turkey": "TR", "UAE": "AE", "UK": "GB",
    "USA": "US",
}  # fmt: skip
CODES = {**NATIONALITIES, **COUNTRIES}

HEADER = (
    "/* Drapeaux de web/stats.html, produits par python -m src.stats.export_flags.\n"
    "   Dessins : github.com/catamphetamine/country-flag-icons, licence MIT. */\n"
)


def fetch_text(url):
    with urllib.request.urlopen(url, timeout=60) as response:
        return response.read().decode("utf-8")


def clean_svg(text):
    """Le dessin sur une ligne, sans en-tete XML ni commentaires."""
    text = re.sub(r"<\?xml[^>]*\?>|<!--.*?-->", "", text, flags=re.S)
    text = re.sub(r">\s+<", "><", text.strip())
    return re.sub(r"\s+", " ", text)


def build_flags(svgs, codes=None):
    """Assemble le dictionnaire ecrit dans flags.js ; refuse un pays sans dessin."""
    codes = CODES if codes is None else codes
    missing = sorted(set(codes.values()) - set(svgs))
    if missing:
        raise ValueError(f"Drapeaux manquants : {', '.join(missing)}")
    wanted = sorted(set(codes.values()))
    return {"codes": dict(sorted(codes.items())), "svg": {code: clean_svg(svgs[code]) for code in wanted}}


def write_flags(flags, path=WEB_FLAGS):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(HEADER + "window.FLAGS = " + json.dumps(flags, ensure_ascii=False, separators=(",", ":")) + ";\n")
    return path


def main():
    parser = argparse.ArgumentParser(description="Ecrit web/data/flags.js (drapeaux des nationalites et des pays).")
    parser.add_argument("--out", default=str(WEB_FLAGS), help="fichier produit")
    args = parser.parse_args()
    svgs = {code: fetch_text(FLAG_URL.format(code=code)) for code in sorted(set(CODES.values()))}
    path = write_flags(build_flags(svgs), args.out)
    print(f"{len(svgs)} drapeaux ecrits dans {path}")


if __name__ == "__main__":
    main()
