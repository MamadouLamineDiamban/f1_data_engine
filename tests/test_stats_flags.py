"""Drapeaux de la page de stats : un dessin par pays présent dans les données, jamais un drapeau faux."""

import json
import re

import pytest

from src.stats import export_flags, export_stats

FR_SVG = (
    '<?xml version="1.0"?>\n<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 3 2">\n'
    '  <!-- bleu -->\n  <path d="M0 0h1v2H0z"/>\n</svg>\n'
)
SVGS = {"FR": FR_SVG, "GB": '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 3 2"><path d="M0 0h3v2H0z"/></svg>'}


def load(path):
    text = path.read_text()
    return json.loads(text[text.index("window.FLAGS = ") + len("window.FLAGS = "):].rstrip().rstrip(";"))


def test_clean_svg_keeps_only_the_drawing_on_one_line():
    svg = export_flags.clean_svg(SVGS["FR"])
    assert svg.startswith("<svg") and svg.endswith("</svg>")
    assert "\n" not in svg and "<?xml" not in svg and "<!--" not in svg


def test_build_flags_refuses_a_country_without_drawing():
    codes = {"French": "FR", "UK": "GB", "Italian": "IT"}
    with pytest.raises(ValueError, match="IT"):
        export_flags.build_flags(SVGS, codes)
    flags = export_flags.build_flags(SVGS, {"French": "FR", "UK": "GB"})
    assert flags["codes"] == {"French": "FR", "UK": "GB"} and set(flags["svg"]) == {"FR", "GB"}


def test_write_flags_produces_a_script_the_page_can_load(tmp_path):
    flags = export_flags.build_flags(SVGS, {"French": "FR", "British": "GB"})
    path = export_flags.write_flags(flags, tmp_path / "flags.js")
    assert path.read_text().startswith("/*") and "licence MIT" in path.read_text()
    assert load(path) == flags


def test_vanished_states_get_no_flag():
    assert "East German" not in export_flags.CODES and "Rhodesian" not in export_flags.CODES


def test_versioned_flags_cover_every_country_of_the_data():
    flags = load(export_flags.WEB_FLAGS)
    assert set(flags["svg"]) == set(flags["codes"].values())
    assert all(svg.startswith("<svg") for svg in flags["svg"].values())
    stats_text = export_stats.WEB_STATS.read_text()
    stats = json.loads(stats_text[stats_text.index("{"):].rstrip().rstrip(";"))
    tables = stats["tables"]

    def column(table, name):
        index = tables[table]["columns"].index(name)
        return {row[index] for row in tables[table]["rows"] if row[index]}

    wanted = column("drivers", "nationality") | column("constructors", "nationality") | column("circuits", "country")
    without = {name for name in wanted if name not in flags["codes"]}
    assert without <= {"East German", "Rhodesian"}
    assert not re.search(r"<script", json.dumps(flags), flags=re.I)
