"""
rjld_live_signals.py
--------------------
Per-posting enrichment for the live RJLD pipeline: U.S. state, digital vs.
traditional skill signals, the 3-way skill typology, and keyword-tagged
thematic labels.

The skill dictionaries, the digital_ratio formula and the typology cut-offs
are copied unchanged from the two notebooks behind the published finding
(USAJobs_Religious_Orgs_DataCollection.ipynb, Section 4, and
Religious_Skills_Analysis.ipynb, Section 6), so live numbers are computed
the same way as r = -0.402. Matching is plain lower-case substring
matching, as in those notebooks.

One deliberate change: how a posting gets its state. The notebook searched
the location text for state names in dictionary order, so "Charleston,
West Virginia" became Virginia and "Kansas City, MO" became Kansas, and a
posting listing many duty stations was assigned to whichever state matched
first. Here each location is read from its end, and postings that name
more than one state are marked "MULTI" and left out of state statistics.
"""

from __future__ import annotations

import html
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from rjld_labels import SEED_KEYWORDS, THEMATIC_LABELS  # noqa: E402

# ---------------------------------------------------------------------------
# Skill-signal dictionaries (verbatim from the data-collection notebook)
# ---------------------------------------------------------------------------

DIGITAL_SKILLS: dict[str, list[str]] = {
    "virtual_delivery": [
        "zoom", "microsoft teams", "webex", "video conferencing", "virtual session",
        "virtual service", "online worship", "livestream", "live stream",
        "virtual meeting", "teleconference", "web conference",
    ],
    "async_broadcast": [
        "podcast", "recorded sermon", "on-demand", "youtube", "social media",
        "facebook live", "instagram", "twitter", "tiktok", "digital content",
        "content creation", "email newsletter", "e-newsletter",
    ],
    "platform_skills": [
        "learning management system", "lms", "e-learning", "online training",
        "virtual classroom", "canvas", "moodle", "church management software",
        "cms", "database management", "digital records",
    ],
    "telehealth_care": [
        "telehealth", "tele-health", "telepsychology", "remote counseling",
        "virtual counseling", "online pastoral care", "digital ministry",
        "remote spiritual care", "telephone counseling",
    ],
    "hybrid_delivery": [
        "hybrid", "remote work", "telework", "flexible work", "work from home",
        "distributed team", "virtual team",
    ],
}

TRADITIONAL_SKILLS: dict[str, list[str]] = {
    "liturgical": [
        "sacrament", "liturgy", "liturgical", "mass", "communion", "rites",
        "ordination", "baptism", "confirmation",
    ],
    "pastoral_care": [
        "pastoral", "counseling", "in-person", "visitation", "bedside",
        "hospital visit", "crisis intervention", "grief support", "bereavement",
        "one-on-one",
    ],
    "congregation": [
        "congregation", "chapel", "sanctuary", "parish", "worship service",
        "sunday service", "religious education", "bible study",
    ],
}

TYPOLOGIES = ["TRADITIONAL", "HYBRID", "DIGITAL_FORWARD", "UNCLASSIFIED"]


def tag_skill_signals(text: str | None) -> dict:
    """Same output as the notebook's tag_skill_signals()."""
    if not text:
        return {"digital_terms": [], "digital_count": 0, "traditional_terms": [],
                "traditional_count": 0, "has_virtual_component": False,
                "digital_ratio": 0.0}
    t = str(text).lower()
    d_terms = [w for terms in DIGITAL_SKILLS.values() for w in terms if w in t]
    t_terms = [w for terms in TRADITIONAL_SKILLS.values() for w in terms if w in t]
    d, tr = len(d_terms), len(t_terms)
    total = d + tr
    return {
        "digital_terms": d_terms,
        "digital_count": d,
        "traditional_terms": t_terms,
        "traditional_count": tr,
        "has_virtual_component": d > 0,
        "digital_ratio": round(d / total, 3) if total else 0.0,
    }


def classify_typology(digital_count: int, traditional_count: int, ratio: float) -> str:
    """Same cut-offs as classify_posting() in Religious_Skills_Analysis.ipynb."""
    if not digital_count and not traditional_count:
        return "UNCLASSIFIED"
    if ratio >= 0.6:
        return "DIGITAL_FORWARD"
    if ratio <= 0.2:
        return "TRADITIONAL"
    return "HYBRID"


def thematic_labels(text: str | None) -> list[str]:
    """Keyword-tagged thematic labels (rjld_labels.SEED_KEYWORDS).

    These are weak labels for the dashboard, not the RoBERTa classifier's
    output: the classifier only runs once a trained model exists.
    """
    t = (text or "").lower()
    return [lab for lab in THEMATIC_LABELS if any(k in t for k in SEED_KEYWORDS[lab])]


# ---------------------------------------------------------------------------
# States
# ---------------------------------------------------------------------------

STATES: dict[str, tuple[str, str]] = {  # abbr -> (name, fips)
    "AL": ("Alabama", "01"), "AK": ("Alaska", "02"), "AZ": ("Arizona", "04"),
    "AR": ("Arkansas", "05"), "CA": ("California", "06"), "CO": ("Colorado", "08"),
    "CT": ("Connecticut", "09"), "DE": ("Delaware", "10"),
    "DC": ("District of Columbia", "11"), "FL": ("Florida", "12"),
    "GA": ("Georgia", "13"), "HI": ("Hawaii", "15"), "ID": ("Idaho", "16"),
    "IL": ("Illinois", "17"), "IN": ("Indiana", "18"), "IA": ("Iowa", "19"),
    "KS": ("Kansas", "20"), "KY": ("Kentucky", "21"), "LA": ("Louisiana", "22"),
    "ME": ("Maine", "23"), "MD": ("Maryland", "24"), "MA": ("Massachusetts", "25"),
    "MI": ("Michigan", "26"), "MN": ("Minnesota", "27"), "MS": ("Mississippi", "28"),
    "MO": ("Missouri", "29"), "MT": ("Montana", "30"), "NE": ("Nebraska", "31"),
    "NV": ("Nevada", "32"), "NH": ("New Hampshire", "33"), "NJ": ("New Jersey", "34"),
    "NM": ("New Mexico", "35"), "NY": ("New York", "36"),
    "NC": ("North Carolina", "37"), "ND": ("North Dakota", "38"), "OH": ("Ohio", "39"),
    "OK": ("Oklahoma", "40"), "OR": ("Oregon", "41"), "PA": ("Pennsylvania", "42"),
    "RI": ("Rhode Island", "44"), "SC": ("South Carolina", "45"),
    "SD": ("South Dakota", "46"), "TN": ("Tennessee", "47"), "TX": ("Texas", "48"),
    "UT": ("Utah", "49"), "VT": ("Vermont", "50"), "VA": ("Virginia", "51"),
    "WA": ("Washington", "53"), "WV": ("West Virginia", "54"),
    "WI": ("Wisconsin", "55"), "WY": ("Wyoming", "56"), "PR": ("Puerto Rico", "72"),
}
FIPS_TO_ABBR = {fips: abbr for abbr, (_, fips) in STATES.items()}

_NAME_TO_ABBR = {name.lower(): abbr for abbr, (name, _) in STATES.items()}
_NAME_TO_ABBR.update({"d.c.": "DC", "washington d.c.": "DC", "washington dc": "DC"})
# Fallback search inside free text: longest names first so "West Virginia"
# wins over "Virginia", and "Kansas City" / "Oklahoma City" are not states.
_NAME_RE = re.compile(
    r"\b(" + "|".join(re.escape(n) for n in sorted(_NAME_TO_ABBR, key=len, reverse=True)
                      if "." not in n) + r")\b(?!\s+city)")


def _segment_state(segment: str) -> str | None:
    """State of one location like 'Charleston, West Virginia' or 'Dallas, TX 75201'."""
    for part in reversed([p.strip() for p in segment.split(",")]):
        token = re.sub(r"\s*\d{5}(-\d{4})?$", "", part).strip()
        if token.upper() in STATES:
            return token.upper()
        if token.lower() in _NAME_TO_ABBR:
            return _NAME_TO_ABBR[token.lower()]
    m = _NAME_RE.search(segment.lower())
    return _NAME_TO_ABBR[m.group(1)] if m else None


def extract_states(location: str | None) -> list[str]:
    """Every distinct state named in `location`, in the order listed.

    USAJobs joins a posting's duty stations with "; ", so each segment is
    parsed on its own, reading the state from the end ("Kansas City, MO" is
    Missouri, "Charleston, West Virginia" is West Virginia).
    """
    if not location or not isinstance(location, str):
        return []
    found = []
    for seg in location.split(";"):
        st = _segment_state(seg)
        if st and st not in found:
            found.append(st)
    return found


def extract_state(location: str | None) -> str | None:
    """The posting's state for state-level analysis.

    One state named -> that state. Several -> "MULTI", which is kept out of
    state-level statistics: the published analysis showed the correlation
    depends heavily on how multi-location postings are assigned.
    """
    found = extract_states(location)
    if not found:
        return None
    return found[0] if len(found) == 1 else "MULTI"


_TAG_RE = re.compile(r"<[^>]+>")


def clean_text(s) -> str:
    """Strip the HTML tags and entities Jooble puts in snippets."""
    if not s or not isinstance(s, str):
        return ""
    s = html.unescape(_TAG_RE.sub(" ", s)).replace("\xa0", " ")
    return re.sub(r"\s+", " ", s).strip(" .")


def enrich(record: dict) -> dict:
    """Clean the snippet, then add state, skill signals, typology and labels."""
    record["title"] = clean_text(record.get("title"))
    record["description_snippet"] = clean_text(record.get("description_snippet"))
    text = " ".join(str(record.get(f) or "") for f in ("title", "description_snippet"))
    sig = tag_skill_signals(text)
    record["state"] = extract_state(record.get("location"))
    record["digital_count"] = sig["digital_count"]
    record["traditional_count"] = sig["traditional_count"]
    record["digital_ratio"] = sig["digital_ratio"]
    record["has_virtual"] = sig["has_virtual_component"]
    record["digital_terms"] = "|".join(sig["digital_terms"])
    record["typology"] = classify_typology(sig["digital_count"], sig["traditional_count"],
                                           sig["digital_ratio"])
    record["labels"] = thematic_labels(text)
    return record
