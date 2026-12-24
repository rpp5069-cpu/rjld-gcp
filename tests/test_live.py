"""Offline tests for the live RJLD pipeline. Run: python -m pytest tests/ (or python tests/test_live.py)."""
import json
import os
import sys
import tempfile

import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "live"))

import rjld_live_collect as collect  # noqa: E402
from rjld_live_signals import classify_typology, extract_state, tag_skill_signals  # noqa: E402
from rjld_replicate_published import replicate  # noqa: E402


def test_state_extraction():
    cases = {
        "Kansas City, MO": "MO", "Charleston, West Virginia": "WV", "Washington, DC": "DC",
        "Seattle, WA 98101": "WA", "Spokane, Washington": "WA", "Texas": "TX",
        "Oklahoma City, Oklahoma": "OK", "Remote": None, "United States": None, None: None,
        "Aspinwall, Pennsylvania; Pittsburgh, Pennsylvania": "PA",
        "Guaynabo, Puerto Rico; Texarkana, Texas": "MULTI",
    }
    for loc, want in cases.items():
        assert extract_state(loc) == want, (loc, extract_state(loc))


def test_signals_match_published_notebook():
    """digital_ratio must equal the notebook's value for all 72 published postings."""
    d = pd.read_csv(os.path.join(ROOT, "seed", "usajobs_spiritual_20260528_1850.csv.gz"))
    ours = d.full_text_concat.map(lambda t: tag_skill_signals(t)["digital_ratio"])
    assert (abs(ours - d.digital_ratio) < 1e-9).all()


def test_replication_prints_published_and_corrected():
    """The script's published and corrected rows must match seed/published_finding.json."""
    seed = os.path.join(ROOT, "seed")
    with open(os.path.join(seed, "context_state_baseline.json")) as f:
        n_postings, results = replicate(json.load(f))
    with open(os.path.join(seed, "published_finding.json"), encoding="utf-8") as f:
        saved = json.load(f)
    assert n_postings == saved["n_postings"]
    for rule, want in (("As published (notebook lookup)", saved),
                       ("Corrected: Charleston counted as WV", saved["corrected"])):
        n, r, p = results[rule]
        assert (n, round(r, 3), round(p, 3)) == (want["n_states"], want["r"], want["p"]), rule
    assert (saved["corrected"]["r"], saved["corrected"]["p"]) == (-0.331, 0.085)


def test_typology_cutoffs():
    assert classify_typology(0, 0, 0.0) == "UNCLASSIFIED"
    assert classify_typology(3, 2, 0.6) == "DIGITAL_FORWARD"
    assert classify_typology(1, 4, 0.2) == "TRADITIONAL"
    assert classify_typology(1, 1, 0.5) == "HYBRID"


class _Resp:
    def __init__(self, payload, status=200):
        self._p, self.status_code = payload, status
        self.headers = {"content-type": "application/json"}
        self.text = json.dumps(payload)

    def json(self):
        return self._p


def test_collection_run_with_mocked_apis(monkeypatch=None):
    usaj = {"SearchResult": {"SearchResultItems": [{"MatchedObjectDescriptor": {
        "PositionTitle": "Chaplain", "OrganizationName": "Veterans Health Administration",
        "DepartmentName": "VA", "PositionLocation": [{"LocationName": "Charleston, West Virginia"}],
        "PositionRemuneration": [{"MinimumRange": "70000", "MaximumRange": "90000"}],
        "PositionURI": "https://www.usajobs.gov/job/1",
        "UserArea": {"Details": {"JobSummary": "Provides pastoral care and telehealth chaplain visits."}}}}]}}
    jooble = {"jobs": [{"title": "Youth Pastor", "company": "Grace Church", "location": "Kansas City, MO",
                        "snippet": "Youth <b>pastor</b> leading livestream worship and social media.",
                        "salary": "$45k - $55k", "link": "https://jooble.org/x", "source": "appcast.io"}]}
    serp = {"jobs_results": [{"title": "Hospice Chaplain", "company_name": "Hope Hospice",
                              "location": "Austin, TX", "via": "LinkedIn",
                              "description": "Hospice chaplain providing spiritual care, bereavement support.",
                              "apply_options": [{"link": "https://example.org/apply"}]}]}

    def fake_get(url, **kw):
        if "usajobs" in url:
            return _Resp(usaj if kw["params"].get("Page", 1) == 1 else {"SearchResult": {"SearchResultItems": []}})
        return _Resp(serp)

    def fake_post(url, **kw):
        return _Resp(jooble if kw["json"]["page"] == "1" else {"jobs": []})

    import requests
    import rjld_api_collectors
    old = (requests.get, requests.post, collect.time.sleep, rjld_api_collectors.time.sleep)
    requests.get, requests.post = fake_get, fake_post
    collect.time.sleep = rjld_api_collectors.time.sleep = lambda s: None
    env = {"USAJOBS_KEY": "k", "USAJOBS_EMAIL": "e@x.org", "JOOBLE_KEY": "j", "SERPAPI_KEY": "s",
           "SERPAPI_MAX_CALLS": "2", "JOOBLE_MAX_PAGES": "2"}
    saved = {k: os.environ.get(k) for k in env}
    os.environ.update(env)
    try:
        with tempfile.TemporaryDirectory() as out:
            status = collect.run(out)
            recs = json.load(open(os.path.join(out, status["output_file"])))
    finally:
        requests.get, requests.post, collect.time.sleep, rjld_api_collectors.time.sleep = old
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    assert not status["incomplete"], status
    by_title = {r["title"]: r for r in recs}
    assert set(by_title) == {"Chaplain", "Youth Pastor", "Hospice Chaplain"}
    assert by_title["Chaplain"]["state"] == "WV"
    assert by_title["Youth Pastor"]["state"] == "MO"
    assert "<b>" not in by_title["Youth Pastor"]["description_snippet"]
    assert by_title["Youth Pastor"]["salary_min"] == 45000
    assert by_title["Hospice Chaplain"]["platform"] == "google_jobs_serpapi"
    assert "spiritual_care" in by_title["Hospice Chaplain"]["labels"]


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
