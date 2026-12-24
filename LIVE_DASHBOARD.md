# RJLD live dashboard

A weekly GitHub Actions job collects new postings, merges them into the cumulative
dataset and republishes a static dashboard on GitHub Pages, the same way the
job postings pipeline (`rpp5069-cpu/job-pipeline`) runs. Nothing runs between
weeks, so it costs nothing beyond the API keys. The GCP architecture in
`ARCHITECTURE.md` is unchanged and separate.

## How a weekly run works

`.github/workflows/rjld_weekly.yml`, Wednesdays 07:17 UTC (the job pipeline
uses Jooble on Mondays, so the two don't share a day's quota):

1. Offline tests (`tests/test_live.py`).
2. Pull last week's `postings.json`, `meta.json` and `context_state.json` from `gh-pages`.
3. Refresh state context if it's 30+ days old (`live/rjld_live_context.py`):
   Census ACS 5-year (median household income, poverty, broadband, population;
   newest release available) and IRS Business Master File counts of NTEE "X"
   religious organizations.
4. Collect (`live/rjld_live_collect.py`): USAJobs (series 0060 + keywords),
   Jooble (keywords, 20 pages each), SerpAPI Google Jobs (20 calls, keywords
   rotate weekly to stay inside the 100/month free tier). Uses the scoring,
   filtering and dedup in `rjld_api_collectors.py`, then tags each posting
   (`live/rjld_live_signals.py`).
5. Save the raw run as a GitHub Release (`rjld-data-YYYYMMDD-<run id>`).
6. Merge into the cumulative dataset (`live/rjld_live_build.py`), keyed on
   title + organization + location, with first seen / last seen / times seen.
7. Deploy `dashboard/index.html` + `data/` to `gh-pages`.
8. Mark the run failed if any source that has a key returned nothing (data is
   still published first).

`rjld_deploy_dashboard.yml` redeploys from the existing data when the dashboard
or build code changes.

The July 9–14, 2026 Colab export (`seed/rjld_seed_20260714.csv.gz`, 4,192
postings) is merged in as the baseline, so the record starts there.

## Setup

1. **Secrets** (Settings → Secrets and variables → Actions): `USAJOBS_KEY`,
   `USAJOBS_EMAIL`, `JOOBLE_KEY`, `SERPAPI_KEY`; optional `CENSUS_API_KEY`.
   Any missing source is skipped. A separate Jooble key from the job
   pipeline's is safest.
2. **Pages**: Settings → Pages → Deploy from a branch → `gh-pages` / root.
   GitHub Pages on a private repository needs a paid plan; otherwise make the
   repository public (it holds no keys) or keep it private and publish from a
   public repo.
3. Run **RJLD weekly collection + live dashboard** once from the Actions tab.

## Method notes

- Skill dictionaries, `digital_ratio` and the typology cut-offs are copied from
  `USAJobs_Religious_Orgs_DataCollection.ipynb` and `Religious_Skills_Analysis.ipynb`;
  `tests/test_live.py` checks that the digital ratio matches the notebook for
  all 72 published postings.
- Live postings are tagged from title + snippet (USAJobs: job summary; Jooble
  snippets run ~300 characters). The published analysis used full USAJobs
  posting text, so live and published values aren't directly comparable.
- Matching is plain substring matching, as in the notebooks (so "mass" also
  matches "Massachusetts").
- State: each location is read from its end ("Kansas City, MO" → MO).
  Postings naming several states are marked `MULTI` and kept out of state
  statistics. Thematic labels are keyword-tagged (`rjld_labels.SEED_KEYWORDS`),
  not the RoBERTa classifier's output.

## Corrected finding (r = −0.331, p = 0.085)

The published analysis counted one posting in Charleston, West Virginia as
Virginia. Counting it as West Virginia gives 28 places (27 states and DC),
r = −0.331, p = 0.085, which is not significant at .05. Every other posting
keeps its published assignment. The site and the live dashboard lead with this
result, and `live/rjld_replicate_published.py` prints it.

## Published finding (r = −0.402, p = 0.038)

`python live/rjld_replicate_published.py` reproduces it from
`seed/usajobs_spiritual_20260528_1850.csv.gz` (ACS 2022), then reruns it under
other rules for postings with several duty stations:

| Rule | States | r | p |
|---|---|---|---|
| As published (notebook lookup) | 27 | −0.402 | 0.038 |
| Corrected: Charleston posting counted as West Virginia | 28 | −0.331 | 0.085 |
| Single-location postings only (53 of 72) | 27 | −0.443 | 0.021 |
| Multi-location split evenly | 48 | −0.273 | 0.061 |
| First state listed | 30 | −0.251 | 0.180 |
| Counted in every listed state | 48 | −0.191 | 0.193 |

The States column counts DC, and the 48-place rows also count Puerto Rico.
