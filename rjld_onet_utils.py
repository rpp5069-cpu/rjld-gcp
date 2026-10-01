"""
rjld_onet_utils.py  (GCP Edition — v4)
----------------------------------------
O*NET skills mapping for RJLD. Runs in two contexts now:

  1. Inside the Dataflow STREAMING pipeline, per-element, via the new
     enrich_record_streaming() — dict-in, dict-out, no pandas, no
     dataset-wide context available. It fills the six onet_* family score
     columns and onet_matched_skills, but leaves competency_tier unset,
     because tier assignment is a dataset-relative tertile split
     (assign_relative_competency_tiers) that fundamentally cannot be
     computed correctly from a single streaming element in isolation.

  2. Inside the Dataflow BATCH pipeline (nightly re-enrichment / backfill),
     via the new enrich_records_batch(), which collects the full record set
     and reuses the original pandas-based enrich_dataframe_with_onet() so
     competency_tier gets a real dataset-wide tertile split. This also
     backfills competency_tier for rows the streaming path left unset.

Changes from v3 (GCP v2):
  • NEW — enrich_record_streaming() / enrich_records_batch(): dict-friendly
    wrappers described above, used by rjld_dataflow_pipeline.py.
  • NEW — backfill_salary_from_raw_record(): per-record salary backfill for
    the streaming path (dict in/out), mirroring backfill_salary_from_raw()
    but without requiring a DataFrame.
  • Everything else (ONET_SKILLS taxonomy, keyword heuristics, competency
    tier logic, BQ read/write helpers, DataFrame-based salary backfill) is
    UNCHANGED from v3 — see backfill_salary_from_raw()'s docstring for the
    float-vs-string fix history.

Environment variables expected:
    GCP_PROJECT, BQ_DATASET, BQ_TABLE
"""

import re
import pandas as pd

# ---------------------------------------------------------------------------
# 1. O*NET Skills taxonomy (unchanged)
# ---------------------------------------------------------------------------

ONET_SKILLS: dict[str, dict[str, list[str]]] = {
    "Basic Skills": {
        "Reading Comprehension": ["reading comprehension", "review documents", "study scripture"],
        "Active Listening":      ["active listening", "counseling", "pastoral care", "listening skills"],
        "Writing":               ["writing", "newsletter", "bulletin", "sermon writing", "curriculum writing"],
        "Speaking":              ["preaching", "sermon", "homily", "public speaking", "teaching", "speaking"],
        "Mathematics":           ["budget", "financial reporting", "accounting", "mathematics"],
        "Science":               ["theology research", "academic research", "science"],
        "Critical Thinking":     ["critical thinking", "problem solving", "discernment"],
        "Active Learning":       ["continuing education", "professional development", "active learning"],
        "Learning Strategies":   ["training design", "curriculum development", "learning strategies"],
        "Monitoring":            ["program evaluation", "monitoring", "assessment", "oversight"],
    },
    "Social Skills": {
        "Social Perceptiveness": ["empathy", "pastoral sensitivity", "social perceptiveness", "counseling"],
        "Coordination":          ["event coordination", "volunteer coordination", "scheduling", "coordination"],
        "Persuasion":            ["evangelism", "fundraising", "recruitment", "persuasion", "advocacy"],
        "Negotiation":           ["conflict resolution", "mediation", "negotiation"],
        "Instructing":           ["teaching", "religious education", "sunday school", "catechesis", "mentoring", "instructing"],
        "Service Orientation":   ["pastoral care", "hospital visitation", "outreach", "hospitality", "service orientation"],
    },
    "Complex Problem Solving Skills": {
        "Complex Problem Solving": ["crisis management", "complex problem solving", "conflict management"],
    },
    "Technical Skills": {
        "Operations Analysis":      ["needs assessment", "operations analysis"],
        "Technology Design":        ["website design", "app development", "technology design"],
        "Equipment Selection":      ["av equipment", "sound system", "equipment selection"],
        "Installation":             ["av installation", "livestream setup", "installation"],
        "Programming":              ["church management software", "database administration", "programming", "propresenter"],
        "Operations Monitoring":    ["livestream production", "broadcast monitoring", "operations monitoring"],
        "Operation and Control":    ["audio engineering", "sound board", "operation and control"],
        "Equipment Maintenance":    ["facilities maintenance", "equipment maintenance"],
        "Troubleshooting":          ["it support", "troubleshooting", "technical support"],
        "Quality Control Analysis": ["quality control", "compliance review"],
    },
    "Systems Skills": {
        "Judgment and Decision Making": ["governance", "board leadership", "decision making", "judgment"],
        "Systems Analysis":             ["strategic planning", "organizational assessment", "systems analysis"],
        "Systems Evaluation":           ["program review", "systems evaluation", "impact evaluation"],
    },
    "Resource Management Skills": {
        "Time Management":                    ["multiple services", "calendar management", "time management", "scheduling"],
        "Management of Financial Resources":  ["stewardship", "church budget", "fundraising", "financial management"],
        "Management of Material Resources":   ["facilities management", "inventory", "material resources"],
        "Management of Personnel Resources":  ["staff supervision", "volunteer management", "hiring", "personnel management"],
    },
}

ALL_SKILL_ELEMENTS: list[str] = [
    skill for family in ONET_SKILLS.values() for skill in family
]
SKILL_TO_FAMILY: dict[str, str] = {
    skill: family for family, skills in ONET_SKILLS.items() for skill in skills
}

ONET_COLUMN_PREFIX = "onet_"

FAMILY_COLUMN_NAMES: dict[str, str] = {
    family: "onet_" + re.sub(r"[^a-z0-9]+", "_", family.lower()).strip("_")
    for family in ONET_SKILLS
}


# ---------------------------------------------------------------------------
# 2. Column-existence check (unchanged)
# ---------------------------------------------------------------------------

def has_onet_columns(df: pd.DataFrame) -> bool:
    return any(
        col.startswith(ONET_COLUMN_PREFIX) or col == "competency_tier"
        for col in df.columns
    )


# ---------------------------------------------------------------------------
# 3. Keyword-based mapping (unchanged)
# ---------------------------------------------------------------------------

def map_record_to_onet(text: str) -> tuple[dict[str, float], list[str]]:
    text = (text or "").lower()
    family_scores: dict[str, float] = {}
    matched_skills: list[str] = []

    for family, skills in ONET_SKILLS.items():
        hits = 0
        for skill, keywords in skills.items():
            if any(kw in text for kw in keywords):
                hits += 1
                matched_skills.append(skill)
        family_scores[family] = round(hits / len(skills), 3) if skills else 0.0

    return family_scores, matched_skills


def assign_relative_competency_tiers(
    df:            pd.DataFrame,
    technical_col: str,
    social_col:    str,
    basic_col:     str,
) -> pd.Series:
    """
    Dataset-relative tertile assignment. Requires the full dataset (or at
    least a representative batch) to be meaningful — this is exactly why
    streaming, per-element enrichment cannot compute it: there is no
    "dataset" to rank against until the batch pipeline sees everything.
    """
    if len(df) < 3:
        return pd.Series(["Traditional Pastoral"] * len(df), index=df.index)

    digital_signal = df[technical_col] - (df[social_col] + df[basic_col]) / 2
    ranks = digital_signal.rank(method="first")
    labels = ["Traditional Pastoral", "Hybrid Pastoral-Digital", "Digital-Technical"]
    return pd.qcut(ranks, 3, labels=labels).astype(str)


# ---------------------------------------------------------------------------
# 4. Salary backfill — DataFrame path (unchanged) + NEW dict path
# ---------------------------------------------------------------------------

_SALARY_NUM_PATTERN = re.compile(r"(\d+(?:\.\d+)?)(k)?", re.IGNORECASE)
SALARY_SANITY_CAP   = 500_000


def parse_salary_raw(salary_raw: str | None) -> tuple[float | None, float | None]:
    """Parse a free-text salary string into an annualised (min, max) float pair."""
    if not salary_raw or not isinstance(salary_raw, str):
        return None, None

    text       = salary_raw.lower().replace(",", "")
    is_hourly  = bool(re.search(r"per hour|/hr|hourly|\bhr\b", text))
    is_monthly = bool(re.search(r"per month|/mo\b|monthly", text))
    is_weekly  = bool(re.search(r"per week|/wk\b|weekly", text))

    values: list[float] = []
    for num, k_suffix in _SALARY_NUM_PATTERN.findall(text):
        v = float(num)
        if k_suffix:
            v *= 1000
        values.append(v)

    if not values:
        return None, None

    if is_hourly:
        values = [v * 2080 for v in values]
    elif is_monthly:
        values = [v * 12  for v in values]
    elif is_weekly:
        values = [v * 52  for v in values]

    if any(v > SALARY_SANITY_CAP for v in values):
        return None, None

    return (min(values), max(values)) if len(values) > 1 else (values[0], values[0])


def backfill_salary_from_raw(df: pd.DataFrame) -> pd.DataFrame:
    """Fill salary_min / salary_max from salary_raw text wherever they are null (DataFrame path, batch pipeline)."""
    df = df.copy()
    if "salary_raw" not in df.columns:
        return df

    for col in ("salary_min", "salary_max"):
        if col not in df.columns:
            df[col] = pd.Series(dtype='float64')
        else:
            df[col] = pd.to_numeric(df[col], errors='coerce')

    needs_fill = df["salary_min"].isna() & df["salary_raw"].notna()
    if not needs_fill.any():
        return df

    parsed = df.loc[needs_fill, "salary_raw"].apply(parse_salary_raw)

    df.loc[needs_fill, "salary_min"] = parsed.apply(
        lambda t: float(t[0]) if (isinstance(t, tuple) and t[0] is not None) else None
    )
    df.loc[needs_fill, "salary_max"] = parsed.apply(
        lambda t: float(t[1]) if (isinstance(t, tuple) and t[1] is not None) else None
    )
    return df


def backfill_salary_from_raw_record(record: dict) -> dict:
    """
    Per-record salary backfill for the streaming pipeline (dict in/out).
    Mirrors backfill_salary_from_raw() without requiring a DataFrame.
    """
    if record.get("salary_min") is not None or not record.get("salary_raw"):
        return record
    salary_min, salary_max = parse_salary_raw(record.get("salary_raw"))
    if salary_min is not None:
        record["salary_min"] = float(salary_min)
        record["salary_max"] = float(salary_max)
    return record


# ---------------------------------------------------------------------------
# 5. NEW — dict-based enrichment for the Dataflow STREAMING pipeline
# ---------------------------------------------------------------------------

def enrich_record_streaming(record: dict, title_col: str = "title",
                             desc_col: str = "description_snippet") -> dict:
    """
    Per-element O*NET enrichment used inside the Dataflow streaming pipeline
    (rjld_dataflow_pipeline.py --mode=streaming). Adds the six onet_* family
    score columns and onet_matched_skills; explicitly does NOT set
    competency_tier (left as None / "Pending" — see module docstring for
    why a single streaming element can't produce a dataset-relative tier).
    The nightly batch pipeline (enrich_records_batch below) fills it in.
    """
    record = backfill_salary_from_raw_record(dict(record))
    text = f"{record.get(title_col, '')} {record.get(desc_col, '')}"
    family_scores, matched_skills = map_record_to_onet(text)

    for family, col_name in FAMILY_COLUMN_NAMES.items():
        record[col_name] = family_scores[family]
    record["onet_matched_skills"] = ";".join(matched_skills)
    record.setdefault("competency_tier", None)
    return record


def enrich_records_batch(records: list[dict], title_col: str = "title",
                          desc_col: str = "description_snippet") -> list[dict]:
    """
    Full-corpus O*NET enrichment used inside the Dataflow BATCH pipeline
    (rjld_dataflow_pipeline.py --mode=batch). Collects the whole record set
    into a DataFrame so assign_relative_competency_tiers() can compute real
    tertile cutoffs, then returns enriched dicts. At RJLD's scale (a
    niche-domain postings corpus, not web-scale data) an in-memory pandas
    pass over the full table on a nightly cadence is the simplest correct
    implementation; if the corpus grows enough that this becomes a memory
    concern, replace this function's body with a Beam CombineGlobally
    (ApproximateQuantiles) side-input pattern without changing its signature.
    """
    if not records:
        return []
    df = pd.DataFrame(records)
    enriched = enrich_dataframe_with_onet(df, title_col=title_col, desc_col=desc_col)
    return enriched.to_dict(orient="records")


# ---------------------------------------------------------------------------
# 6. Main DataFrame enrichment function (unchanged core logic)
# ---------------------------------------------------------------------------

def enrich_dataframe_with_onet(
    df:        pd.DataFrame,
    title_col: str = "title",
    desc_col:  str = "description_snippet",
) -> pd.DataFrame:
    """
    Adds O*NET columns to a copy of df. Idempotent: re-computes and
    overwrites if columns already exist. Also backfills salary from raw text.
    """
    df = df.copy()

    results = df.apply(
        lambda row: map_record_to_onet(
            f"{row.get(title_col, '')} {row.get(desc_col, '')}"
        ),
        axis=1,
    )

    for family, col_name in FAMILY_COLUMN_NAMES.items():
        df[col_name] = results.apply(lambda r: r[0][family])

    df["onet_matched_skills"] = results.apply(lambda r: ";".join(r[1]))
    df["competency_tier"] = assign_relative_competency_tiers(
        df,
        technical_col=FAMILY_COLUMN_NAMES["Technical Skills"],
        social_col   =FAMILY_COLUMN_NAMES["Social Skills"],
        basic_col    =FAMILY_COLUMN_NAMES["Basic Skills"],
    )

    df = backfill_salary_from_raw(df)
    return df


# ---------------------------------------------------------------------------
# 7. GCP I/O helpers (unchanged from v3)
# ---------------------------------------------------------------------------

def read_from_bigquery(
    project_id: str | None = None,
    dataset:    str | None = None,
    table:      str | None = None,
    query:      str | None = None,
) -> pd.DataFrame:
    """Load an RJLD table from BigQuery into a DataFrame. Pass a custom `query` to filter."""
    import os
    from google.cloud import bigquery

    project_id = project_id or os.environ["GCP_PROJECT"]
    dataset    = dataset    or os.environ.get("BQ_DATASET", "rjld")
    table      = table      or os.environ.get("BQ_TABLE",   "job_postings")

    client = bigquery.Client(project=project_id)
    if query is None:
        query = f"SELECT * FROM `{project_id}.{dataset}.{table}`"
    return client.query(query).to_dataframe()


def enrich_and_write_bigquery(
    df:                pd.DataFrame,
    project_id:        str | None = None,
    dataset:           str | None = None,
    enriched_table:    str        = "job_postings_enriched",
    write_disposition: str        = "WRITE_TRUNCATE",
    title_col:         str        = "title",
    desc_col:          str        = "description_snippet",
) -> pd.DataFrame:
    """
    Enriches `df` with O*NET columns (dataset-relative competency_tier
    included), then writes the result to BigQuery. This is called by the
    Dataflow BATCH pipeline's Python entry point, not interactively.
    """
    import os
    from google.cloud import bigquery

    project_id = project_id or os.environ["GCP_PROJECT"]
    dataset    = dataset    or os.environ.get("BQ_DATASET", "rjld")

    enriched   = enrich_dataframe_with_onet(df, title_col=title_col, desc_col=desc_col)

    client    = bigquery.Client(project=project_id)
    table_ref = f"{project_id}.{dataset}.{enriched_table}"
    disposition = (
        bigquery.WriteDisposition.WRITE_TRUNCATE
        if write_disposition == "WRITE_TRUNCATE"
        else bigquery.WriteDisposition.WRITE_APPEND
    )
    job_config = bigquery.LoadJobConfig(
        write_disposition=disposition,
        autodetect=True,
    )
    job = client.load_table_from_dataframe(enriched, table_ref, job_config=job_config)
    job.result()

    return enriched
