"""
rjld_labels.py
----------------
Shared Aim 2 thematic-label configuration. Every Aim 2 module (annotation
export, training, prediction, co-occurrence) imports THEMATIC_LABELS from
here so the label set only has to change in one place.

To add a fifth label, add it to THEMATIC_LABELS and (optionally) a keyword
seed list to SEED_KEYWORDS — the seed list is only used to pre-populate weak
labels for stratifying the annotation sample, never as ground truth.
"""

THEMATIC_LABELS: list[str] = [
    "community_service",
    "campus_ministry",
    "spiritual_care",
    "digital_facilitation",
]

# Weak-label keyword seeds. Used only to stratify the annotation sample so
# rare labels (e.g. digital_facilitation) aren't undersampled — NOT used as
# training signal. The classifier learns from human annotation only.
SEED_KEYWORDS: dict[str, list[str]] = {
    "community_service": [
        "food pantry", "outreach", "homeless", "shelter", "community service",
        "volunteer coordination", "social services", "soup kitchen",
    ],
    "campus_ministry": [
        "campus minister", "campus ministry", "college ministry",
        "university chaplain", "student ministry", "higher education",
    ],
    "spiritual_care": [
        "pastoral care", "spiritual care", "hospital chaplain", "hospice",
        "counseling", "grief support", "spiritual direction",
    ],
    "digital_facilitation": [
        "livestream", "online worship", "virtual service", "streaming",
        "social media ministry", "digital ministry", "podcast",
        "church management software", "propresenter", "zoom", "online community",
    ],
}

# Decision threshold applied to sigmoid probabilities in rjld_multilabel_predict.py.
# Kept as a single module-level constant (rather than hardcoded at call sites) so a
# post-hoc threshold recalibration doesn't require touching prediction logic.
DEFAULT_LABEL_THRESHOLD: float = 0.5

# Minimum "substantial agreement" bar (Landis & Koch, 1977) below which
# annotation_gold rows should not be merged from a given annotation batch.
MIN_ACCEPTABLE_KAPPA: float = 0.6

# Default number of postings to sample per thematic label for human annotation.
DEFAULT_ANNOTATION_BATCH_SIZE: int = 100
