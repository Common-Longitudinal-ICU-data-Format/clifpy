"""Shared utilities and configuration for SOFA-2 scoring.

This module contains:
- SOFA2Config: Configuration dataclass for customizing calculation parameters
- Aggregation queries for in-window data (no lookback)
- Flag queries for RRT, delirium drug detection
"""

import re
import math
import warnings
from dataclasses import dataclass

import duckdb
from duckdb import DuckDBPyRelation
from clifpy.utils._bilirubin import bilirubin_sql_predicate, SPECIMEN_COL


RESP_EPISODE_BOUNDARIES = ('none', 'device_category', 'mode_category', 'mode_name')
RESP_MISSING_MODE_FILLS = ('forward_backward', 'forward')
FIO2_LOOKBACK_SCOPES = ('unconstrained', 'same_episode', 'same_episode_else_flagged')


def _require_positive_hours(name: str, value) -> None:
    """A time bound of 0 would silently pair nothing; inf or None would fail deep in SQL."""
    if not (isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value) and value > 0):
        raise ValueError(f'{name} must be a finite number of hours > 0, got {value!r}')


@dataclass
class SOFA2Config:
    """
    Configuration for SOFA-2 calculation parameters.

    All time-based parameters can be customized for different clinical contexts.
    Defaults are based on the SOFA-2 specification.

    Attributes
    ----------
    resp_lookback_hours : float
        Pre-window lookback for respiratory data (FiO2, PaO2, SpO2). Default 6.0.
    liver_lookback_hours : float
        Pre-window lookback for bilirubin. Default 24.0.
    kidney_lookback_hours : float
        Pre-window lookback for creatinine. Default 12.0.
    hemo_lookback_hours : float
        Pre-window lookback for platelets. Default 24.0.
    pressor_min_duration_minutes : int
        Minimum vasopressor infusion duration to count (footnote j). Default 60.
    pf_sf_expiry_hours : float
        Maximum age of the FiO2 paired with a gas, measured from the FiO2's original
        charting time. Bounds *pairing*. Default 4.0. Renamed from
        ``pf_sf_tolerance_hours``, which is still accepted with a DeprecationWarning.
    resp_episode_boundary : str
        Granularity at which a respiratory episode resets: 'none', 'device_category'
        (default), 'mode_category' or 'mode_name'.
    resp_episode_expiry_hours : float or None
        Silence in respiratory_support after which an episode expires, even with no
        device change. Bounds *episode membership*. None disables expiry. Default 14.0.
    resp_missing_mode_fill : str
        How a missing mode is read under the 'mode_category' and 'mode_name'
        boundaries; it never counts as a mode change. 'forward_backward' (default):
        it takes the last known mode of its parent episode, else the next one, so
        rows charted before the first mode join that mode. 'forward': only the last
        known mode, so those leading rows form their own episode. No effect under
        'none' or 'device_category'.
    fio2_lookback_scope : str
        Whether a gas's FiO2 must come from its own episode: 'unconstrained',
        'same_episode' (default) or 'same_episode_else_flagged'.
    post_sedation_gcs_invalidate_hours : float
        Hours after sedation ends where GCS measurements remain invalid (footnote c). Default 1.0.
    deprioritize_gcs_motor : bool
        If True, gcs_motor is only used as fallback when gcs_total is unavailable
        (legacy behavior). If False (default), both gcs_total and gcs_motor are
        scored independently and the worst (highest) subscore is used.
    include_timestamps : bool
        If True, include ARGMAX/ARGMIN timestamps for determining measurements. Default False.
    rrt_carryforward_days : int
        Days to carry forward kidney score 4 after CRRT (includes the CRRT day). Default 3.
    uo_first_measurement_baseline : str
        How to handle tm_since_last_uo for the patient's first-ever UO measurement.
        Under global LAG (one partition per patient), this applies to the single row
        where LAG is truly NULL — not once per scoring window.
        'window_start' (default): tm = DATEDIFF('minute', earliest cohort start for patient,
            recorded_dttm), clamped to 0 if negative. Volume is KEPT when tm > 0
            (in-window first measurement with real observation period). Volume is ZEROED
            when tm = 0 (pre-window or at-start — unknowable collection period).
        'first_measurement': tm = 0 unconditionally, volume always ZEROED.
        In both cases, the timestamp is preserved as a LAG predecessor for the next row.
    uo_prewindow_lookback_hours : float
        How much pre-cohort UO data to load per patient when computing global LAG.
        Must be > 24 to ensure the -24h boundary row has a real predecessor.
        Default 48.0.
    """

    # Pre-window lookback (hours) - per subscore type
    resp_lookback_hours: float = 6.0
    liver_lookback_hours: float = 24.0
    kidney_lookback_hours: float = 12.0
    hemo_lookback_hours: float = 24.0

    # CV subscore
    pressor_min_duration_minutes: int = 60

    # Resp subscore
    pf_sf_expiry_hours: float = 4.0
    resp_episode_boundary: str = 'device_category'
    resp_episode_expiry_hours: float | None = 14.0
    resp_missing_mode_fill: str = 'forward_backward'
    fio2_lookback_scope: str = 'same_episode'

    # Deprecated alias for pf_sf_expiry_hours, accepted for at least one release.
    pf_sf_tolerance_hours: float | None = None

    # Brain subscore (footnote c)
    post_sedation_gcs_invalidate_hours: float = 12.0

    # Brain subscore (footnote d)
    deprioritize_gcs_motor: bool = False

    # Kidney subscore (daily carry-forward)
    rrt_carryforward_days: int = 3

    # Kidney subscore (urine output)
    uo_first_measurement_baseline: str = 'window_start'  # 'window_start' | 'first_measurement'
    uo_prewindow_lookback_hours: float = 48.0

    def __post_init__(self) -> None:
        if self.pf_sf_tolerance_hours is not None:
            warnings.warn(
                'SOFA2Config(pf_sf_tolerance_hours=...) is deprecated and will be '
                'removed; use pf_sf_expiry_hours instead. The value now means the '
                "maximum age of the FiO2 measured from its original charting time.",
                DeprecationWarning,
                stacklevel=3,
            )
            if self.pf_sf_expiry_hours not in (4.0, self.pf_sf_tolerance_hours):
                raise ValueError(
                    'Pass pf_sf_expiry_hours or the deprecated pf_sf_tolerance_hours, '
                    f'not both (got {self.pf_sf_expiry_hours!r} and '
                    f'{self.pf_sf_tolerance_hours!r}).'
                )
            self.pf_sf_expiry_hours = self.pf_sf_tolerance_hours
            # Consumed: cleared so dataclasses.replace() does not re-apply it.
            self.pf_sf_tolerance_hours = None

        _require_positive_hours('pf_sf_expiry_hours', self.pf_sf_expiry_hours)
        if self.resp_episode_expiry_hours is not None:
            _require_positive_hours('resp_episode_expiry_hours', self.resp_episode_expiry_hours)
        if not (isinstance(self.resp_lookback_hours, (int, float))
                and math.isfinite(self.resp_lookback_hours) and self.resp_lookback_hours >= 0):
            raise ValueError(
                f'resp_lookback_hours must be a finite number >= 0, got {self.resp_lookback_hours!r}'
            )

        if self.resp_episode_boundary not in RESP_EPISODE_BOUNDARIES:
            raise ValueError(
                f'resp_episode_boundary must be one of {RESP_EPISODE_BOUNDARIES}, '
                f'got {self.resp_episode_boundary!r}'
            )
        if self.resp_missing_mode_fill not in RESP_MISSING_MODE_FILLS:
            raise ValueError(
                f'resp_missing_mode_fill must be one of {RESP_MISSING_MODE_FILLS}, '
                f'got {self.resp_missing_mode_fill!r}'
            )
        if self.fio2_lookback_scope not in FIO2_LOOKBACK_SCOPES:
            raise ValueError(
                f'fio2_lookback_scope must be one of {FIO2_LOOKBACK_SCOPES}, '
                f'got {self.fio2_lookback_scope!r}'
            )


# =============================================================================
# Category Vocabulary Normalization
# =============================================================================

# device_category and mode_category were Title Case in CLIF 2.1 and re-slugged in
# CLIF 3.0 ('Room Air' -> 'room_air', 'High Flow NC' -> 'hfnc'). clifpy defaults to
# the 3.0 schema, so any hardcoded 2.1 literal silently never matches on 3.0 data.
# These helpers map BOTH vocabularies onto the canonical 3.0 slug.
#
# The mechanical rules are a SQL port of clifpy.utils.crosswalk.normalize_category_value;
# they are reproduced rather than called because that function is pandas/eager-polars
# only and SOFA-2 must stay lazy DuckDB.

# Values whose 3.0 form is an abbreviation the mechanical rules cannot produce.
# Keyed on the POST-normalization form. Source: schemas/crosswalks/clif_2.1_to_3.0.yaml
CATEGORY_ABBREVIATIONS = {
    'high_flow_nc': 'hfnc',
    'assist_control_volume_control': 'acvc',
    'pressure_regulated_volume_control': 'prvc',
    'pressure_support_or_cpap': 'ps_or_cpap',
}


def normalize_category_sql(col: str) -> str:
    """Return a DuckDB expression normalizing ``col`` to a canonical CLIF 3.0 slug.

    Mechanical rules, in order (ported from ``normalize_category_value``):
    lowercase and trim, ``&`` -> ``_and_``, ``/`` -> ``_or_``, then space / ``-`` /
    ``,`` / ``(`` / ``)`` -> ``_``, collapse runs of ``_``, strip leading and
    trailing ``_``. The curated abbreviations in :data:`CATEGORY_ABBREVIATIONS`
    are then applied, so both ``'High Flow NC'`` and ``'hfnc'`` yield ``'hfnc'``.

    Idempotent on values already in 3.0 form. NULL passes through as NULL, and a
    value that normalizes to the empty string becomes NULL — a deliberate
    divergence from the Python helper (which returns ``''``), so that a blank
    device never reads as a real device during episode construction.

    Parameters
    ----------
    col : str
        Column name or SQL expression to normalize.

    Returns
    -------
    str
        A SQL scalar expression. Safe to interpolate into a query.
    """
    normalized = (
        "nullif(trim(regexp_replace(regexp_replace("
        "replace(replace(lower(trim({c})), '&', '_and_'), '/', '_or_')"
        ", '[ ,()-]', '_', 'g'), '_+', '_', 'g'), '_'), '')"
    ).format(c=col)

    whens = '\n'.join(
        f"            WHEN '{raw}' THEN '{slug}'"
        for raw, slug in CATEGORY_ABBREVIATIONS.items()
    )
    return (
        "CASE {n}\n{whens}\n            ELSE {n}\n        END"
    ).format(n=normalized, whens=whens)


# =============================================================================
# ID Column Helpers (for alternative identity columns like encounter_block)
# =============================================================================

_SAFE_IDENTIFIER_RE = re.compile(r'^[a-zA-Z_][a-zA-Z0-9_]*$')


def _validate_id_name(
    cohort_rel: DuckDBPyRelation,
    id_name: str,
    *,
    id_mapping_provided: bool = False,
) -> None:
    """
    Validate that id_name is safe and present in the cohort.

    Parameters
    ----------
    cohort_rel : DuckDBPyRelation
        Cohort relation to validate against.
    id_name : str
        Column name to use as the identity column.
    id_mapping_provided : bool
        If True, skip the check that hospitalization_id is in the cohort
        (the mapping handles the link to CLIF tables separately).

    Raises
    ------
    ValueError
        If id_name is not a safe SQL identifier or is missing from cohort.
    """
    if not _SAFE_IDENTIFIER_RE.match(id_name):
        raise ValueError(
            f"id_name must be a safe SQL identifier (alphanumeric + underscore), got: {id_name!r}"
        )
    cols = set(cohort_rel.columns)
    if id_name not in cols:
        raise ValueError(f"id_name {id_name!r} not found in cohort columns: {sorted(cols)}")
    if id_name != 'hospitalization_id' and not id_mapping_provided and 'hospitalization_id' not in cols:
        raise ValueError(
            f"cohort must contain 'hospitalization_id' for CLIF table remapping "
            f"when id_name={id_name!r} and id_mapping is not provided. "
            f"Columns: {sorted(cols)}"
        )


def _extract_id_mapping(cohort_rel: DuckDBPyRelation, id_name: str) -> DuckDBPyRelation:
    """
    Extract distinct hospitalization_id → id_name mapping from cohort.

    Parameters
    ----------
    cohort_rel : DuckDBPyRelation
        Cohort with both hospitalization_id and id_name columns.
    id_name : str
        Target identity column name.

    Returns
    -------
    DuckDBPyRelation
        Columns: [hospitalization_id, {id_name}]
    """
    return duckdb.sql(f"""
        FROM cohort_rel
        SELECT DISTINCT hospitalization_id, {id_name}
    """)


def _remap_clif_rel(
    clif_rel: DuckDBPyRelation, id_name: str, mapping_rel
) -> DuckDBPyRelation:
    """
    Replace hospitalization_id with id_name column in a CLIF table.

    Uses an INNER JOIN with the mapping — rows whose hospitalization_id
    is not in the mapping are dropped (they would be dropped by subscore
    JOINs anyway).

    Parameters
    ----------
    clif_rel : DuckDBPyRelation
        CLIF table with hospitalization_id column.
    id_name : str
        Target identity column name.
    mapping_rel : pd.DataFrame | DuckDBPyRelation
        Mapping with columns [hospitalization_id, {id_name}].
        Accepts DataFrame (DuckDB auto-detects cardinality) or relation.

    Returns
    -------
    DuckDBPyRelation
        Same table with hospitalization_id replaced by id_name.
    """
    return duckdb.sql(f"""
        FROM clif_rel t
        JOIN mapping_rel m ON t.hospitalization_id = m.hospitalization_id
        SELECT t.* EXCLUDE(hospitalization_id), m.{id_name}
    """)


def _dedup_cohort(cohort_rel: DuckDBPyRelation, id_name: str) -> DuckDBPyRelation:
    """
    Deduplicate cohort to unique (id_name, start_dttm, end_dttm).

    After extracting the mapping, drop hospitalization_id and deduplicate
    so each (id_name, start_dttm, end_dttm) appears once.

    Parameters
    ----------
    cohort_rel : DuckDBPyRelation
        Cohort with id_name, start_dttm, end_dttm columns.
    id_name : str
        Identity column name.

    Returns
    -------
    DuckDBPyRelation
        Deduplicated cohort with columns [id_name, start_dttm, end_dttm].
    """
    return duckdb.sql(f"""
        FROM cohort_rel
        SELECT DISTINCT {id_name}, start_dttm, end_dttm
    """)


# =============================================================================
# Aggregation Queries (in-window only, no lookback)
# =============================================================================

# Lab specimens that are not blood, in either CLIF version's mCIDE: 3.0 urine, peritoneal,
# pleural, bal; 2.1 urine, csf, other. Blood is plasma_blood (3.0) or blood/plasma/serum (2.1).
NON_BLOOD_SPECIMENS = ('urine', 'peritoneal', 'pleural', 'bal', 'csf', 'other')


def _blood_labs(labs_rel: DuckDBPyRelation) -> DuckDBPyRelation:
    """Keep the lab rows SOFA-2 can score: blood samples that carry a numeric value.

    CLIF records the sample type in ``lab_specimen_category``, so one ``lab_category``
    (e.g. ``creatinine``, ``potassium``, ``bilirubin``) can also hold urine or body-fluid
    samples. A row is dropped when its specimen (any case, trimmed) is one of
    ``NON_BLOOD_SPECIMENS``; every other row is kept, including either version's blood
    spelling and rows with no specimen recorded. A row whose ``lab_value_numeric`` is NULL
    (a canceled or text-only result) is dropped too, so it cannot stand in for a real value
    in a window or a lookback. A check is skipped when its column is absent. Columns are
    never changed, and applying it twice gives the same rows as once.
    """
    conditions = []
    if SPECIMEN_COL in labs_rel.columns:
        non_blood = ', '.join(f"'{s}'" for s in NON_BLOOD_SPECIMENS)
        conditions.append(
            f"COALESCE(lower(trim(CAST({SPECIMEN_COL} AS VARCHAR))), '') NOT IN ({non_blood})")
    if 'lab_value_numeric' in labs_rel.columns:
        conditions.append('lab_value_numeric IS NOT NULL')
    return labs_rel.filter(' AND '.join(conditions)) if conditions else labs_rel


def _agg_labs(
    cohort_rel: DuckDBPyRelation,
    labs_rel: DuckDBPyRelation,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """
    Aggregate lab values within each scoring window.

    Returns one row per (id_name, start_dttm) with:

    - platelet_count (MIN - worse when lower)

    - po2_arterial (MIN)

    - creatinine (MAX - worse when higher)

    - bilirubin_total (MAX)

    - potassium, ph_min, bicarbonate (for RRT criteria fallback, footnote p)

    Each lab value includes a corresponding `*_dttm_offset` column (interval from start_dttm).
    Positive offset = in-window measurement.

    Parameters
    ----------
    cohort_rel : DuckDBPyRelation
        Cohort with columns [id_name, start_dttm, end_dttm]
    labs_rel : DuckDBPyRelation
        Labs table (CLIF labs)
    id_name : str
        Identity column name. Default 'hospitalization_id'.

    Returns
    -------
    DuckDBPyRelation
        Aggregated lab values per window with offset timestamps
    """
    labs_rel = _blood_labs(labs_rel)  # SOFA-2 scores blood samples only
    # Offset = lab_collect_dttm - start_dttm (positive for in-window)
    # _blood_labs has already dropped non-blood rows, so either bilirubin name counts here
    bili = bilirubin_sql_predicate('lab_category')
    return duckdb.sql(f"""
        FROM labs_rel t
        JOIN cohort_rel c ON
            t.{id_name} = c.{id_name}
            AND t.lab_collect_dttm >= c.start_dttm
            AND t.lab_collect_dttm <= c.end_dttm
        SELECT
            t.{id_name}
            , c.start_dttm  -- window identity
            -- MIN aggregations (worse = lower) with offsets
            , MIN(lab_value_numeric) FILTER(lab_category = 'platelet_count') AS platelet_count
            , ARG_MIN(lab_collect_dttm, lab_value_numeric) FILTER(lab_category = 'platelet_count') - c.start_dttm AS platelet_dttm_offset
            , MIN(lab_value_numeric) FILTER(lab_category = 'po2_arterial') AS po2_arterial
            , ARG_MIN(lab_collect_dttm, lab_value_numeric) FILTER(lab_category = 'po2_arterial') - c.start_dttm AS po2_arterial_dttm_offset
            -- MAX aggregations (worse = higher) with offsets
            , MAX(lab_value_numeric) FILTER(lab_category = 'creatinine') AS creatinine
            , ARG_MAX(lab_collect_dttm, lab_value_numeric) FILTER(lab_category = 'creatinine') - c.start_dttm AS creatinine_dttm_offset
            , MAX(lab_value_numeric) FILTER({bili}) AS bilirubin_total
            , ARG_MAX(lab_collect_dttm, lab_value_numeric) FILTER({bili}) - c.start_dttm AS bilirubin_dttm_offset
            -- Footnote p: RRT criteria fallback labs with offsets
            , MAX(lab_value_numeric) FILTER(lab_category = 'potassium') AS potassium
            , ARG_MAX(lab_collect_dttm, lab_value_numeric) FILTER(lab_category = 'potassium') - c.start_dttm AS potassium_dttm_offset
            , MIN(lab_value_numeric) FILTER(lab_category IN ('ph_arterial', 'ph_venous')) AS ph_min
            , ARG_MIN(lab_collect_dttm, lab_value_numeric) FILTER(lab_category IN ('ph_arterial', 'ph_venous')) - c.start_dttm AS ph_dttm_offset
            , MIN(lab_value_numeric) FILTER(lab_category = 'bicarbonate') AS bicarbonate
            , ARG_MIN(lab_collect_dttm, lab_value_numeric) FILTER(lab_category = 'bicarbonate') - c.start_dttm AS bicarbonate_dttm_offset
        WHERE t.lab_category IN (
            'platelet_count', 'creatinine', 'bilirubin_total', 'bilirubin', 'po2_arterial',
            'potassium', 'ph_arterial', 'ph_venous', 'bicarbonate'
        )
        GROUP BY t.{id_name}, c.start_dttm
    """)


def _agg_gcs(
    cohort_rel: DuckDBPyRelation,
    assessments_rel: DuckDBPyRelation,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """
    Aggregate GCS (min) within each scoring window for brain subscore.

    Parameters
    ----------
    cohort_rel : DuckDBPyRelation
        Cohort with columns [id_name, start_dttm, end_dttm]
    assessments_rel : DuckDBPyRelation
        Patient assessments table (CLIF patient_assessments)
    id_name : str
        Identity column name. Default 'hospitalization_id'.

    Returns
    -------
    DuckDBPyRelation
        Columns: [id_name, start_dttm, gcs_min]
    """
    return duckdb.sql(f"""
        FROM assessments_rel t
        JOIN cohort_rel c ON
            t.{id_name} = c.{id_name}
            AND t.recorded_dttm >= c.start_dttm
            AND t.recorded_dttm <= c.end_dttm
        SELECT
            t.{id_name}
            , c.start_dttm  -- window identity
            , MIN(numerical_value) AS gcs_min
        WHERE assessment_category = 'gcs_total'
        GROUP BY t.{id_name}, c.start_dttm
    """)


def _agg_map(
    cohort_rel: DuckDBPyRelation,
    vitals_rel: DuckDBPyRelation,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """
    Aggregate MAP (min) within each scoring window for CV subscore.

    Parameters
    ----------
    cohort_rel : DuckDBPyRelation
        Cohort with columns [id_name, start_dttm, end_dttm]
    vitals_rel : DuckDBPyRelation
        Vitals table (CLIF vitals)
    id_name : str
        Identity column name. Default 'hospitalization_id'.

    Returns
    -------
    DuckDBPyRelation
        Columns: [id_name, start_dttm, map_min, map_min_dttm_offset]
        Offset is interval from start_dttm (always positive for in-window)
    """
    return duckdb.sql(f"""
        FROM vitals_rel t
        JOIN cohort_rel c ON
            t.{id_name} = c.{id_name}
            AND t.recorded_dttm >= c.start_dttm
            AND t.recorded_dttm <= c.end_dttm
        SELECT
            t.{id_name}
            , c.start_dttm  -- window identity
            , MIN(vital_value) AS map_min
            , ARG_MIN(t.recorded_dttm, vital_value) - c.start_dttm AS map_min_dttm_offset
        WHERE vital_category = 'map'
        GROUP BY t.{id_name}, c.start_dttm
    """)


# =============================================================================
# Flag Queries
# =============================================================================

def _flag_rrt(
    cohort_rel: DuckDBPyRelation,
    crrt_rel: DuckDBPyRelation,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """
    Detect RRT administration during each scoring window for kidney subscore.

    Parameters
    ----------
    cohort_rel : DuckDBPyRelation
        Cohort with columns [id_name, start_dttm, end_dttm]
    crrt_rel : DuckDBPyRelation
        CRRT therapy table (CLIF crrt_therapy)
    id_name : str
        Identity column name. Default 'hospitalization_id'.

    Returns
    -------
    DuckDBPyRelation
        Columns: [id_name, start_dttm, has_rrt, rrt_dttm_offset]
        Only includes rows where RRT was detected (has_rrt = 1)
    """
    return duckdb.sql(f"""
        FROM crrt_rel t
        JOIN cohort_rel c ON
            t.{id_name} = c.{id_name}
            AND t.recorded_dttm >= c.start_dttm
            AND t.recorded_dttm <= c.end_dttm
        SELECT
            t.{id_name}
            , c.start_dttm
            , 1 AS has_rrt
            , MIN(t.recorded_dttm) - c.start_dttm AS rrt_dttm_offset
        GROUP BY t.{id_name}, c.start_dttm
    """)


CONT_DELIRIUM_DRUGS = ['dexmedetomidine']
INTM_DELIRIUM_DRUGS = ['haloperidol', 'quetiapine', 'ziprasidone', 'olanzapine']


def _flag_delirium_drug(
    cohort_rel: DuckDBPyRelation,
    cont_meds_rel: DuckDBPyRelation,
    intm_meds_rel: DuckDBPyRelation,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """
    Detect delirium drug administration during each scoring window.

    Per footnote e: delirium drug administration -> brain subscore minimum 1 point.

    Continuous delirium drugs (dexmedetomidine): pre-window ASOF + in-window from
    medication_admin_continuous.

    Intermittent delirium drugs (haloperidol, quetiapine, ziprasidone, olanzapine):
    in-window only from medication_admin_intermittent, filtered by
    med_dose > 0 AND mar_action_category != 'not_given'.

    Parameters
    ----------
    cohort_rel : DuckDBPyRelation
        Cohort with columns [id_name, start_dttm, end_dttm]
    cont_meds_rel : DuckDBPyRelation
        Continuous medication administrations (CLIF medication_admin_continuous)
    intm_meds_rel : DuckDBPyRelation
        Intermittent medication administrations (CLIF medication_admin_intermittent)
    id_name : str
        Identity column name. Default 'hospitalization_id'.

    Returns
    -------
    DuckDBPyRelation
        Columns: [id_name, start_dttm, has_delirium_drug, delirium_drug_dttm_offset]
        Only includes rows where delirium drug was detected (has_delirium_drug = 1).
        delirium_drug_dttm_offset = interval from start_dttm to earliest admin.
    """
    cont_delirium_list = CONT_DELIRIUM_DRUGS
    cont_delirium_tuple = tuple(CONT_DELIRIUM_DRUGS)
    intm_delirium_tuple = tuple(INTM_DELIRIUM_DRUGS)

    # --- Continuous delirium drugs (dexmedetomidine): pre-window ASOF + in-window ---

    # Pre-window: ASOF JOIN to detect drugs already infusing at window start
    cont_pre_window = duckdb.sql(f"""
        WITH med_cats AS (
            SELECT UNNEST({cont_delirium_list}::VARCHAR[]) AS med_category
        ),
        cohort_meds AS (
            FROM cohort_rel c
            CROSS JOIN med_cats m
            SELECT c.{id_name}, c.start_dttm, c.end_dttm, m.med_category
        )
        FROM cohort_meds cm
        ASOF LEFT JOIN cont_meds_rel t
            ON cm.{id_name} = t.{id_name}
            AND cm.med_category = t.med_category
            AND cm.start_dttm > t.admin_dttm
        SELECT
            cm.{id_name}
            , cm.start_dttm
            , t.admin_dttm
        WHERE t.{id_name} IS NOT NULL
            AND t.mar_action_category != 'stop'
            AND t.med_dose > 0
    """)

    # In-window continuous delirium drugs
    cont_in_window = duckdb.sql(f"""
        FROM cont_meds_rel t
        JOIN cohort_rel c ON
            t.{id_name} = c.{id_name}
            AND t.admin_dttm >= c.start_dttm
            AND t.admin_dttm <= c.end_dttm
        SELECT
            t.{id_name}
            , c.start_dttm
            , t.admin_dttm
        WHERE t.med_category IN {cont_delirium_tuple}
            AND t.med_dose > 0
    """)

    # --- Intermittent delirium drugs: in-window only ---

    intm_in_window = duckdb.sql(f"""
        FROM intm_meds_rel t
        JOIN cohort_rel c ON
            t.{id_name} = c.{id_name}
            AND t.admin_dttm >= c.start_dttm
            AND t.admin_dttm <= c.end_dttm
        SELECT
            t.{id_name}
            , c.start_dttm
            , t.admin_dttm
        WHERE t.med_category IN {intm_delirium_tuple}
            AND t.med_dose > 0
            AND t.mar_action_category != 'not_given'
    """)

    return duckdb.sql(f"""
        FROM (
            FROM cont_pre_window SELECT *
            UNION ALL
            FROM cont_in_window SELECT *
            UNION ALL
            FROM intm_in_window SELECT *
        )
        SELECT
            {id_name}
            , start_dttm
            , 1 AS has_delirium_drug
            , MIN(admin_dttm) - start_dttm AS delirium_drug_dttm_offset
        GROUP BY {id_name}, start_dttm
    """)


def _flag_mechanical_cv_support(
    cohort_rel: DuckDBPyRelation,
    ecmo_rel: DuckDBPyRelation,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """
    Detect mechanical cardiovascular support during each scoring window.

    Per footnote n: mechanical CV support -> CV subscore 4 points.
    Devices include:
    - Non-VV ECMO: ecmo_configuration_category IN ('va', 'va_v', 'vv_a')
    - IABP: mcs_group = 'iabp'
    - LV assist / microaxial flow pump: mcs_group IN ('impella_lvad', 'temporary_lvad', 'durable_lvad')
    - RV assist: mcs_group = 'temporary_rvad'

    NOTE: VV-ECMO (ecmo_configuration_category = 'vv') is excluded per footnote i
    (VV-ECMO is respiratory only, does not score in CV).

    Parameters
    ----------
    cohort_rel : DuckDBPyRelation
        Cohort with columns [id_name, start_dttm, end_dttm]
    ecmo_rel : DuckDBPyRelation
        ECMO/MCS table (CLIF ecmo_mcs)
    id_name : str
        Identity column name. Default 'hospitalization_id'.

    Returns
    -------
    DuckDBPyRelation
        Columns: [id_name, start_dttm, has_mechanical_cv_support, mechanical_cv_dttm_offset]
        Only includes rows where mechanical CV support was detected (has_mechanical_cv_support = 1)
    """
    return duckdb.sql(f"""
        FROM ecmo_rel t
        JOIN cohort_rel c ON
            t.{id_name} = c.{id_name}
            AND t.recorded_dttm >= c.start_dttm
            AND t.recorded_dttm <= c.end_dttm
        SELECT
            t.{id_name}
            , c.start_dttm
            , 1 AS has_mechanical_cv_support
            , MIN(t.recorded_dttm) - c.start_dttm AS mechanical_cv_dttm_offset
        WHERE
            -- Non-VV ECMO configurations (footnote i CV part)
            t.ecmo_configuration_category IN ('va', 'va_v', 'vv_a')
            -- IABP (footnote n)
            OR t.mcs_group = 'iabp'
            -- LV assist devices / microaxial flow pumps (footnote n)
            OR t.mcs_group IN ('impella_lvad', 'temporary_lvad', 'durable_lvad')
            -- RV assist devices (footnote n)
            OR t.mcs_group = 'temporary_rvad'
        GROUP BY t.{id_name}, c.start_dttm
    """)


# =============================================================================
# Sedation Detection (for brain subscore)
# =============================================================================

# =============================================================================
# Shared Scoring SQL Helpers
# =============================================================================

def _hemo_score_sql(value_expr: str, alias: str = 'sofa2_hemo') -> str:
    """Generate CASE WHEN SQL for hemostasis scoring thresholds.

    Shared between windowed and rolling implementations to keep
    scoring thresholds in one place.

    Parameters
    ----------
    value_expr : str
        SQL expression for the platelet count (e.g., 'p.platelet_count').
    alias : str
        Column alias for the result. Default 'sofa2_hemo'.

    Returns
    -------
    str
        SQL CASE expression with DuckDB reusable alias syntax.
    """
    return f"""{alias}: CASE
                WHEN {value_expr} IS NULL THEN NULL
                WHEN {value_expr} <= 50 THEN 4
                WHEN {value_expr} <= 80 THEN 3
                WHEN {value_expr} <= 100 THEN 2
                WHEN {value_expr} <= 150 THEN 1
                ELSE 0
            END"""


SEDATION_DRUGS = [
    'propofol',
    'dexmedetomidine',
    'ketamine',
    'midazolam',
    'fentanyl',
    'hydromorphone',
    'morphine',
    'remifentanil',
    'pentobarbital',
    'lorazepam',
]


# NOTE: DEPRECATED — retained for reference. Use _detect_sedation_episodes() instead.
# The earliest-onset approach was simpler but clinicians preferred episode-based
# GCS invalidation with post_sedation_gcs_invalidate_hours.
def _find_earliest_sedation(
    cohort_rel: DuckDBPyRelation,
    cont_meds_rel: DuckDBPyRelation,
    intm_meds_rel: DuckDBPyRelation,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """
    DEPRECATED: Use _detect_sedation_episodes() instead. Retained for reference only.

    Find earliest sedation drug administration per scoring window.

    Checks three sources:
    1. Pre-window ASOF for continuous sedation drugs (already infusing at window start)
    2. In-window continuous sedation drugs (admin_dttm within [start_dttm, end_dttm])
    3. In-window intermittent sedation drugs (med_dose > 0 AND mar_action_category != 'not_given')

    For source 1 (pre-window ASOF), if a continuous sedation drug was already active at
    window start, we set earliest_sedation_dttm = start_dttm (the drug was on before the
    window began, so ALL GCS in-window are invalidated).

    Parameters
    ----------
    cohort_rel : DuckDBPyRelation
        Cohort with columns [id_name, start_dttm, end_dttm]
    cont_meds_rel : DuckDBPyRelation
        Continuous medication administrations (CLIF medication_admin_continuous)
    intm_meds_rel : DuckDBPyRelation
        Intermittent medication administrations (CLIF medication_admin_intermittent)
    id_name : str
        Identity column name. Default 'hospitalization_id'.

    Returns
    -------
    DuckDBPyRelation
        Columns: [id_name, start_dttm, earliest_sedation_dttm]
        One row per window that has any sedation. Windows without sedation are absent.
    """
    sedation_drugs_list = SEDATION_DRUGS
    sedation_drugs_tuple = tuple(SEDATION_DRUGS)

    # Source 1: Pre-window ASOF for continuous drugs already infusing at window start
    cont_pre_window = duckdb.sql(f"""
        WITH med_cats AS (
            SELECT UNNEST({sedation_drugs_list}::VARCHAR[]) AS med_category
        ),
        cohort_meds AS (
            FROM cohort_rel c
            CROSS JOIN med_cats m
            SELECT c.{id_name}, c.start_dttm, c.end_dttm, m.med_category
        )
        FROM cohort_meds cm
        ASOF LEFT JOIN cont_meds_rel t
            ON cm.{id_name} = t.{id_name}
            AND cm.med_category = t.med_category
            AND cm.start_dttm > t.admin_dttm
        SELECT
            cm.{id_name}
            , cm.start_dttm
            -- Actual pre-window admin time (negative offset from start_dttm)
            , t.admin_dttm AS sedation_dttm
        WHERE t.{id_name} IS NOT NULL
            AND t.mar_action_category != 'stop'
            AND t.med_dose > 0
    """)

    # Source 2: In-window continuous sedation drugs
    cont_in_window = duckdb.sql(f"""
        FROM cont_meds_rel t
        JOIN cohort_rel c ON
            t.{id_name} = c.{id_name}
            AND t.admin_dttm >= c.start_dttm
            AND t.admin_dttm <= c.end_dttm
        SELECT
            t.{id_name}
            , c.start_dttm
            , t.admin_dttm AS sedation_dttm
        WHERE t.med_category IN {sedation_drugs_tuple}
            AND t.med_dose > 0
    """)

    # Source 3: In-window intermittent sedation drugs
    intm_in_window = duckdb.sql(f"""
        FROM intm_meds_rel t
        JOIN cohort_rel c ON
            t.{id_name} = c.{id_name}
            AND t.admin_dttm >= c.start_dttm
            AND t.admin_dttm <= c.end_dttm
        SELECT
            t.{id_name}
            , c.start_dttm
            , t.admin_dttm AS sedation_dttm
        WHERE t.med_category IN {sedation_drugs_tuple}
            AND t.med_dose > 0
            AND t.mar_action_category != 'not_given'
    """)

    # UNION ALL → MIN per window
    return duckdb.sql(f"""
        FROM (
            FROM cont_pre_window SELECT *
            UNION ALL
            FROM cont_in_window SELECT *
            UNION ALL
            FROM intm_in_window SELECT *
        )
        SELECT
            {id_name}
            , start_dttm
            , MIN(sedation_dttm) AS earliest_sedation_dttm
        GROUP BY {id_name}, start_dttm
    """)


def _detect_sedation_episodes(
    cohort_rel: DuckDBPyRelation,
    cont_meds_rel: DuckDBPyRelation,
    post_sedation_gcs_invalidate_hours: float = 1.0,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """
    Detect sedation episodes within each scoring window for brain subscore.

    Uses the window-bounded episode pattern: pre-window ASOF + pre-window
    lookback + in-window + forward-fill at end_dttm. This captures sedation
    that started before the window (including recently-stopped episodes whose
    post-sedation period extends into the window) and extends episodes to the
    window boundary if the drug is still running.

    Episode detection uses LAG + cumulative SUM (same as CV subscore).
    Sedation episodes invalidate GCS measurements during the episode and for
    post_sedation_gcs_invalidate_hours after the episode ends.

    Parameters
    ----------
    cohort_rel : DuckDBPyRelation
        Cohort with columns [id_name, start_dttm, end_dttm]
    cont_meds_rel : DuckDBPyRelation
        Continuous medication administrations (CLIF medication_admin_continuous)
    post_sedation_gcs_invalidate_hours : float
        Hours after sedation episode ends where GCS measurements remain invalid.
        Default 1.0.
    id_name : str
        Identity column name. Default 'hospitalization_id'.

    Returns
    -------
    DuckDBPyRelation
        Columns: [id_name, start_dttm, sedation_start, sedation_end_extended]
        One row per sedation episode per window.
        sedation_end_extended = episode_end + post_sedation_gcs_invalidate_hours
    """
    sedation_drugs_list = SEDATION_DRUGS
    sedation_drugs_tuple = tuple(SEDATION_DRUGS)

    # -------------------------------------------------------------------------
    # Collect sedation events from 4 temporal slices
    # -------------------------------------------------------------------------

    # Pre-window: ASOF JOIN to detect drugs already infusing at window start
    sedation_at_start = duckdb.sql(f"""
        WITH med_cats AS (
            SELECT UNNEST({sedation_drugs_list}::VARCHAR[]) AS med_category
        ),
        cohort_meds AS (
            FROM cohort_rel c
            CROSS JOIN med_cats m
            SELECT c.{id_name}, c.start_dttm, c.end_dttm, m.med_category
        )
        FROM cohort_meds cm
        ASOF LEFT JOIN cont_meds_rel t
            ON cm.{id_name} = t.{id_name}
            AND cm.med_category = t.med_category
            AND cm.start_dttm > t.admin_dttm
        SELECT
            cm.{id_name}
            , cm.start_dttm
            , t.admin_dttm
            , cm.med_category
            , t.med_dose
            , t.mar_action_category
        WHERE t.{id_name} IS NOT NULL
    """)

    # Pre-window lookback: all sedation events in [start - post_sed_hours, start)
    # Captures recently-stopped episodes whose post-sedation period extends into
    # the window. The ASOF above only returns the single nearest record (which may
    # be a stop), missing earlier events needed to reconstruct the full episode.
    sedation_pre_window = duckdb.sql(f"""
        FROM cont_meds_rel t
        JOIN cohort_rel c ON
            t.{id_name} = c.{id_name}
            AND t.admin_dttm >= c.start_dttm - INTERVAL '{post_sedation_gcs_invalidate_hours} hours'
            AND t.admin_dttm < c.start_dttm
        SELECT
            t.{id_name}
            , c.start_dttm
            , t.admin_dttm
            , t.med_category
            , t.med_dose
            , t.mar_action_category
        WHERE t.med_category IN {sedation_drugs_tuple}
    """)

    # In-window: standard events during [start_dttm, end_dttm]
    sedation_in_window = duckdb.sql(f"""
        FROM cont_meds_rel t
        JOIN cohort_rel c ON
            t.{id_name} = c.{id_name}
            AND t.admin_dttm >= c.start_dttm
            AND t.admin_dttm <= c.end_dttm
        SELECT
            t.{id_name}
            , c.start_dttm
            , t.admin_dttm
            , t.med_category
            , t.med_dose
            , t.mar_action_category
        WHERE t.med_category IN {sedation_drugs_tuple}
    """)

    # At-end: forward-fill drug state AT end_dttm (window-bounded, NOT after)
    # Uses end_dttm as synthetic admin_dttm to extend episodes to window boundary
    sedation_at_end = duckdb.sql(f"""
        WITH med_cats AS (
            SELECT UNNEST({sedation_drugs_list}::VARCHAR[]) AS med_category
        ),
        cohort_meds AS (
            FROM cohort_rel c
            CROSS JOIN med_cats m
            SELECT c.{id_name}, c.start_dttm, c.end_dttm, m.med_category
        )
        FROM cohort_meds cm
        ASOF LEFT JOIN cont_meds_rel t
            ON cm.{id_name} = t.{id_name}
            AND cm.med_category = t.med_category
            AND cm.end_dttm >= t.admin_dttm
        SELECT
            cm.{id_name}
            , cm.start_dttm
            , cm.end_dttm AS admin_dttm  -- synthetic forward-fill at window boundary
            , cm.med_category
            , t.med_dose
            , t.mar_action_category
        WHERE t.{id_name} IS NOT NULL
            AND t.med_dose > 0
            AND COALESCE(t.mar_action_category, '') != 'stop'
    """)

    # Combine all temporal slices
    sedation_events = duckdb.sql("""
        FROM sedation_at_start SELECT *
        UNION ALL
        FROM sedation_pre_window SELECT *
        UNION ALL
        FROM sedation_in_window SELECT *
        UNION ALL
        FROM sedation_at_end SELECT *
    """)

    # -------------------------------------------------------------------------
    # Dedup + episode detection (unchanged pipeline)
    # -------------------------------------------------------------------------

    return duckdb.sql(f"""
        WITH deduped AS (
            -- MAR deduplication (same pattern as CV subscore)
            FROM sedation_events
            SELECT *
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY {id_name}, start_dttm, admin_dttm, med_category
                ORDER BY
                    CASE WHEN mar_action_category IS NULL THEN 10
                        WHEN mar_action_category IN ('verify', 'not_given') THEN 9
                        WHEN mar_action_category = 'stop' THEN 8
                        WHEN mar_action_category = 'going' THEN 7
                        ELSE 1 END,
                    CASE WHEN med_dose > 0 THEN 1 ELSE 2 END,
                    med_dose DESC
            ) = 1
        ),
        any_sedation AS (
            -- Collapse to single "is_sedated" flag per timestamp
            -- A patient is sedated if ANY sedation drug is actively infusing
            FROM deduped
            SELECT
                {id_name}
                , start_dttm
                , admin_dttm
                , MAX(CASE WHEN med_dose > 0 AND mar_action_category != 'stop' THEN 1 ELSE 0 END) AS is_sedated
            GROUP BY {id_name}, start_dttm, admin_dttm
        ),
        with_lag AS (
            FROM any_sedation
            SELECT
                *
                , LAG(is_sedated) OVER w AS prev_is_sedated
            WINDOW w AS (PARTITION BY {id_name}, start_dttm ORDER BY admin_dttm)
        ),
        episode_groups AS (
            -- Detect episode transitions: is_sedated=1 AND prev_is_sedated=0
            FROM with_lag
            SELECT
                *
                , SUM(CASE WHEN is_sedated = 1 AND COALESCE(prev_is_sedated, 0) = 0 THEN 1 ELSE 0 END) OVER w AS sedation_episode
            WINDOW w AS (PARTITION BY {id_name}, start_dttm ORDER BY admin_dttm)
        ),
        with_episode_bounds AS (
            FROM episode_groups
            SELECT
                *
                , FIRST_VALUE(admin_dttm) OVER episode_w AS episode_start
                , LAST_VALUE(admin_dttm) OVER episode_w AS episode_end
            WINDOW episode_w AS (
                PARTITION BY {id_name}, start_dttm, sedation_episode
                ORDER BY admin_dttm
                ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
            )
        )
        -- Return distinct episodes with extended end time
        FROM with_episode_bounds
        SELECT DISTINCT
            {id_name}
            , start_dttm
            , episode_start AS sedation_start
            , episode_end AS sedation_end
            , episode_end + INTERVAL '{post_sedation_gcs_invalidate_hours} hours' AS sedation_end_extended
        WHERE is_sedated = 1
    """)


# =============================================================================
# Window Expansion
# =============================================================================

def _expand_to_daily_windows(
    cohort_rel: DuckDBPyRelation,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """
    Expand arbitrary duration windows into complete 24-hour periods.

    Takes input windows of any duration >= 24 hours and breaks them into
    complete 24-hour chunks. Partial days at the end are dropped.

    Parameters
    ----------
    cohort_rel : DuckDBPyRelation
        Cohort with columns [id_name, start_dttm, end_dttm].
        Windows can be any duration >= 24 hours.
    id_name : str
        Identity column name. Default 'hospitalization_id'.

    Returns
    -------
    DuckDBPyRelation
        Expanded cohort with one row per complete 24-hour period:

        - id_name

        - start_dttm (start of the 24h period)

        - end_dttm (end of the 24h period)

        - nth_day (1-indexed: 1, 2, 3, ...)

    Notes
    -----
    - Windows < 24 hours produce no output rows

    - Partial days at the end are dropped

    - Example: 47 hours → 1 row (nth_day=1); 49 hours → 2 rows (nth_day=1, 2)
    """
    return duckdb.sql(f"""
        WITH window_info AS (
            -- Calculate number of complete 24h periods per window
            FROM cohort_rel
            SELECT
                {id_name}
                , start_dttm AS original_start_dttm
                , end_dttm
                -- Number of complete 24h periods (floor division)
                , FLOOR(DATEDIFF('hour', start_dttm, end_dttm) / 24)::INTEGER AS num_complete_days
        ),
        expanded AS (
            -- Generate one row per complete 24h period
            FROM window_info w
            -- UNNEST with generate_series creates rows [0, 1, 2, ..., num_complete_days - 1]
            SELECT
                w.{id_name}
                , w.original_start_dttm
                , UNNEST(generate_series(0, w.num_complete_days - 1)) AS day_offset
            WHERE w.num_complete_days >= 1  -- Filter out windows < 24h
        )
        -- Calculate start/end for each 24h period
        FROM expanded
        SELECT
            {id_name}
            , original_start_dttm + (day_offset * INTERVAL '24 hours') AS start_dttm
            , original_start_dttm + ((day_offset + 1) * INTERVAL '24 hours') AS end_dttm
            , (day_offset + 1)::INTEGER AS nth_day  -- 1-indexed
    """)
