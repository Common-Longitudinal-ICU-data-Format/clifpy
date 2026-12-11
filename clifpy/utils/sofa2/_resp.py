"""Respiratory subscore calculation for SOFA-2.

Scoring (per SOFA-2 spec):
P/F ratio cutoffs:
- P/F > 300: 0 points
- P/F ≤ 300: 1 point
- P/F ≤ 225: 2 points
- P/F ≤ 150 + advanced ventilatory support: 3 points
- P/F ≤ 75 + advanced ventilatory support: 4 points

S/F ratio cutoffs (when PaO2 unavailable and SpO2 < 98%):
- S/F > 300: 0 points
- S/F ≤ 300: 1 point
- S/F ≤ 250: 2 points
- S/F ≤ 200 + advanced ventilatory support: 3 points
- S/F ≤ 120 + advanced ventilatory support: 4 points

Special rules:
- Any ECMO (VV or non-VV): 4 points in resp regardless of ratio (footnote i)
  VV-ECMO does NOT score in CV; non-VV ECMO scores 4 in both resp and CV.
- Advanced ventilatory support includes: IMV, NIPPV, CPAP, High Flow NC
"""

from __future__ import annotations

import duckdb
from duckdb import DuckDBPyRelation

from ._utils import SOFA2Config, _blood_labs, normalize_category_sql
from clifpy.utils.logging_config import get_logger

logger = get_logger('utils.sofa2.resp')


# Modes that imply invasive mechanical ventilation. Canonical 3.0 slugs; the 2.1
# spellings reach these via normalize_category_sql. Every mode in this list is
# delivered only by an invasive ventilator.
IMV_MODES = ('acvc', 'pressure_control', 'prvc', 'simv', 'volume_support', 'aprv')

# footnote g counts CPAP and BiPAP as advanced support, but is_advanced_support reads
# device_category only — so a NULL device with one of these modes must be filled.
# `ps_or_cpap` is ambiguous between support modes; CPAP is the
# conservative read because it is the one footnote g names explicitly.
CPAP_MODES = ('ps_or_cpap',)

# Modes that imply non-invasive ventilation. AVAPS (average volume-assured pressure
# support, CLIF 3.0 only) is a BiPAP mode.
NIPPV_MODES = ('avaps',)

# An FiO2 outside this range is impossible (below room air, or above pure oxygen).
# The floor is 0.20 rather than 0.21 because charted room air is often rounded to 0.2.
FIO2_VALID_RANGE = (0.20, 1.00)

# Deliberately NOT inferred: `t_piece` (passive weaning circuit, no positive pressure,
# outside footnote g) and `blow_by`.


# Devices in descending order of support, as the CLIF 3.0 schema lists them. Used
# to resolve same-timestamp rows worst-wins (the most supportive device is kept).
DEVICE_SUPPORT_ORDER = ('imv', 'nippv', 'cpap', 'hfnc', 'face_mask', 'trach_collar',
                        't_piece', 'nasal_cannula', 'room_air', 'other')

# Devices a NULL row may inherit when the rows on both sides agree. Ventilation is
# continuous between two ventilator rows; an empty row between two room-air or
# nasal-cannula rows is not evidence of anything (and inferring it would make an old
# FiO2 look freshly charted).
NEIGHBOUR_INFERRED_DEVICES = ('imv', 'nippv')


def _normalize_resp_categories(resp_rel: DuckDBPyRelation) -> DuckDBPyRelation:
    """Map ``device_category`` and ``mode_category`` to canonical CLIF 3.0 slugs,
    so 2.1 and 3.0 inputs behave identically."""
    dev_sql = normalize_category_sql('device_category')
    mode_sql = normalize_category_sql('mode_category')
    return duckdb.sql(f"""
        FROM resp_rel
        SELECT * REPLACE (
            {dev_sql} AS device_category
            , {mode_sql} AS mode_category
        )
    """)


def _infer_resp_devices(
    resp_rel: DuckDBPyRelation,
    *,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """Infer a missing ``device_category`` from the mode, else from its neighbours.

    Expects canonical slugs and one row per timestamp (so the neighbours are well
    defined). A NULL device is filled from ``mode_category`` where the mode implies
    a device (:data:`IMV_MODES`, :data:`CPAP_MODES`, :data:`NIPPV_MODES`); otherwise, when the rows on
    both sides carry the same device in :data:`NEIGHBOUR_INFERRED_DEVICES`, it takes
    that device — the neighbour rule of ``waterfall.py``, without its ventilator-
    setting checks, as DuckDB ``LAG``/``LEAD``. An existing device is never
    overwritten.
    """
    imv_list = ', '.join(f"'{m}'" for m in IMV_MODES)
    cpap_list = ', '.join(f"'{m}'" for m in CPAP_MODES)
    nippv_list = ', '.join(f"'{m}'" for m in NIPPV_MODES)
    neighbour_list = ', '.join(f"'{d}'" for d in NEIGHBOUR_INFERRED_DEVICES)

    return duckdb.sql(f"""
        WITH from_mode AS (
            -- Infer from mode_category where the mode implies a device
            FROM resp_rel
            SELECT * REPLACE (
                CASE
                    WHEN device_category IS NOT NULL THEN device_category
                    WHEN mode_category IN ({imv_list}) THEN 'imv'
                    WHEN mode_category IN ({cpap_list}) THEN 'cpap'
                    WHEN mode_category IN ({nippv_list}) THEN 'nippv'
                    ELSE device_category
                END AS device_category
            )
        )
        -- Infer ventilation from the rows on both sides when they agree
        FROM from_mode
        SELECT * REPLACE (
            COALESCE(
                device_category
                , CASE
                    WHEN LAG(device_category) OVER w IN ({neighbour_list})
                         AND LAG(device_category) OVER w = LEAD(device_category) OVER w
                    THEN LAG(device_category) OVER w
                  END
            ) AS device_category
        )
        WINDOW w AS (PARTITION BY {id_name} ORDER BY recorded_dttm)
    """)


def _normalize_and_infer_devices(
    resp_rel: DuckDBPyRelation,
    *,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """Normalize category vocabularies, then infer a missing ``device_category``.

    Convenience composition of :func:`_normalize_resp_categories` and
    :func:`_infer_resp_devices`. The pipeline itself runs the data-quality guards
    between the two, so inference sees one row per timestamp.
    """
    return _infer_resp_devices(_normalize_resp_categories(resp_rel), id_name=id_name)


def _apply_resp_data_quality(
    resp_rel: DuckDBPyRelation,
    *,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """Apply the three respiratory data-quality guards, in order.

    Expects canonical category slugs (run after :func:`_normalize_resp_categories`)
    and runs before device inference, so inference sees one row per timestamp.

    1. **FiO2 unit scale and range.** A site charting FiO2 as a percentage (``40``
       rather than ``0.40``) would otherwise produce P/F ratios ~100x too small and
       score every patient 4, silently. When the column MEDIAN exceeds 1.0 the whole
       column is divided by 100 and the fact is logged at WARNING with the number of
       affected hospitalizations. (``waterfall.py`` makes the same decision on the
       mean; the median is used because one mis-entered value such as ``95`` among
       fractions drags a small sample's mean above 1.0.) Any value then outside
       ``[0.20, 1.00]`` is impossible as an FiO2 and becomes NULL, with its count
       logged — so a stray fraction in a percentage column, or a percentage among
       fractions, is dropped rather than scored.

    2. **Duplicate timestamps.** Rows sharing a ``recorded_dttm`` collapse to one,
       column by column and worst-wins: the highest ``fio2_set``, ``lpm_set`` and
       ``peep_set``, and the most supportive ``device_category``
       (:data:`DEVICE_SUPPORT_ORDER`) with its mode. A site that charts the device
       and the settings as separate rows at one time keeps both, and the result
       never depends on input row order. The collapsed-row count is logged.

    3. **PEEP on nasal cannula** (the same check as ``waterfall.py``). A nasal
       cannula cannot deliver PEEP, so ``device_category`` is reset to NULL and left
       to inference rather than trusted.

    Notes
    -----
    The scale decision needs a whole-column aggregate, so this function executes one
    scalar query (median and counts) rather than staying fully lazy. That is a single
    scalar row, not row-level materialization, and it is what makes the warnings
    possible.
    """
    cols = resp_rel.columns
    lo, hi = FIO2_VALID_RANGE
    probe = duckdb.sql(f"""
        FROM resp_rel
        SELECT
            median_fio2: MEDIAN(fio2_set)
            , n_hosp: COUNT(DISTINCT {id_name}) FILTER (fio2_set IS NOT NULL)
            , n_rows: COUNT(*)
            , n_keys: COUNT(DISTINCT row({id_name}, recorded_dttm))
            , n_bad_as_is: COUNT(*) FILTER (NOT (fio2_set BETWEEN {lo} AND {hi}))
            , n_bad_scaled: COUNT(*) FILTER (NOT (fio2_set / 100.0 BETWEEN {lo} AND {hi}))
    """).fetchone()
    median_fio2, n_hosp, n_rows, n_keys, n_bad_as_is, n_bad_scaled = probe

    if median_fio2 is not None and median_fio2 > 1.0:
        logger.warning(
            "FiO2 UNIT SCALE: median fio2_set is %.2f (> 1.0), so fio2_set appears to be "
            "charted as a PERCENTAGE rather than a fraction. Dividing the whole column "
            "by 100 for %d hospitalization(s). Verify the site's units — left unscaled "
            "this would make every P/F ratio ~100x too small and score every patient 4.",
            median_fio2, n_hosp,
        )
        fio2_scaled, n_bad = 'fio2_set / 100.0', n_bad_scaled
    else:
        fio2_scaled, n_bad = 'fio2_set', n_bad_as_is
    if n_bad:
        logger.warning(
            "FiO2 RANGE: %d fio2_set value(s) fall outside [%.2f, %.2f] after unit "
            "handling and were set to NULL.", n_bad, lo, hi,
        )
    if n_rows and n_rows > n_keys:
        logger.info(
            "Collapsed %d same-timestamp respiratory_support row(s), worst values kept.",
            n_rows - n_keys,
        )

    # Settings collapse to their worst (highest) value; peep_set may not be loaded.
    worst_settings = ', '.join(
        f"MAX({c}) OVER g AS {c}" for c in ('fio2_set', 'lpm_set', 'peep_set') if c in cols
    )
    rank_case = 'CASE device_category ' + ' '.join(
        f"WHEN '{d}' THEN {i}" for i, d in enumerate(DEVICE_SUPPORT_ORDER)
    ) + f' ELSE {len(DEVICE_SUPPORT_ORDER)} END'
    mode_name_order = ', mode_name NULLS LAST' if 'mode_name' in cols else ''
    peep_set = 'peep_set' if 'peep_set' in cols else 'NULL::DOUBLE'

    return duckdb.sql(f"""
        WITH scaled AS (
            -- Guard 1: unit scale, then NULL anything impossible as an FiO2
            FROM resp_rel
            SELECT * REPLACE (
                CASE
                    WHEN {fio2_scaled} BETWEEN {lo} AND {hi} THEN {fio2_scaled}
                END AS fio2_set
            )
        ),
        deduped AS (
            -- Guard 2: one row per timestamp. Settings take their worst value across
            -- the group; the device (and its mode) comes from the most supportive row.
            FROM scaled
            SELECT * REPLACE ({worst_settings})
            WINDOW g AS (PARTITION BY {id_name}, recorded_dttm)
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY {id_name}, recorded_dttm
                ORDER BY {rank_case}, device_category NULLS LAST,
                         mode_category NULLS LAST{mode_name_order}
            ) = 1
        )
        -- Guard 3: a nasal cannula cannot deliver PEEP
        FROM deduped
        SELECT * REPLACE (
            CASE
                WHEN device_category = 'nasal_cannula' AND {peep_set} > 0 THEN NULL
                ELSE device_category
            END AS device_category
        )
    """)


# Maps resp_episode_boundary to the episode-id column it selects. All three columns
# are always emitted so the single-config path and the SA sweep
# share one code path; the config only chooses which one start/end is derived from.
EPISODE_ID_COLUMNS = {
    'none': '_ep_device_category',
    'device_category': '_ep_device_category',
    'mode_category': '_ep_mode_category',
    'mode_name': '_ep_mode_name',
}


def _build_resp_episodes(
    resp_rel: DuckDBPyRelation,
    cfg: SOFA2Config,
    *,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """Build device episodes and assign every row to the one containing it.

    An **episode** is a maximal interval over which the respiratory support
    configuration is treated as unchanged. It does two jobs downstream: bounding
    the FiO2 forward-fill, and supplying the device state at a gas (and hence
    ``is_advanced_support``) via an interval join.

    Construction:

    - Only rows with a **non-NULL** ``device_category`` take part. A row without a
      device carries no device information, so it cannot place you in an episode —
      but it may carry a real ``fio2_set``, so it is **retained** in the output and
      assigned to whichever episode contains its timestamp. Excluding such rows,
      rather than forward-filling the device onto them, means a setting row charted
      between two device rows cannot split an episode, and there is no device fill
      that could keep ``imv`` on a patient who was silently extubated.
    - A new episode begins on a change in the granularity column **or** when the gap
      since the previous participating row exceeds ``resp_episode_expiry_hours``
      (MIMIC's rule, ``ventilation.sql:208``). ``None`` disables expiry.
    - The three granularity ids are computed in **nested passes**: device, then mode
      category within each device episode, then mode name within each mode-category
      episode. A device change or an expiry gap therefore splits every level.
    - A **missing mode is unknown, never a change.** For the boundary check only, it
      takes the last known mode of its parent episode; under
      ``cfg.resp_missing_mode_fill = 'forward_backward'`` (default) it otherwise
      takes the next one, so rows charted before the first mode join that mode,
      while ``'forward'`` leaves them as their own episode. The mode columns
      themselves are not changed, and the device level is unaffected.
    - An episode's end is the next participating row's timestamp, or — when there is
      no successor, or the gap to it exceeds the expiry — its own last row **plus the
      expiry**, so the state holds until the silence has actually elapsed. Intervals
      are half-open ``[start, end)``, which keeps consecutive episodes from both
      claiming a row at their shared boundary. (MIMIC caps the end at the last row
      instead, but it also discards single-row episodes, so it never meets the
      degenerate interval this would create.)

    Episode construction is deliberately **window-agnostic**: ratios are computed on
    the raw timeline, so an episode beginning before a scoring window still covers
    rows inside it.

    Returns
    -------
    DuckDBPyRelation
        The input columns plus ``_ep_device_category``, ``_ep_mode_category``,
        ``_ep_mode_name``, and ``_ep_start_dttm`` / ``_ep_end_dttm`` for the
        granularity named by ``cfg.resp_episode_boundary``. A NULL-device row has an
        id only in the selected granularity's column (it is placed by that
        granularity's interval). Rows outside every episode get NULL for all of them.
    """
    expiry = cfg.resp_episode_expiry_hours
    # DuckDB's INTERVAL literal takes an integer, so hours become minutes —
    # the same conversion the pairing step already does for the expiry window.
    expiry_min = None if expiry is None else int(expiry * 60)
    selected = EPISODE_ID_COLUMNS[cfg.resp_episode_boundary]
    if cfg.resp_episode_boundary == 'mode_name' and 'mode_name' not in resp_rel.columns:
        logger.warning(
            "resp_episode_boundary='mode_name' but respiratory_support has no mode_name "
            "column; episodes will break on device_category and mode_category only."
        )

    # A missing mode is unknown, never a change. For the boundary check only, it
    # takes the last known mode of its PARENT episode (device episode for
    # mode_category, mode_category episode for mode_name), else — under
    # 'forward_backward' — the next one, so rows charted before the first mode join
    # it. Scoping the fill to the parent means a device change or an expiry gap
    # resets every mode level. The data columns themselves are never changed.
    backward = cfg.resp_missing_mode_fill == 'forward_backward'

    def known_mode(col: str, parent: str) -> str:
        part = f"PARTITION BY {id_name}, {parent} ORDER BY recorded_dttm"
        terms = [col, f"LAST_VALUE({col} IGNORE NULLS) OVER ("
                      f"{part} ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)"]
        if backward:
            terms.append(f"FIRST_VALUE({col} IGNORE NULLS) OVER ("
                         f"{part} ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING)")
        return f"COALESCE({', '.join(terms)})"

    def mode_changed(known_col: str, parent: str) -> str:
        # The first row of a parent episode always flags 1 here; harmless, because
        # that row already starts a new episode at the parent level.
        return (f"CASE WHEN {known_col} IS DISTINCT FROM LAG({known_col}) OVER ("
                f"PARTITION BY {id_name}, {parent} ORDER BY recorded_dttm) THEN 1 ELSE 0 END")

    # 'none' never breaks: not on a value change, not on a gap. The single episode
    # still ends resp_episode_expiry_hours after the last device row (end_cap).
    if cfg.resp_episode_boundary == 'none':
        dev_chg = '0'
        gap_chg = '0'
        mode_cat_known = mode_name_known = 'NULL::VARCHAR'
        mode_cat_chg = mode_name_chg = '0'
    else:
        dev_chg = ("CASE WHEN device_category IS DISTINCT FROM "
                   "LAG(device_category) OVER w THEN 1 ELSE 0 END")
        mode_cat_known = known_mode('mode_category', '_ep_device_category')
        mode_cat_chg = mode_changed('_mode_cat_known', '_ep_device_category')
        if 'mode_name' in resp_rel.columns:
            # mode_name is free text and never normalized, so a blank is missing too
            mode_name_known = known_mode("NULLIF(TRIM(mode_name), '')", '_ep_mode_category')
            mode_name_chg = mode_changed('_mode_name_known', '_ep_mode_category')
        else:
            mode_name_known, mode_name_chg = 'NULL::VARCHAR', '0'
        gap_chg = (
            "CASE WHEN LAG(recorded_dttm) OVER w IS NOT NULL "
            f"AND recorded_dttm - LAG(recorded_dttm) OVER w > INTERVAL {expiry_min} MINUTE "
            "THEN 1 ELSE 0 END"
        ) if expiry is not None else '0'

    end_cap = (
        "CASE WHEN _next_start_dttm IS NULL "
        f"OR _next_start_dttm - _ep_last_dttm > INTERVAL {expiry_min} MINUTE "
        f"THEN _ep_last_dttm + INTERVAL {expiry_min} MINUTE "
        "ELSE _next_start_dttm END"
    ) if expiry is not None else (
        # No expiry: the state holds until the next episode, or forever.
        "COALESCE(_next_start_dttm, TIMESTAMP '9999-12-31 23:59:59')"
    )

    # A participating row carries all three ids itself. A NULL-device row is placed
    # only by the interval join, which is built for the SELECTED granularity, so it
    # gets that granularity's id and NULL for the other two — never another
    # granularity's id under the wrong column name.
    ep_select = {
        col: (f"COALESCE(ri.{col}, iv._ep_id)" if col == selected else f"ri.{col}")
        for col in ('_ep_device_category', '_ep_mode_category', '_ep_mode_name')
    }

    return duckdb.sql(f"""
        WITH participating AS (
            -- Only device-bearing rows define episodes
            FROM resp_rel
            SELECT *
            WHERE device_category IS NOT NULL
        ),
        flagged AS (
            -- Device level: device change, expiry gap, first row
            FROM participating
            SELECT *
                , _dev_chg: {dev_chg}
                , _gap_chg: {gap_chg}
                , _first: CASE WHEN LAG(recorded_dttm) OVER w IS NULL THEN 1 ELSE 0 END
            WINDOW w AS (PARTITION BY {id_name} ORDER BY recorded_dttm)
        ),
        dev_numbered AS (
            FROM flagged
            SELECT *
                , _ep_device_category: SUM(GREATEST(_first, _dev_chg, _gap_chg)) OVER w
            WINDOW w AS (
                PARTITION BY {id_name} ORDER BY recorded_dttm
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            )
        ),
        mode_cat_known AS (
            -- The mode in effect within the device episode; a missing mode is unknown
            FROM dev_numbered
            SELECT *, _mode_cat_known: {mode_cat_known}
        ),
        mode_cat_flagged AS (
            FROM mode_cat_known
            SELECT *, _mode_cat_chg: {mode_cat_chg}
        ),
        mode_cat_numbered AS (
            -- Nests under device: every device-level flag also breaks this level
            FROM mode_cat_flagged
            SELECT *
                , _ep_mode_category: SUM(
                    GREATEST(_first, _dev_chg, _gap_chg, _mode_cat_chg)
                  ) OVER w
            WINDOW w AS (
                PARTITION BY {id_name} ORDER BY recorded_dttm
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            )
        ),
        mode_name_known AS (
            -- Same rule one level down, within the mode_category episode
            FROM mode_cat_numbered
            SELECT *, _mode_name_known: {mode_name_known}
        ),
        mode_name_flagged AS (
            FROM mode_name_known
            SELECT *, _mode_name_chg: {mode_name_chg}
        ),
        numbered AS (
            FROM mode_name_flagged
            SELECT *
                , _ep_mode_name: SUM(
                    GREATEST(_first, _dev_chg, _gap_chg, _mode_cat_chg, _mode_name_chg)
                  ) OVER w
            WINDOW w AS (
                PARTITION BY {id_name} ORDER BY recorded_dttm
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            )
        ),
        bounds AS (
            -- Per selected-granularity episode: its own span, and the next episode's start
            FROM numbered
            SELECT
                {id_name}
                , _ep_id: {selected}
                , _ep_start_dttm: MIN(recorded_dttm)
                , _ep_last_dttm: MAX(recorded_dttm)
            GROUP BY {id_name}, {selected}
        ),
        bounds_linked AS (
            FROM bounds
            SELECT *
                , _next_start_dttm: LEAD(_ep_start_dttm) OVER (
                    PARTITION BY {id_name} ORDER BY _ep_start_dttm
                  )
        ),
        intervals AS (
            -- Episode end: the next episode's start, capped when that gap exceeds expiry
            FROM bounds_linked
            SELECT {id_name}, _ep_id, _ep_start_dttm
                , _ep_end_dttm: {end_cap}
        ),
        row_ids AS (
            -- Carry the three ids back onto the participating rows
            FROM numbered
            SELECT {id_name}, recorded_dttm
                , _ep_device_category, _ep_mode_category, _ep_mode_name
        )
        -- Assign EVERY row (NULL-device included) to its containing episode
        FROM resp_rel r
        LEFT JOIN row_ids ri
            ON r.{id_name} = ri.{id_name} AND r.recorded_dttm = ri.recorded_dttm
        LEFT JOIN intervals iv
            ON r.{id_name} = iv.{id_name}
            AND r.recorded_dttm >= iv._ep_start_dttm
            AND r.recorded_dttm < iv._ep_end_dttm
        SELECT r.*
            , _ep_device_category: {ep_select['_ep_device_category']}
            , _ep_mode_category: {ep_select['_ep_mode_category']}
            , _ep_mode_name: {ep_select['_ep_mode_name']}
            , iv._ep_start_dttm
            , iv._ep_end_dttm
        -- Defensive: one output row per input row even if intervals ever overlap
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY r.{id_name}, r.recorded_dttm
            ORDER BY iv._ep_start_dttm DESC NULLS LAST
        ) = 1
    """)


# Nasal-cannula flow (L/min, rounded) -> FiO2: the conventional table, 0.24 at
# 1 L/min plus 0.04 per L/min. Outside 1-10 L/min there is no defensible estimate,
# so the value is NULL rather than a capped guess.
NC_LPM_TO_FIO2 = {1: 0.24, 2: 0.28, 3: 0.32, 4: 0.36, 5: 0.40,
                  6: 0.44, 7: 0.48, 8: 0.52, 9: 0.56, 10: 0.60}


def _build_fio2_timeline(
    resp_rel: DuckDBPyRelation,
    cfg: SOFA2Config,
    *,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """Impute FiO2 per row, then forward-fill it within episodes with its source time.

    Takes the output of :func:`_build_resp_episodes` and returns every row with two
    added columns:

    - ``fio2_imputed`` — the charted ``fio2_set`` when present; else 0.21 on a
      ``room_air`` row; else the :data:`NC_LPM_TO_FIO2` lookup on the row's own
      ``lpm_set`` when the device in effect is ``nasal_cannula`` (``lpm_set``
      rounded half-to-even, and NULL outside
      1-10 L/min or when ``lpm_set`` is NULL); else NULL. Then carried forward
      within the row's episode.

      "Device in effect" is the row's own device, or for a NULL-device row its
      episode's latest device: a flow setting charted without a device inside a
      nasal-cannula episode is nasal-cannula flow, and the row's own ``lpm_set``
      is real evidence. Room air is deliberately NOT inferred this way — an empty
      NULL-device row is not evidence and must not refresh the FiO2's age.
    - ``fio2_source_dttm`` — the ``recorded_dttm`` of the row the value was
      **charted or imputed on**, carried forward together with the value. The
      pairing expiry is measured from this, so a value filled across many rows
      is still judged by how old it actually is. It keeps the
      type of ``recorded_dttm``, so tz-aware input gives tz-aware output.

    The fill partitions on the episode column ``cfg.resp_episode_boundary``
    selects, so it never carries a setting across a device change or an expired
    episode. A row outside every episode is not filled: with no device state
    there is nothing to say the setting persisted. NULL-device rows inside an
    episode are filled, and their own charted FiO2 fills forward like any other.
    """
    ep_col = EPISODE_ID_COLUMNS[cfg.resp_episode_boundary]
    lpm_case = '\n'.join(
        f"                        WHEN {lpm} THEN {fio2}"
        for lpm, fio2 in NC_LPM_TO_FIO2.items()
    )

    return duckdb.sql(f"""
        WITH in_effect AS (
            -- The device in effect at each row: its own, else its episode's latest.
            -- Used only to read a flow setting charted without a device (below).
            FROM resp_rel
            SELECT *
                , _dev_in_effect: CASE
                    WHEN device_category IS NOT NULL THEN device_category
                    WHEN {ep_col} IS NOT NULL THEN LAST_VALUE(device_category IGNORE NULLS) OVER (
                        PARTITION BY {id_name}, {ep_col} ORDER BY recorded_dttm
                        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                    )
                  END
        ),
        charted AS (
            -- The FiO2 each row supplies on its own, before any fill
            FROM in_effect
            SELECT * EXCLUDE (_dev_in_effect)
                , _fio2_own: CASE
                    WHEN fio2_set IS NOT NULL THEN fio2_set
                    WHEN device_category = 'room_air' THEN 0.21
                    WHEN _dev_in_effect = 'nasal_cannula' THEN
                        CASE round_even(lpm_set, 0)
{lpm_case}
                        END
                  END
        ),
        sourced AS (
            FROM charted
            SELECT *
                , _fio2_own_dttm: CASE WHEN _fio2_own IS NOT NULL THEN recorded_dttm END
        )
        -- Value and source time use the same window and the same non-NULL rows, so
        -- LAST_VALUE picks the same source row for both: they cannot drift apart.
        FROM sourced
        SELECT * EXCLUDE (_fio2_own, _fio2_own_dttm)
            , fio2_imputed: CASE
                WHEN {ep_col} IS NULL THEN _fio2_own
                ELSE LAST_VALUE(_fio2_own IGNORE NULLS) OVER w
              END
            , fio2_source_dttm: CASE
                WHEN {ep_col} IS NULL THEN _fio2_own_dttm
                ELSE LAST_VALUE(_fio2_own_dttm IGNORE NULLS) OVER w
              END
        WINDOW w AS (
            PARTITION BY {id_name}, {ep_col} ORDER BY recorded_dttm
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )
    """)


# footnote g: the devices that unlock P/F and S/F scores 3-4. Canonical 3.0 slugs.
ADVANCED_SUPPORT_DEVICES = ('imv', 'nippv', 'cpap', 'hfnc')


def _score_resp_events(events_rel: DuckDBPyRelation) -> DuckDBPyRelation:
    """Score each event on its own ratio and its own support status.

    P/F and S/F have separate thresholds (footnote f); SpO2 is never converted
    to an estimated PaO2. Scores 3 and 4 require advanced support
    (footnote h), so a gas without it caps at 2.
    """
    return duckdb.sql("""
        FROM events_rel
        SELECT *
            , sofa2_resp: CASE
                WHEN ratio_type = 'pf' THEN CASE
                    WHEN ratio <= 75 AND is_advanced_support = 1 THEN 4
                    WHEN ratio <= 150 AND is_advanced_support = 1 THEN 3
                    WHEN ratio <= 225 THEN 2
                    WHEN ratio <= 300 THEN 1
                    ELSE 0
                  END
                WHEN ratio_type = 'sf' THEN CASE
                    WHEN ratio <= 120 AND is_advanced_support = 1 THEN 4
                    WHEN ratio <= 200 AND is_advanced_support = 1 THEN 3
                    WHEN ratio <= 250 THEN 2
                    WHEN ratio <= 300 THEN 1
                    ELSE 0
                  END
              END
    """)


def _resp_per_event(
    resp_rel: DuckDBPyRelation,
    labs_rel: DuckDBPyRelation,
    vitals_rel: DuckDBPyRelation,
    cfg: SOFA2Config,
    *,
    id_name: str = 'hospitalization_id',
    dev: bool = False,
) -> DuckDBPyRelation | tuple[DuckDBPyRelation, dict]:
    """Pair every blood gas and SpO2 with its FiO2 on the raw timeline.

    The reusable core of the respiratory subscore. It takes no scoring window:
    ratios are computed per measurement first, so the windowed subscore (and a
    later rolling or hourly path) only has to collect and score the events.

    Pairing rule:

    - **Anchored on the gas, backward only.** Each PaO2 (or SpO2 < 98%) takes the
      most recent FiO2 charted at or before it. A gas never pairs with a later
      FiO2, and a PaO2 is never carried forward.
    - **Bounded by** ``cfg.pf_sf_expiry_hours``, measured from the FiO2's
      original charting time (``fio2_source_dttm``), so a value forward-filled
      across many rows is judged by its real age.
    - **Episode scope** ``cfg.fio2_lookback_scope``: ``same_episode`` (default)
      accepts only an FiO2 from the episode active at the gas — or, for a gas
      outside every episode, an FiO2 that is outside every episode too — and a
      gas with none is left unpaired; ``unconstrained`` and ``same_episode_else_flagged``
      accept any. Because episodes are contiguous, the most recent candidate is
      always a same-episode one whenever one exists, so those two pick the same
      FiO2 and differ only in intent — ``fio2_cross_episode`` marks every pairing
      that crossed an episode boundary under either.

    **Support status is a separate lookup.** The
    ``device_category`` and ``is_advanced_support`` of an event describe the
    device active **at the gas** — the most recent device-bearing row at or
    before it, inside the gas's own episode — not the row that supplied the
    FiO2. Many rows record FiO2 without a device or a device without FiO2, so
    reading both facts off one row discards information and lets a stale FiO2
    carry a stale status with it. A gas outside every episode has no device
    state and is treated as not on advanced support.

    Same-timestamp duplicate gases collapse worst-wins (lowest value), so the
    output does not depend on row order.

    Returns
    -------
    DuckDBPyRelation
        One row per **paired** measurement: [id_name, event_dttm, ratio_type
        ('pf' | 'sf'), ratio, pao2, spo2, fio2_imputed, fio2_source_dttm,
        gap_seconds, device_category, is_advanced_support, fio2_cross_episode,
        sofa2_resp]. Each event is scored on its own ratio and support status.
        With ``dev=True``, ``(events, intermediates)``; ``pf_per_gas`` and
        ``sf_per_gas`` there keep unpaired measurements with a NULL ratio.
    """
    expiry_min = int(cfg.pf_sf_expiry_hours * 60)
    same_episode = cfg.fio2_lookback_scope == 'same_episode'
    advanced = ', '.join(f"'{d}'" for d in ADVANCED_SUPPORT_DEVICES)

    # Normalize, clean (one row per timestamp), THEN infer: neighbour inference
    # reads LAG/LEAD, which is only well defined once timestamps are unique.
    resp_normalized = _apply_resp_data_quality(
        _normalize_resp_categories(resp_rel), id_name=id_name)
    imv_inferred_from_mode = _infer_resp_devices(resp_normalized, id_name=id_name)
    resp_with_episodes = _build_resp_episodes(imv_inferred_from_mode, cfg, id_name=id_name)
    fio2_timeline = _build_fio2_timeline(resp_with_episodes, cfg, id_name=id_name)

    pao2_timeline = duckdb.sql(f"""
        -- One PaO2 per timestamp; same-time duplicates collapse worst-wins
        FROM labs_rel
        SELECT {id_name}, event_dttm: lab_collect_dttm, pao2: MIN(lab_value_numeric)
        WHERE lab_category = 'po2_arterial' AND lab_value_numeric IS NOT NULL
        GROUP BY {id_name}, lab_collect_dttm
    """)
    spo2_timeline = duckdb.sql(f"""
        -- SpO2 < 98% only (footnote f); same-time duplicates collapse worst-wins
        FROM vitals_rel
        SELECT {id_name}, event_dttm: recorded_dttm, spo2: MIN(vital_value)
        WHERE vital_category = 'spo2' AND vital_value IS NOT NULL AND vital_value < 98
        GROUP BY {id_name}, recorded_dttm
    """)

    episodes = duckdb.sql(f"""
        FROM fio2_timeline
        SELECT DISTINCT {id_name}, _ep_start_dttm, _ep_end_dttm
        WHERE _ep_start_dttm IS NOT NULL
    """)
    # Only the rows a value was charted or imputed on. Pairing on the filled rows
    # would give the same answer — the fill never leaves an episode and carries its
    # source time — so the smaller candidate set is used.
    fio2_charted = duckdb.sql(f"""
        FROM fio2_timeline
        SELECT {id_name}, fio2_imputed, fio2_source_dttm, _ep_start_dttm
        WHERE fio2_imputed IS NOT NULL AND fio2_source_dttm = recorded_dttm
    """)
    # Device-bearing rows, for the status lookup at each gas
    device_rows = duckdb.sql(f"""
        FROM fio2_timeline
        SELECT {id_name}, recorded_dttm, device_category, _ep_start_dttm
        WHERE device_category IS NOT NULL
    """)
    # IS NOT DISTINCT FROM: a gas outside every episode still pairs with an FiO2 that
    # is also outside every episode. A gas is dropped for lacking a ratio, never for
    # lacking an episode; it is then treated as not on advanced support.
    episode_pred = (
        "AND f._ep_start_dttm IS NOT DISTINCT FROM g._gas_ep_start_dttm"
        if same_episode else ""
    )

    # duckdb.sql resolves relation names from the CALLING frame's variables, and a
    # name used only inside the SQL string is not captured as a closure variable —
    # so the shared relations are passed in rather than read from the outer scope.
    def _pair(
        gas_rel: DuckDBPyRelation,
        episodes: DuckDBPyRelation,
        fio2_charted: DuckDBPyRelation,
        device_rows: DuckDBPyRelation,
        ratio_type: str,
        value_col: str,
    ) -> DuckDBPyRelation:
        pao2_sql = 'g.pao2' if value_col == 'pao2' else 'NULL::DOUBLE'
        spo2_sql = 'g.spo2' if value_col == 'spo2' else 'NULL::DOUBLE'
        return duckdb.sql(f"""
            WITH gas_in_ep AS (
                -- The episode active at the gas (half-open, as built)
                FROM gas_rel g
                LEFT JOIN episodes e
                    ON g.{id_name} = e.{id_name}
                    AND g.event_dttm >= e._ep_start_dttm
                    AND g.event_dttm < e._ep_end_dttm
                SELECT g.*, _gas_ep_start_dttm: e._ep_start_dttm
            ),
            gas_ep AS (
                -- Support status: the latest device at or before the gas, counted
                -- only inside the gas's own episode (a gas in no episode has none)
                FROM gas_in_ep g
                ASOF LEFT JOIN device_rows d
                    ON g.{id_name} = d.{id_name}
                    AND d.recorded_dttm <= g.event_dttm
                SELECT g.*
                    , _gas_device: CASE
                        WHEN d._ep_start_dttm = g._gas_ep_start_dttm THEN d.device_category
                      END
            )
            -- Backward-only search from the gas, bounded by the expiry
            FROM gas_ep g
            LEFT JOIN fio2_charted f
                ON g.{id_name} = f.{id_name}
                AND f.fio2_source_dttm <= g.event_dttm
                AND f.fio2_source_dttm >= g.event_dttm - INTERVAL {expiry_min} MINUTE
                {episode_pred}
            SELECT
                g.{id_name}
                , g.event_dttm
                , ratio_type: '{ratio_type}'
                , ratio: g.{value_col} / f.fio2_imputed
                , pao2: {pao2_sql}
                , spo2: {spo2_sql}
                , f.fio2_imputed
                , f.fio2_source_dttm
                , gap_seconds: epoch(g.event_dttm - f.fio2_source_dttm)
                , device_category: g._gas_device
                , is_advanced_support: CASE
                    WHEN f.fio2_imputed IS NULL THEN NULL
                    WHEN g._gas_device IN ({advanced}) THEN 1 ELSE 0
                  END
                , fio2_cross_episode: CASE
                    WHEN f.fio2_imputed IS NULL THEN NULL
                    WHEN f._ep_start_dttm IS NOT DISTINCT FROM g._gas_ep_start_dttm THEN 0
                    ELSE 1
                  END
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY g.{id_name}, g.event_dttm
                ORDER BY f.fio2_source_dttm DESC NULLS LAST
            ) = 1
        """)

    pf_per_gas = _pair(pao2_timeline, episodes, fio2_charted, device_rows, 'pf', 'pao2')
    sf_per_gas = _pair(spo2_timeline, episodes, fio2_charted, device_rows, 'sf', 'spo2')
    paired = duckdb.sql("""
        -- An event is a measurement that found an FiO2; unpaired gases are disregarded
        FROM pf_per_gas SELECT * WHERE ratio IS NOT NULL
        UNION ALL
        FROM sf_per_gas SELECT * WHERE ratio IS NOT NULL
    """)
    resp_per_event = _score_resp_events(paired)

    if dev:
        return resp_per_event, {
            'imv_inferred_from_mode': imv_inferred_from_mode,
            'resp_normalized': resp_normalized,
            'resp_with_episodes': resp_with_episodes,
            'fio2_timeline': fio2_timeline,
            'pao2_timeline': pao2_timeline,
            'spo2_timeline': spo2_timeline,
            'pf_per_gas': pf_per_gas,
            'sf_per_gas': sf_per_gas,
            'resp_per_event': resp_per_event,
        }
    return resp_per_event


def _resp_ecmo_flag(
    cohort_rel: DuckDBPyRelation,
    ecmo_rel: DuckDBPyRelation,
    *,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """Windows with any ECMO record (footnote i): [id_name, start_dttm, has_ecmo,
    ecmo_dttm_offset]."""
    return duckdb.sql(f"""
        FROM ecmo_rel t
        JOIN cohort_rel c ON
            t.{id_name} = c.{id_name}
            AND t.recorded_dttm >= c.start_dttm
            AND t.recorded_dttm <= c.end_dttm
        SELECT
            t.{id_name}
            , c.start_dttm
            , 1 AS has_ecmo
            , MIN(t.recorded_dttm) - c.start_dttm AS ecmo_dttm_offset
        WHERE t.mcs_group = 'ecmo'
            OR t.ecmo_configuration_category IS NOT NULL
        GROUP BY t.{id_name}, c.start_dttm
    """)


def _aggregate_resp_windows(
    cohort_rel: DuckDBPyRelation,
    events_rel: DuckDBPyRelation,
    ecmo_flag: DuckDBPyRelation,
    cfg: SOFA2Config,
    *,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation:
    """Attach scored events to windows and take the worst score per window.

    Attachment: a window takes its in-window events, plus, as fallback, the single
    most recent event of each ratio type in the ``resp_lookback_hours`` before
    ``start_dttm``. The lookback bounds the *gas* only — its FiO2 may be older, up to
    ``pf_sf_expiry_hours`` from the gas.

    Then, in order:

    1. **Evidence tiers** — in-window P/F > in-window S/F > pre-window P/F >
       pre-window S/F. A window keeps only the events of the best tier it holds, so
       a pre-window event counts only when the window has no event of its own, and
       footnote f (P/F before S/F) applies within each. This must happen before
       step 2, or a lower tier's score could out-rank the evidence above it.
    2. **Worst score** — the window takes the event with the highest
       ``sofa2_resp``. Its reporting columns all come from that one event, ties
       broken by the worst ratio, then the latest event, so the
       printed ratio is always the one that produced the score.
    3. **ECMO** overrides the score to 4 afterwards, whether or not any gas
       paired (footnote i).

    Returns one row per cohort window: [id_name, start_dttm, pf_ratio, sf_ratio,
    has_advanced_support, device_category, pao2_at_worst, pao2_dttm_offset,
    spo2_at_worst, spo2_dttm_offset, fio2_at_worst, fio2_dttm_offset,
    pf_sf_dttm_offset, fio2_cross_episode, has_ecmo, ecmo_dttm_offset,
    sofa2_resp]. ``fio2_dttm_offset`` is measured from the FiO2's charting time,
    so ``pf_sf_dttm_offset`` is the real gas-to-FiO2 gap.
    """
    lookback_min = int(cfg.resp_lookback_hours * 60)
    ev_cols = ('ratio_type, ratio, pao2, spo2, fio2_imputed, fio2_source_dttm, '
               'event_dttm, device_category, is_advanced_support, fio2_cross_episode, '
               'sofa2_resp')
    ev_cols_e = ', '.join(f'e.{c.strip()}' for c in ev_cols.split(','))

    return duckdb.sql(f"""
        WITH in_window AS (
            FROM cohort_rel c
            JOIN events_rel e
                ON c.{id_name} = e.{id_name}
                AND e.event_dttm >= c.start_dttm
                AND e.event_dttm <= c.end_dttm
            SELECT c.{id_name}, c.start_dttm, {ev_cols_e}
                , _tier: CASE WHEN e.ratio_type = 'pf' THEN 1 ELSE 2 END
        ),
        pre_window AS (
            -- The most recent event of each type in the lookback before the window
            FROM cohort_rel c
            JOIN events_rel e
                ON c.{id_name} = e.{id_name}
                AND e.event_dttm < c.start_dttm
                AND e.event_dttm >= c.start_dttm - INTERVAL {lookback_min} MINUTE
            SELECT c.{id_name}, c.start_dttm, {ev_cols_e}
                , _tier: CASE WHEN e.ratio_type = 'pf' THEN 3 ELSE 4 END
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY c.{id_name}, c.start_dttm, e.ratio_type
                ORDER BY e.event_dttm DESC
            ) = 1
        ),
        attached AS (
            FROM in_window SELECT *
            UNION ALL
            FROM pre_window SELECT *
        ),
        best_tier AS (
            -- in-window P/F > in-window S/F > pre-window P/F > pre-window S/F:
            -- a window keeps only the events of the best tier it holds
            FROM attached
            SELECT *
            QUALIFY _tier = MIN(_tier) OVER (PARTITION BY {id_name}, start_dttm)
        ),
        winner AS (
            -- The worst score decides; ties go to the worst ratio, then the latest
            FROM best_tier
            SELECT *
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY {id_name}, start_dttm
                ORDER BY sofa2_resp DESC, ratio ASC, event_dttm DESC
            ) = 1
        )
        FROM cohort_rel c
        LEFT JOIN winner w USING ({id_name}, start_dttm)
        LEFT JOIN ecmo_flag x USING ({id_name}, start_dttm)
        SELECT
            c.{id_name}
            , c.start_dttm
            , pf_ratio: CASE WHEN w.ratio_type = 'pf' THEN w.ratio END
            , sf_ratio: CASE WHEN w.ratio_type = 'sf' THEN w.ratio END
            , has_advanced_support: w.is_advanced_support
            , w.device_category
            , pao2_at_worst: w.pao2
            , pao2_dttm_offset: CASE WHEN w.ratio_type = 'pf' THEN w.event_dttm - c.start_dttm END
            , spo2_at_worst: w.spo2
            , spo2_dttm_offset: CASE WHEN w.ratio_type = 'sf' THEN w.event_dttm - c.start_dttm END
            , fio2_at_worst: w.fio2_imputed
            , fio2_dttm_offset: w.fio2_source_dttm - c.start_dttm
            , pf_sf_dttm_offset: w.event_dttm - w.fio2_source_dttm
            , w.fio2_cross_episode
            , has_ecmo: COALESCE(x.has_ecmo, 0)
            , x.ecmo_dttm_offset
            -- ECMO after the MAX, independent of whether any gas paired
            , sofa2_resp: CASE WHEN COALESCE(x.has_ecmo, 0) = 1 THEN 4 ELSE w.sofa2_resp END
    """)



def _calculate_resp_subscore(
    cohort_rel: DuckDBPyRelation,
    resp_rel: DuckDBPyRelation,
    labs_rel: DuckDBPyRelation,
    vitals_rel: DuckDBPyRelation,
    ecmo_rel: DuckDBPyRelation,
    cfg: SOFA2Config,
    *,
    dev: bool = False,
    id_name: str = 'hospitalization_id',
) -> DuckDBPyRelation | tuple[DuckDBPyRelation, dict]:
    """
    Calculate the SOFA-2 respiratory subscore per cohort window.

    Ratios are computed per measurement on the raw timeline, scored one by one,
    and only then aggregated per window:

    1. :func:`_resp_per_event` normalizes device and mode categories, applies the
       data-quality guards, builds respiratory episodes, imputes and forward-fills
       FiO2 with its charting time, then pairs each PaO2 (and each SpO2 < 98%)
       with the most recent FiO2 at or before it — within ``pf_sf_expiry_hours``
       and, under the default ``fio2_lookback_scope``, within the same episode —
       and scores each pairing with the support status active at the gas.
    2. :func:`_aggregate_resp_windows` attaches events to windows (falling back to
       the most recent pre-window event of a type within ``resp_lookback_hours``),
       applies footnote-f P/F-over-S/F precedence, takes the worst score, and
       applies the ECMO override.

    Parameters
    ----------
    cohort_rel : DuckDBPyRelation
        Cohort with columns [id_name, start_dttm, end_dttm]
    resp_rel : DuckDBPyRelation
        Respiratory support table (CLIF respiratory_support). Uses
        recorded_dttm, device_category, mode_category, fio2_set, lpm_set, and
        peep_set / mode_name when present.
    labs_rel : DuckDBPyRelation
        Labs table (CLIF labs) - for PaO2
    vitals_rel : DuckDBPyRelation
        Vitals table (CLIF vitals) - for SpO2
    ecmo_rel : DuckDBPyRelation
        ECMO/MCS table (CLIF ecmo_mcs)
    cfg : SOFA2Config
        Uses resp_lookback_hours, pf_sf_expiry_hours, resp_episode_boundary,
        resp_episode_expiry_hours and fio2_lookback_scope.
    dev : bool, default False
        If True, return (result, intermediates_dict) for debugging
    id_name : str
        Identity column name. Default 'hospitalization_id'.

    Returns
    -------
    DuckDBPyRelation
        Columns: [id_name, start_dttm, pf_ratio, sf_ratio, has_advanced_support,
                  device_category, pao2_at_worst, pao2_dttm_offset, spo2_at_worst,
                  spo2_dttm_offset, fio2_at_worst, fio2_dttm_offset, pf_sf_dttm_offset,
                  fio2_cross_episode, has_ecmo, ecmo_dttm_offset, sofa2_resp]
        All reporting columns describe the single event that decided the score.
        pf_ratio and sf_ratio are mutually exclusive (one will be NULL).
        ``device_category`` is the canonical CLIF 3.0 slug. Offsets are intervals
        from start_dttm (negative = pre-window); ``fio2_dttm_offset`` is the FiO2's
        charting time, so ``pf_sf_dttm_offset`` is the real gas-to-FiO2 gap.
    """
    labs_rel = _blood_labs(labs_rel)  # SOFA-2 scores blood samples only
    logger.info("Calculating respiratory subscore...")
    logger.info(
        "resp_lookback_hours=%s, pf_sf_expiry_hours=%s, resp_episode_boundary=%s, "
        "resp_episode_expiry_hours=%s, fio2_lookback_scope=%s",
        cfg.resp_lookback_hours, cfg.pf_sf_expiry_hours, cfg.resp_episode_boundary,
        cfg.resp_episode_expiry_hours, cfg.fio2_lookback_scope,
    )

    # Only the cohort's identities are needed. No time bound: an episode can begin
    # long before a window, so each identity's whole resp history is kept.
    cohort_ids = duckdb.sql(f"FROM cohort_rel SELECT DISTINCT {id_name}")
    resp_rel = duckdb.sql(f"FROM resp_rel SEMI JOIN cohort_ids USING ({id_name}) SELECT *")
    labs_rel = duckdb.sql(f"FROM labs_rel SEMI JOIN cohort_ids USING ({id_name}) SELECT *")
    vitals_rel = duckdb.sql(f"FROM vitals_rel SEMI JOIN cohort_ids USING ({id_name}) SELECT *")

    logger.info("Pairing each gas with its FiO2 and scoring it...")
    core = _resp_per_event(resp_rel, labs_rel, vitals_rel, cfg, id_name=id_name, dev=dev)
    events, core_intermediates = core if dev else (core, None)

    logger.info("Attaching scored events to windows (worst score, ECMO override)...")
    ecmo_flag = _resp_ecmo_flag(cohort_rel, ecmo_rel, id_name=id_name)
    resp_score = _aggregate_resp_windows(cohort_rel, events, ecmo_flag, cfg, id_name=id_name)

    logger.info("Respiratory subscore complete")

    if dev:
        return resp_score, {
            **core_intermediates,
            # retained name: the forward-filled FiO2 is now the FiO2 timeline
            'fio2_ffilled': core_intermediates['fio2_timeline'],
            'ecmo_flag': ecmo_flag,
        }
    return resp_score
