"""Per-gas scoring and window aggregation.

Each paired measurement is scored on its own, with its own support status; a
window takes the MAX score over the events attached to it. Evidence tiers apply
at the window, before the MAX: in-window P/F > in-window S/F > pre-window P/F >
pre-window S/F, and a window keeps only its best tier. ECMO overrides to 4 after the MAX, whether or not any gas paired — so
an ECMO window with no gas events must still score 4.

Clock times are hours after 2024-01-01 00:00.
"""
from datetime import timedelta

import duckdb
import pytest

from clifpy.utils.sofa2._resp import (
    _aggregate_resp_windows,
    _calculate_resp_subscore,
    _resp_ecmo_flag,
    _resp_per_event,
    _score_resp_events,
)
from clifpy.utils.sofa2._utils import SOFA2Config
from test_resp_per_event import BASE, INTUBATION_GAS, INTUBATION_RESP, _labs, _resp, _t, _vitals

WINDOW_COLS = ['hospitalization_id', 'start_dttm', 'pf_ratio', 'sf_ratio',
               'has_advanced_support', 'device_category', 'pao2_at_worst',
               'pao2_dttm_offset', 'spo2_at_worst', 'spo2_dttm_offset', 'fio2_at_worst',
               'fio2_dttm_offset', 'pf_sf_dttm_offset', 'fio2_cross_episode', 'has_ecmo',
               'ecmo_dttm_offset', 'sofa2_resp']


def _cohort(windows):
    values = ', '.join("('H1', %s, %s)" % (_t(s), _t(e)) for s, e in windows)
    return duckdb.sql("SELECT * FROM (VALUES %s) t(hospitalization_id, start_dttm, end_dttm)"
                      % values)


def _ecmo(hours):
    if not hours:
        return duckdb.sql(
            "SELECT 'H1' AS hospitalization_id, %s AS recorded_dttm, 'ecmo' AS mcs_group, "
            "'vv' AS ecmo_configuration_category WHERE FALSE" % BASE)
    values = ', '.join("('H1', %s, 'ecmo', 'vv')" % _t(h) for h in hours)
    return duckdb.sql("SELECT * FROM (VALUES %s) t(hospitalization_id, recorded_dttm, "
                      "mcs_group, ecmo_configuration_category)" % values)


def _run(resp, labs=(), vitals=(), ecmo=(), windows=((0, 24),), **cfg_kw):
    cfg = SOFA2Config(**cfg_kw)
    events = _resp_per_event(_resp(resp), _labs(list(labs)), _vitals(list(vitals)), cfg,
                             id_name='hospitalization_id')
    cohort = _cohort(windows)
    flag = _resp_ecmo_flag(cohort, _ecmo(list(ecmo)), id_name='hospitalization_id')
    return _aggregate_resp_windows(cohort, events, flag, cfg, id_name='hospitalization_id')


def _windows(*args, **kw):
    out = _run(*args, **kw)
    return [dict(zip(out.columns, r)) for r in
            duckdb.sql("FROM out SELECT * ORDER BY start_dttm").fetchall()]


def _one(*args, **kw):
    got = _windows(*args, **kw)
    assert len(got) == 1
    return got[0]


# Intubation, with a gas low enough that support status matters under SOFA-2:
# P/F 55 / 0.40 = 137.5 sits in the <=150 band, so it scores 3 WITH support, 2 without.
# (A P/F of 175 would score 2 either way: SOFA-2's band for 3 is <=150, not SOFA-1's <200.)
INTUBATION_GAS_LOW = [(11.5, 55.0)]

# An unvented gas with the lower ratio and a vented gas with a higher one
MIXED_SUPPORT_RESP = [(1, 'face_mask', 1.0), (5, 'imv', 0.5)]
MIXED_SUPPORT_GAS = [(1.5, 68.0), (5.5, 60.0)]          # P/F 68 unvented, P/F 120 vented


def test_output_schema():
    assert _run([(0, 'imv', 0.5)], labs=[(1, 100.0)]).columns == WINDOW_COLS


def test_one_row_per_cohort_window():
    got = _windows([(0, 'imv', 0.5)], labs=[(1, 100.0)], windows=[(0, 24), (24, 48)])
    assert len(got) == 2


# --- per-event scoring -------------------------------------------------------
@pytest.mark.parametrize('ratio_type, ratio, adv, score', [
    ('pf', 75.0, 1, 4), ('pf', 76.0, 1, 3), ('pf', 150.0, 1, 3), ('pf', 151.0, 1, 2),
    ('pf', 75.0, 0, 2), ('pf', 225.0, 0, 2), ('pf', 300.0, 0, 1), ('pf', 301.0, 0, 0),
    ('sf', 120.0, 1, 4), ('sf', 121.0, 1, 3), ('sf', 200.0, 1, 3), ('sf', 201.0, 1, 2),
    ('sf', 120.0, 0, 2), ('sf', 250.0, 0, 2), ('sf', 300.0, 0, 1), ('sf', 301.0, 0, 0),
])
def test_event_thresholds(ratio_type, ratio, adv, score):
    ev = duckdb.sql("SELECT '%s' AS ratio_type, %r::DOUBLE AS ratio, %d AS is_advanced_support"
                    % (ratio_type, ratio, adv))
    scored = _score_resp_events(ev)
    assert duckdb.sql("FROM scored SELECT sofa2_resp").fetchone()[0] == score


def test_core_emits_self_consistent_scores():
    """Core reusability check: the core alone carries a score per event."""
    ev = _resp_per_event(_resp(MIXED_SUPPORT_RESP), _labs(MIXED_SUPPORT_GAS), _vitals([]), SOFA2Config(),
                         id_name='hospitalization_id')
    got = duckdb.sql("FROM ev SELECT ratio, sofa2_resp ORDER BY event_dttm").fetchall()
    assert [(round(r, 1), s) for r, s in got] == [(68.0, 2), (120.0, 3)]


# --- score each gas, then aggregate --------------------------------------------
def test_unvented_low_pf_does_not_suppress_vented_score():
    assert _one(MIXED_SUPPORT_RESP, labs=MIXED_SUPPORT_GAS)['sofa2_resp'] == 3


def test_single_vented_worst_pf_scores_4():
    assert _one([(0, 'imv', 0.8)], labs=[(1, 54.0)])['sofa2_resp'] == 4


def test_non_advanced_support_caps_at_score_2():
    assert _one([(0, 'face_mask', 1.0)], labs=[(1, 50.0)])['sofa2_resp'] == 2


def test_stale_value_with_correct_status_scores_3_under_unconstrained():
    """Stale NC value, correct IMV status — MIMIC's behaviour. Truth is 55/1.00 -> 4;
    reading the status off the NC row as well would give 2."""
    w = _one(INTUBATION_RESP, labs=INTUBATION_GAS_LOW, fio2_lookback_scope='unconstrained')
    assert w['sofa2_resp'] == 3
    assert w['fio2_cross_episode'] == 1


# --- reporting columns come from the score-winning event -----------------------
def test_reporting_columns_from_score_winning_event():
    w = _one(MIXED_SUPPORT_RESP, labs=MIXED_SUPPORT_GAS)
    assert w['pf_ratio'] == pytest.approx(120.0)
    assert w['has_advanced_support'] == 1
    assert w['device_category'] == 'imv'
    assert w['pao2_at_worst'] == pytest.approx(60.0)
    assert w['fio2_at_worst'] == pytest.approx(0.5)


def test_tie_broken_by_worst_ratio():
    w = _one([(0, 'imv', 0.5)], labs=[(1, 100.0), (2, 90.0)])   # 200 and 180, both 2
    assert w['pf_ratio'] == pytest.approx(180.0)


def test_tie_broken_by_latest_when_ratio_equal():
    w = _one([(0, 'imv', 0.5)], labs=[(1, 100.0), (3, 100.0)])
    assert w['pao2_dttm_offset'] == timedelta(hours=3)


def test_offsets_measured_from_fio2_source():
    """The FiO2 offset is its charting time, so the P/F gap is the real one."""
    w = _one([(1, 'imv', 0.5), (2, 'imv', None)], labs=[(3, 100.0)])
    assert w['fio2_dttm_offset'] == timedelta(hours=1)
    assert w['pf_sf_dttm_offset'] == timedelta(hours=2)


# --- footnote f: P/F precedence at the window -----------------------------------
def test_sf_event_does_not_outrank_pf_event_in_window():
    w = _one([(0, 'imv', 0.5)], labs=[(1, 140.0)], vitals=[(2, 75.0)])   # P/F 280, S/F 150
    assert w['sofa2_resp'] == 1
    assert w['sf_ratio'] is None


def test_sf_used_when_no_pf_event():
    w = _one([(0, 'imv', 0.5)], vitals=[(2, 75.0)])
    assert w['sofa2_resp'] == 3
    assert w['sf_ratio'] == pytest.approx(150.0) and w['pf_ratio'] is None


# --- ECMO ----------------------------------------------------------------------
def test_ecmo_window_with_no_gas_events_scores_4():
    w = _one([], ecmo=[5])
    assert w['sofa2_resp'] == 4
    assert w['has_ecmo'] == 1
    assert w['pf_ratio'] is None and w['sf_ratio'] is None


def test_ecmo_overrides_lower_gas_score():
    w = _one([(0, 'imv', 0.5)], labs=[(1, 140.0)], ecmo=[5])
    assert w['sofa2_resp'] == 4
    assert w['pf_ratio'] == pytest.approx(280.0)


def test_no_ecmo_flag_is_zero():
    assert _one([(0, 'imv', 0.5)], labs=[(1, 140.0)])['has_ecmo'] == 0


# --- window attachment -----------------------------------------------------------
PRE = [(7, 'imv', 0.8), (11, 'imv', 0.5)]      # pre-window gas pairs with the 07:00 row


def test_prewindow_gas_used_only_when_window_has_no_event():
    # Pre-window gas at 08:00 (P/F 70, vented -> 4); in-window gas at 12:00 (P/F 280 -> 1)
    w = _one(PRE, labs=[(8, 56.0), (12, 140.0)], windows=[(10, 34)])
    assert w['sofa2_resp'] == 1, 'pre-window gas counted despite an in-window gas'
    w = _one(PRE, labs=[(8, 56.0)], windows=[(10, 34)])
    assert w['sofa2_resp'] == 4, 'pre-window fallback did not fire'
    assert w['pao2_dttm_offset'] == timedelta(hours=-2)


# --- evidence tiers: in-window P/F > in-window S/F > pre-window P/F > pre-window S/F
def test_inwindow_sf_outranks_prewindow_pf():
    """The window's own S/F beats a P/F from before it: the patient may have changed
    in between (e.g. extubated in-window)."""
    # Pre-window P/F at 08:00: 56 / 0.8 = 70, vented -> 4.
    # In-window S/F at 12:00: 97 / 0.5 = 194, vented -> 3.
    w = _one(PRE, labs=[(8, 56.0)], vitals=[(12, 97.0)], windows=[(10, 34)])
    assert w['sofa2_resp'] == 3, 'pre-window P/F out-ranked the in-window S/F'
    assert w['sf_ratio'] == pytest.approx(194.0) and w['pf_ratio'] is None


def test_prewindow_pf_outranks_prewindow_sf():
    # No in-window event. Pre-window P/F 70 (-> 4) and S/F 97 / 0.8 = 121.25 (-> 3).
    w = _one(PRE, labs=[(8, 56.0)], vitals=[(9, 97.0)], windows=[(10, 34)])
    assert w['sofa2_resp'] == 4
    assert w['pf_ratio'] == pytest.approx(70.0) and w['sf_ratio'] is None


def test_prewindow_sf_used_when_window_has_nothing_else():
    w = _one(PRE, vitals=[(9, 97.0)], windows=[(10, 34)])
    assert w['sofa2_resp'] == 3
    assert w['sf_ratio'] == pytest.approx(121.25)


def test_prewindow_fallback_bounded_by_lookback():
    w = _one([(2, 'imv', 0.8)], labs=[(3, 56.0)], windows=[(10, 34)])   # 7h before start
    assert w['sofa2_resp'] is None


def test_prewindow_fallback_takes_most_recent_event_only():
    w = _one([(5, 'imv', 0.8)], labs=[(6, 56.0), (8, 200.0)], windows=[(10, 34)])
    assert w['sofa2_resp'] == 1, 'fallback should be the single most recent event'


def test_lookback_bounds_gases_not_fio2():
    """The lookback bounds the gas: it is 1h before the window; its FiO2 is 10h before."""
    w = _one([(0, 'imv', 0.8)], labs=[(9, 56.0)], windows=[(10, 34)], pf_sf_expiry_hours=12)
    assert w['sofa2_resp'] == 4


def test_unpairable_gas_does_not_drop_the_window():
    """The 11:30 gas has no same-episode FiO2 and is disregarded;
    the window still scores from the 13:00 gas."""
    w = _one(INTUBATION_RESP, labs=INTUBATION_GAS + [(13, 80.0)])
    assert w['sofa2_resp'] == 3          # P/F 80 on 1.00 with IMV: <=150 + support
    assert w['pao2_at_worst'] == pytest.approx(80.0)


def test_window_null_only_when_no_gas_pairs():
    w = _one(INTUBATION_RESP, labs=INTUBATION_GAS)
    assert w['sofa2_resp'] is None


def test_window_cross_episode_flag_follows_score_deciding_gas():
    """Flag the window only if the score-DECIDING gas crossed an episode."""
    resp = INTUBATION_RESP
    # 11:30 crosses (P/F 137.5 -> 3); 13:00 same-episode, P/F 60 on 1.00 -> 4 decides
    w = _one(resp, labs=INTUBATION_GAS_LOW + [(13, 60.0)], fio2_lookback_scope='unconstrained')
    assert w['sofa2_resp'] == 4 and w['fio2_cross_episode'] == 0
    # 13:00 now P/F 280 -> 1; the crossing 11:30 gas decides
    w = _one(resp, labs=INTUBATION_GAS_LOW + [(13, 280.0)], fio2_lookback_scope='unconstrained')
    assert w['sofa2_resp'] == 3 and w['fio2_cross_episode'] == 1


def test_fio2_on_row_without_mode_pairs_under_mode_category():
    """The only FiO2 sits on a row with no mode, between two acvc rows on one
    ventilator. A missing mode is not a mode change, so the gas still pairs."""
    resp = [(0, 'imv', None, 'acvc'), (1, 'imv', 0.8, None), (2, 'imv', None, 'acvc')]
    w = _one(resp, labs=[(3, 56.0)], resp_episode_boundary='mode_category')
    assert w['sofa2_resp'] == 4, 'P/F 56 / 0.8 = 70 on IMV must score 4'


def test_subscore_keeps_episode_begun_long_before_the_window():
    """The device was charted only at 00:00; the window opens at 10:00. Its episode
    still supplies IMV status for the 11:30 gas, so the subscore must not trim the
    resp history to the window (or to the lookback before it)."""
    cfg = SOFA2Config()
    resp = _resp([(0, 'imv', None), (9, None, 0.4), (11, None, 0.4)])
    out = _calculate_resp_subscore(_cohort([(10, 34)]), resp, _labs([(11.5, 50.0)]),
                                   _vitals([]), _ecmo([]), cfg, id_name='hospitalization_id')
    row = duckdb.sql("FROM out SELECT sofa2_resp, has_advanced_support").fetchone()
    assert row == (3, 1), 'P/F 125 on IMV must score 3'
