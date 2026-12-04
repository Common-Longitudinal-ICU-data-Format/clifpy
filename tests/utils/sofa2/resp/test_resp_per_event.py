"""Per-gas pairing core, ``_resp_per_event``.

One row per blood gas (P/F) or SpO2 (S/F), paired on the raw timeline with the
most recent FiO2 at or before it:
anchored on the gas, backward only, bounded by ``pf_sf_expiry_hours`` measured
from the FiO2's original charting time, and confined to the gas's own episode
under the default ``same_episode`` scope. No window argument: the core is
window-agnostic so the windowed, rolling and hourly paths can all consume it.

Clock times below are hours after 2024-01-01 00:00, so 3 means 03:00.
"""
import duckdb
import pytest

from clifpy.utils.sofa2._resp import _resp_per_event
from clifpy.utils.sofa2._utils import SOFA2Config

RESP_COLS = ['hospitalization_id', 'recorded_dttm', 'device_category',
             'mode_category', 'fio2_set', 'lpm_set', 'peep_set']
BASE = "TIMESTAMP '2024-01-01 00:00:00'"
EVENT_COLS = ['hospitalization_id', 'event_dttm', 'ratio_type', 'ratio', 'pao2',
              'spo2', 'fio2_imputed', 'fio2_source_dttm', 'gap_seconds',
              'device_category', 'is_advanced_support', 'fio2_cross_episode', 'sofa2_resp']


def _t(h):
    return "%s + INTERVAL '%d minutes'" % (BASE, int(round(h * 60)))


def _resp(rows):
    """rows: (hour, device, fio2[, mode_category])."""
    if not rows:
        return duckdb.sql(
            "SELECT 'H1' AS hospitalization_id, %s AS recorded_dttm, "
            "NULL::VARCHAR AS device_category, NULL::VARCHAR AS mode_category, "
            "NULL::DOUBLE AS fio2_set, NULL::DOUBLE AS lpm_set, NULL::DOUBLE AS peep_set "
            "WHERE FALSE" % BASE)
    values = ',\n'.join(
        "('H1', %s, %s, %s, %s, NULL::DOUBLE, NULL::DOUBLE)" % (
            _t(r[0]),
            'NULL::VARCHAR' if r[1] is None else "'%s'" % r[1],
            'NULL::VARCHAR' if len(r) < 4 or r[3] is None else "'%s'" % r[3],
            'NULL::DOUBLE' if r[2] is None else '%r::DOUBLE' % r[2],
        )
        for r in rows
    )
    return duckdb.sql("SELECT * FROM (VALUES %s) t(%s)" % (values, ', '.join(RESP_COLS)))


def _labs(rows):
    """rows: (hour, pao2)."""
    if not rows:
        return duckdb.sql(
            "SELECT 'H1' AS hospitalization_id, %s AS lab_collect_dttm, "
            "'po2_arterial' AS lab_category, 1.0::DOUBLE AS lab_value_numeric "
            "WHERE FALSE" % BASE)
    values = ', '.join("('H1', %s, 'po2_arterial', %r::DOUBLE)" % (_t(h), v) for h, v in rows)
    return duckdb.sql(
        "SELECT * FROM (VALUES %s) t(hospitalization_id, lab_collect_dttm, "
        "lab_category, lab_value_numeric)" % values)


def _vitals(rows):
    """rows: (hour, spo2)."""
    if not rows:
        return duckdb.sql(
            "SELECT 'H1' AS hospitalization_id, %s AS recorded_dttm, "
            "'spo2' AS vital_category, 1.0::DOUBLE AS vital_value WHERE FALSE" % BASE)
    values = ', '.join("('H1', %s, 'spo2', %r::DOUBLE)" % (_t(h), v) for h, v in rows)
    return duckdb.sql(
        "SELECT * FROM (VALUES %s) t(hospitalization_id, recorded_dttm, "
        "vital_category, vital_value)" % values)


def _events(resp, labs=(), vitals=(), **cfg_kw):
    out = _resp_per_event(_resp(resp), _labs(list(labs)), _vitals(list(vitals)),
                          SOFA2Config(**cfg_kw), id_name='hospitalization_id')
    cols = ', '.join(EVENT_COLS[1:])
    return [dict(zip(EVENT_COLS[1:], r)) for r in
            duckdb.sql("FROM out SELECT %s ORDER BY event_dttm, ratio_type" % cols).fetchall()]


def _hour(h):
    return duckdb.sql("SELECT %s" % _t(h)).fetchone()[0]


# Intubation: NC at 0.40, intubated 11:00 with no FiO2 yet, gas at 11:30
INTUBATION_RESP = [(8, 'nasal_cannula', 0.40), (11, 'imv', None), (12, 'imv', 1.00)]
INTUBATION_GAS = [(11.5, 70.0)]


def test_output_schema():
    out = _resp_per_event(_resp([(0, 'imv', 0.5)]), _labs([(1, 100.0)]), _vitals([]),
                          SOFA2Config(), id_name='hospitalization_id')
    assert out.columns == EVENT_COLS


# --- an earlier FiO2 is used even when a later one exists ---------------------
def test_prewindow_fio2_used_when_later_inwindow_fio2_exists():
    got = _events([(3, 'imv', 0.80), (9, 'imv', 0.80)], labs=[(5, 60.0)])
    assert len(got) == 1
    assert got[0]['ratio'] == pytest.approx(75.0)
    assert got[0]['fio2_source_dttm'] == _hour(3)


def test_gas_not_paired_with_later_fio2():
    assert _events([(9, 'imv', 0.80)], labs=[(5, 60.0)]) == []


# --- the search is anchored on the gas, not a window start --------------------
def test_pairing_anchored_on_gas_not_window_start():
    got = _events([(1.5, 'imv', 0.80), (7.75, 'imv', 0.80)], labs=[(2, 60.0)])
    assert got[0]['fio2_source_dttm'] == _hour(1.5)
    assert got[0]['ratio'] == pytest.approx(75.0)
    assert got[0]['gap_seconds'] == pytest.approx(1800)


# --- episode scope -------------------------------------------------------------
def test_fio2_not_taken_from_another_episode_under_same_episode():
    assert _events(INTUBATION_RESP, labs=INTUBATION_GAS) == [], \
        'IMV-era gas paired with the nasal-cannula FiO2'


def test_fio2_taken_within_same_episode():
    got = _events([(8, 'nasal_cannula', 0.40), (11, 'imv', 1.00)], labs=INTUBATION_GAS)
    assert got[0]['ratio'] == pytest.approx(70.0)
    assert got[0]['fio2_cross_episode'] == 0


def test_unconstrained_scope_allows_cross_episode_fio2():
    got = _events(INTUBATION_RESP, labs=INTUBATION_GAS, fio2_lookback_scope='unconstrained')
    assert got[0]['ratio'] == pytest.approx(175.0)
    assert got[0]['fio2_cross_episode'] == 1


def test_else_flagged_sets_fio2_cross_episode():
    got = _events(INTUBATION_RESP, labs=INTUBATION_GAS, fio2_lookback_scope='same_episode_else_flagged')
    assert got[0]['ratio'] == pytest.approx(175.0)
    assert got[0]['fio2_cross_episode'] == 1


def test_else_flagged_prefers_same_episode_fio2():
    got = _events([(8, 'nasal_cannula', 0.40), (11, 'imv', 1.00)], labs=INTUBATION_GAS,
                  fio2_lookback_scope='same_episode_else_flagged')
    assert got[0]['ratio'] == pytest.approx(70.0)
    assert got[0]['fio2_cross_episode'] == 0


@pytest.mark.parametrize('scope', ['same_episode', 'unconstrained'])
def test_gas_with_no_episode_still_pairs_and_is_not_advanced(scope):
    """A gas is dropped for lacking a ratio, never for lacking an episode.

    No device is charted anywhere, so neither the gas nor its FiO2 has an episode;
    the pairing stands and the gas is treated as not on advanced support.
    """
    got = _events([(0, None, 0.5)], labs=[(1, 60.0)], fio2_lookback_scope=scope)
    assert got[0]['ratio'] == pytest.approx(120.0)
    assert got[0]['is_advanced_support'] == 0
    assert got[0]['fio2_cross_episode'] == 0, 'no episode on either side is not a crossing'


def test_gas_before_first_device_row_pairs_with_earlier_fio2():
    got = _events([(0, None, 0.5), (3, 'imv', 0.6)], labs=[(1, 60.0)])
    assert got[0]['ratio'] == pytest.approx(120.0)
    assert got[0]['is_advanced_support'] == 0


def test_gas_with_no_episode_does_not_take_fio2_from_an_episode():
    """Under same_episode the FiO2 must share the gas's (absent) episode."""
    resp = [(0, 'imv', 0.5)]                      # episode [00:00, 14:00)
    labs = [(15, 60.0)]                           # outside it
    assert _events(resp, labs=labs, pf_sf_expiry_hours=24) == []
    got = _events(resp, labs=labs, pf_sf_expiry_hours=24, fio2_lookback_scope='unconstrained')
    assert got[0]['fio2_cross_episode'] == 1


@pytest.mark.parametrize('order', [0, 1])
def test_events_independent_of_input_row_order(order):
    """Same-timestamp rows must not make scores depend on input order. The two
    13:00 rows collapse to one (imv, FiO2 0.6) before any neighbour is read."""
    rows = [(0, 'imv', 0.5), (13, None, 0.6), (13, 'imv', 0.3), (26, 'nasal_cannula', 0.5)]
    if order:
        rows[1], rows[2] = rows[2], rows[1]
    got = _events(rows, labs=[(16, 50.0)])
    assert len(got) == 1
    assert got[0]['fio2_imputed'] == pytest.approx(0.6)
    assert got[0]['sofa2_resp'] == 3


# --- expiry, measured from the original charting time -----------------------
def test_fio2_at_expiry_boundary_included():
    got = _events([(0, 'imv', 0.5)], labs=[(4, 100.0)])
    assert got[0]['ratio'] == pytest.approx(200.0)


def test_beyond_expiry_excluded():
    assert _events([(0, 'imv', 0.5)], labs=[(4 + 1 / 60, 100.0)]) == []


def test_expiry_measured_from_source_not_carrier():
    """The 03:00 row carries the 00:00 value; the gas is 5h from the charting."""
    assert _events([(0, 'imv', 0.5), (3, 'imv', None)], labs=[(5, 100.0)]) == []


def test_expiry_follows_config():
    got = _events([(0, 'imv', 0.5)], labs=[(6, 100.0)], pf_sf_expiry_hours=8)
    assert len(got) == 1


# --- S/F -----------------------------------------------------------------------
def test_sf_ratio_computed_for_spo2_below_98():
    got = _events([(0, 'imv', 0.5)], vitals=[(1, 90.0)])
    assert got[0]['ratio_type'] == 'sf'
    assert got[0]['ratio'] == pytest.approx(180.0)
    assert got[0]['spo2'] == pytest.approx(90.0) and got[0]['pao2'] is None


@pytest.mark.parametrize('spo2', [98.0, 99.0, 100.0])
def test_spo2_at_or_above_98_excluded(spo2):
    assert _events([(0, 'imv', 0.5)], vitals=[(1, spo2)]) == []


def test_pf_and_sf_events_both_emitted():
    """Footnote-f precedence is a WINDOW rule, not a per-event filter."""
    got = _events([(0, 'imv', 0.5)], labs=[(1, 100.0)], vitals=[(1, 90.0)])
    assert sorted(e['ratio_type'] for e in got) == ['pf', 'sf']


# --- determinism -------------------------------------------------------------
def test_duplicate_gas_timestamps_collapse_to_worst():
    got = _events([(0, 'imv', 0.5)], labs=[(1, 80.0), (1, 60.0)])
    assert len(got) == 1
    assert got[0]['pao2'] == pytest.approx(60.0)


def test_ratio_uses_imputed_fio2():
    got = _events([(0, 'room_air', None)], labs=[(1, 84.0)])
    assert got[0]['ratio'] == pytest.approx(400.0)


# --- dev intermediates ---------------------------------------------------------
def test_dev_returns_core_intermediates():
    out, intm = _resp_per_event(_resp([(0, 'imv', 0.5)]), _labs([(1, 100.0)]), _vitals([]),
                                SOFA2Config(), id_name='hospitalization_id', dev=True)
    assert set(intm) == {'imv_inferred_from_mode', 'resp_normalized',
                         'resp_with_episodes', 'fio2_timeline',
                         'pao2_timeline', 'spo2_timeline', 'pf_per_gas', 'sf_per_gas',
                         'resp_per_event'}
    # pf_per_gas keeps unpaired gases (ratio NULL) so pairing coverage is inspectable
    assert intm['resp_per_event'] is out
