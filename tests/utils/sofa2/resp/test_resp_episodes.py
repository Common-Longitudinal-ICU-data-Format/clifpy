"""Respiratory episode construction.

Episodes break on the selected granularity or on a gap longer than
``resp_episode_expiry_hours`` (14h default). NULL-device rows are excluded from
construction but retained and assigned to the episode containing them.
Ventilator / trach-collar alternation is a real change in support, so it SHOULD
fragment episodes. The three granularity columns are computed in nested passes
(device, then mode category, then mode name). A missing mode is unknown, never a
change: it never splits a mode-level episode.

Episodes are window-agnostic: one spanning or expiring across a window boundary
must still resolve for a gas before the window.
"""
from datetime import timedelta

import duckdb
import pytest

from clifpy.utils.sofa2._resp import _build_resp_episodes
from clifpy.utils.sofa2._utils import SOFA2Config

COLS = ['hospitalization_id', 'recorded_dttm', 'device_category',
        'mode_category', 'fio2_set', 'lpm_set', 'peep_set']


def _rel(rows):
    """rows: (hour_offset, device, mode, fio2). Base 2024-01-01 00:00."""
    values = ',\n'.join(
        "('H1', TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '%d minutes', %s, %s, %s, NULL, NULL)" % (
            int(h * 60),
            'NULL' if d is None else "'%s'" % d,
            'NULL' if m is None else "'%s'" % m,
            'NULL' if f is None else '%r::DOUBLE' % f,
        )
        for h, d, m, f in rows
    )
    return duckdb.sql("SELECT * FROM (VALUES %s) t(%s)" % (values, ', '.join(COLS)))


NAMED_COLS = COLS + ['mode_name']


def _rel_named(rows):
    """rows: (hour_offset, device, mode, mode_name, fio2). _rel plus a mode_name column."""
    def q(v):
        return 'NULL' if v is None else "'%s'" % v
    values = ',\n'.join(
        "('H1', TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '%d minutes', %s, %s, %s, NULL, NULL, %s)" % (
            int(h * 60), q(d), q(m), 'NULL' if f is None else '%r::DOUBLE' % f, q(n),
        )
        for h, d, m, n, f in rows
    )
    return duckdb.sql("SELECT * FROM (VALUES %s) t(%s)" % (values, ', '.join(NAMED_COLS)))


def _eps(rows, build=None, **cfg_kw):
    cfg = SOFA2Config(**cfg_kw)
    out = _build_resp_episodes((build or _rel)(rows), cfg, id_name='hospitalization_id')
    return duckdb.sql("""
        FROM out SELECT recorded_dttm, device_category, fio2_set,
            _ep_device_category, _ep_mode_category, _ep_mode_name,
            _ep_start_dttm, _ep_end_dttm
        ORDER BY recorded_dttm
    """).fetchall()


def _ep_ids(rows, **cfg_kw):
    return [r[3] for r in _eps(rows, **cfg_kw)]


# --- NULL-device rows: excluded from construction, retained ---
def test_null_device_row_does_not_split_episode():
    rows = [(0, 'imv', None, 0.5), (1, None, None, 0.6), (2, 'imv', None, 0.7)]
    assert _ep_ids(rows) == [1, 1, 1], 'NULL-device row split the episode'


def test_null_device_row_retains_its_fio2():
    rows = [(0, 'imv', None, 0.5), (1, None, None, 0.6), (2, 'imv', None, 0.7)]
    got = _eps(rows)
    assert len(got) == 3, 'NULL-device row was dropped'
    assert got[1][2] == pytest.approx(0.6), 'NULL-device row lost its fio2_set'


def test_leading_null_device_run_has_no_episode():
    """FiO2 present, but no device yet to place it in an episode."""
    rows = [(0, None, None, 0.6), (1, 'imv', None, 0.5)]
    got = _eps(rows)
    assert got[0][3] is None, 'row before any device got an episode'
    assert got[1][3] == 1


# --- real device changes DO split ---
def test_real_device_change_splits_episode():
    rows = [(0, 'nasal_cannula', None, 0.4), (1, 'imv', None, 1.0)]
    assert _ep_ids(rows) == [1, 2]


def test_trach_collar_alternation_splits_episodes():
    """Vent/collar alternation is clinical signal, not noise."""
    rows = [(0, 'imv', None, 0.5), (0.5, 'trach_collar', None, 0.4), (1, 'imv', None, 0.5)]
    assert _ep_ids(rows) == [1, 2, 3]


# --- expiry ---
def test_gap_within_expiry_continues_episode():
    rows = [(0, 'imv', None, 0.5), (13, 'imv', None, 0.5)]
    assert _ep_ids(rows) == [1, 1]


def test_gap_beyond_expiry_starts_new_episode():
    rows = [(0, 'imv', None, 0.5), (14.0167, 'imv', None, 0.5)]  # 14h + 1min
    assert _ep_ids(rows) == [1, 2]


def test_no_expiry_when_configured_none():
    rows = [(0, 'imv', None, 0.5), (100, 'imv', None, 0.5)]
    assert _ep_ids(rows, resp_episode_expiry_hours=None) == [1, 1]


def test_episode_end_capped_when_next_row_beyond_expiry():
    """Episode 1 spans 00:00-02:00; the next row is 18h later (> 14h expiry), so the
    end is its own last row PLUS the expiry, not the far-away next row."""
    rows = [(0, 'imv', None, 0.5), (2, 'imv', None, 0.5), (20, 'imv', None, 0.5)]
    got = _eps(rows)
    expected = got[1][0] + timedelta(hours=14)
    assert got[0][7] == expected, f'end was {got[0][7]}, expected {expected}'
    assert got[2][3] == 2, 'the 20:00 row should start a new episode'


def test_episode_end_extends_to_next_row_within_expiry():
    rows = [(0, 'nasal_cannula', None, 0.4), (2, 'imv', None, 1.0)]
    got = _eps(rows)
    assert got[0][7] == got[1][0], 'end did not extend to the next episode start'


# --- all three granularities, nested ---
def test_all_three_granularity_columns_present():
    rows = [(0, 'imv', 'acvc', 0.5)]
    got = _eps(rows)[0]
    assert got[3] == 1 and got[4] == 1 and got[5] == 1


def test_mode_change_splits_mode_granularities_only():
    rows = [(0, 'imv', 'acvc', 0.5), (1, 'imv', 'simv', 0.5)]
    got = _eps(rows)
    assert [r[3] for r in got] == [1, 1], 'device granularity should not split on mode'
    assert [r[4] for r in got] == [1, 2], 'mode_category granularity should split'
    assert [r[5] for r in got] == [1, 2], 'mode_name granularity must nest under mode_category'


def test_device_change_splits_all_granularities():
    rows = [(0, 'nasal_cannula', 'acvc', 0.4), (1, 'imv', 'acvc', 1.0)]
    got = _eps(rows)
    assert [r[3] for r in got] == [1, 2]
    assert [r[4] for r in got] == [1, 2], 'mode granularity must nest under device'


# --- a missing mode is unknown, never a change ---
def _mode_cat_ids(rows, **cfg_kw):
    return [r[4] for r in _eps(rows, **cfg_kw)]


def test_missing_mode_does_not_split_mode_episode():
    rows = [(0, 'imv', 'acvc', 0.5), (1, 'imv', None, 0.6), (2, 'imv', 'acvc', 0.7)]
    assert _mode_cat_ids(rows) == [1, 1, 1]


def test_real_mode_change_still_splits_after_missing_mode():
    rows = [(0, 'imv', 'acvc', 0.5), (1, 'imv', None, 0.6), (2, 'imv', 'simv', 0.7)]
    assert _mode_cat_ids(rows) == [1, 1, 2]


def test_leading_missing_mode_joins_first_known_mode():
    """Rows charted before the first mode (e.g. at intubation) join that mode."""
    rows = [(0, 'imv', None, 1.0), (1, 'imv', 'acvc', 0.6)]
    assert _mode_cat_ids(rows) == [1, 1]


def test_forward_fill_leading_missing_mode_gets_own_episode():
    rows = [(0, 'imv', None, 1.0), (1, 'imv', 'acvc', 0.6)]
    assert _mode_cat_ids(rows, resp_missing_mode_fill='forward') == [1, 2]


def test_forward_fill_still_bridges_middle_gap():
    rows = [(0, 'imv', 'acvc', 0.5), (1, 'imv', None, 0.6), (2, 'imv', 'acvc', 0.7)]
    assert _mode_cat_ids(rows, resp_missing_mode_fill='forward') == [1, 1, 1]


def test_known_mode_not_carried_across_device_change():
    """The second imv run opens without a mode: it must join that run's own first
    mode (simv), not take the acvc from before the device change."""
    rows = [(0, 'imv', 'acvc', 0.5), (1, 'nippv', None, 0.6),
            (2, 'imv', None, 0.7), (3, 'imv', 'simv', 0.7)]
    ids = _mode_cat_ids(rows)
    assert ids[2] == ids[3], "the run's leading gap did not join its first mode"
    assert ids[2] != ids[0]


def test_known_mode_not_carried_across_expiry_gap():
    """An expiry gap ends the device episode, so acvc from before it is not carried."""
    rows = [(0, 'imv', 'acvc', 0.5), (20, 'imv', None, 0.6), (21, 'imv', 'simv', 0.7)]
    ids = _mode_cat_ids(rows)
    assert ids[1] == ids[2], 'the gap row did not join the first mode after the gap'
    assert ids[1] != ids[0]


def test_missing_mode_name_does_not_split_mode_name_episode():
    rows = [(0, 'imv', 'acvc', 'AC/VC', 0.5), (1, 'imv', 'acvc', None, 0.6),
            (2, 'imv', 'acvc', 'AC/VC', 0.7)]
    got = _eps(rows, build=_rel_named, resp_episode_boundary='mode_name')
    assert [r[5] for r in got] == [1, 1, 1]


def test_mode_name_fill_scoped_to_mode_category_episode():
    """A missing mode_name takes its value from its own mode_category episode, so
    'AC/VC' is not carried across the acvc -> simv change."""
    rows = [(0, 'imv', 'acvc', 'AC/VC', 0.5), (1, 'imv', 'simv', None, 0.5),
            (2, 'imv', 'simv', 'SIMV', 0.5)]
    got = _eps(rows, build=_rel_named, resp_episode_boundary='mode_name')
    assert [r[5] for r in got] == [1, 2, 2]


@pytest.mark.parametrize('blank', ['', '  '])
def test_blank_mode_name_is_missing(blank):
    rows = [(0, 'imv', 'acvc', 'AC/VC', 0.5), (1, 'imv', 'acvc', blank, 0.6),
            (2, 'imv', 'acvc', 'AC/VC', 0.7)]
    got = _eps(rows, build=_rel_named, resp_episode_boundary='mode_name')
    assert [r[5] for r in got] == [1, 1, 1], 'a blank mode_name split the episode'


@pytest.mark.parametrize('fill', ['forward_backward', 'forward'])
def test_device_episodes_unaffected_by_missing_modes(fill):
    with_gaps = [(0, 'imv', None, 0.5), (1, 'imv', 'acvc', 0.6), (2, 'imv', None, 0.6),
                 (3, 'nasal_cannula', None, 0.4), (4, 'imv', 'simv', 0.9)]
    no_gaps = [(h, d, 'acvc' if d == 'imv' else None, f) for h, d, _, f in with_gaps]
    assert (_ep_ids(with_gaps, resp_missing_mode_fill=fill)
            == _ep_ids(no_gaps, resp_missing_mode_fill=fill) == [1, 1, 1, 2, 3])


def test_boundary_none_yields_single_episode():
    rows = [(0, 'nasal_cannula', None, 0.4), (1, 'imv', None, 1.0), (50, 'imv', None, 1.0)]
    assert _ep_ids(rows, resp_episode_boundary='none') == [1, 1, 1]


# --- episode spanning a window boundary ---
def test_episode_spanning_window_boundary_resolves_for_prewindow_row():
    """An episode beginning before a window start must still cover rows inside it.

    Episode construction is window-agnostic by design (ratios are computed on the
    raw timeline), so a row at +1h belongs to the episode that began at -3h.
    """
    rows = [(-3, 'imv', None, 0.8), (1, None, None, 0.9)]
    got = _eps(rows)
    assert got[1][3] == 1, 'in-window row not assigned to the pre-window episode'
    assert got[1][6] == got[0][0], 'episode start is not the pre-window row'


def test_null_device_row_takes_the_selected_granularity_id():
    """A NULL-device row is placed by the interval of the SELECTED granularity.

    Its id must land in that granularity's column — the one the FiO2 fill
    partitions on — and never leak into another granularity's column.
    """
    rows = [(0, 'imv', 'acvc', 0.5), (1, 'imv', 'simv', 0.5),
            (1.5, None, None, 0.6), (2, 'imv', 'simv', 0.7)]
    got = _eps(rows, resp_episode_boundary='mode_category')
    null_row = got[2]
    assert null_row[4] == 2, 'NULL-device row not given its mode_category episode'
    assert null_row[3] != 2, 'a mode_category id leaked into the device column'


def test_mode_name_boundary_warns_when_column_absent(clifpy_caplog):
    """A boundary the data cannot express must not fail silently."""
    with clifpy_caplog.at_level('WARNING'):
        _eps([(0, 'imv', 'acvc', 0.5)], resp_episode_boundary='mode_name')
    assert any('mode_name' in r.getMessage() for r in clifpy_caplog.records)
