"""Respiratory data-quality guards.

Two inputs that would otherwise go wrong silently:

1. FiO2 charted as a percentage (40, not 0.40). Unguarded, P/F ratios come out
   ~100x too small and every patient scores 4. The column is auto-scaled by /100,
   as waterfall.py does, and the scaling is logged as a WARNING.
2. Duplicate (hospitalization_id, recorded_dttm) with different FiO2 — an
   arbitrary tie-break would make scores differ between runs. Duplicates collapse
   worst-wins (highest FiO2).
"""
import logging

import duckdb
import pytest

from clifpy.utils.sofa2._resp import _apply_resp_data_quality

COLS = ['hospitalization_id', 'recorded_dttm', 'device_category',
        'mode_category', 'fio2_set', 'lpm_set', 'peep_set']


def _rel(rows):
    values = ',\n'.join(
        "('%s', TIMESTAMP '2024-01-01 %02d:00:00', %s, NULL, %s, NULL, %s)" % (
            hid, h,
            'NULL' if d is None else "'%s'" % d,
            'NULL' if f is None else '%r::DOUBLE' % f,
            'NULL' if pp is None else '%r::DOUBLE' % pp,
        )
        for hid, h, d, f, pp in rows
    )
    return duckdb.sql("SELECT * FROM (VALUES %s) t(%s)" % (values, ', '.join(COLS)))


def _out(rows):
    rel = _apply_resp_data_quality(_rel(rows), id_name='hospitalization_id')
    return duckdb.sql(
        "FROM rel SELECT hospitalization_id, recorded_dttm, device_category, fio2_set "
        "ORDER BY hospitalization_id, recorded_dttm"
    ).fetchall()


# --- percentage-scale FiO2 --------------------------------------------------
def test_fio2_percentage_scale_is_autoscaled(clifpy_caplog):
    rows = [('H1', 8, 'imv', 40.0, None), ('H1', 9, 'imv', 100.0, None),
            ('H1', 10, 'imv', 60.0, None)]
    with clifpy_caplog.at_level(logging.WARNING):
        got = _out(rows)
    assert [r[3] for r in got] == pytest.approx([0.40, 1.00, 0.60])


def test_fio2_percentage_scale_logs_serious_warning(clifpy_caplog):
    rows = [('H1', 8, 'imv', 40.0, None), ('H1', 9, 'imv', 100.0, None)]
    with clifpy_caplog.at_level(logging.WARNING):
        _out(rows)
    assert any(r.levelno >= logging.WARNING for r in clifpy_caplog.records), 'no warning logged'
    msg = ' '.join(r.message for r in clifpy_caplog.records).lower()
    assert 'fio2' in msg
    assert 'scal' in msg          # the message must say what it did
    assert '1' in msg             # and name the affected hospitalization count


def test_fio2_fraction_scale_untouched_and_unwarned(clifpy_caplog):
    rows = [('H1', 8, 'imv', 0.40, None), ('H1', 9, 'imv', 1.00, None)]
    with clifpy_caplog.at_level(logging.WARNING):
        got = _out(rows)
    assert [r[3] for r in got] == pytest.approx([0.40, 1.00])
    assert not [r for r in clifpy_caplog.records if 'scal' in r.message.lower()]


def test_single_out_of_range_value_nulled_not_scaled():
    """One mis-entered 95 among fractions must not drag the column through /100."""
    rows = [('H1', 8, 'imv', 0.40, None), ('H1', 9, 'imv', 0.50, None),
            ('H1', 10, 'imv', 95.0, None)]
    got = _out(rows)
    assert [r[3] for r in got] == [pytest.approx(0.40), pytest.approx(0.50), None]


def test_zero_and_negative_fio2_nulled():
    rows = [('H1', 8, 'imv', 0.0, None), ('H1', 9, 'imv', -1.0, None)]
    assert [r[3] for r in _out(rows)] == [None, None]


# --- duplicate timestamps --------------------------------------------------
def test_duplicate_timestamp_collapses_worst_wins():
    rel = duckdb.sql("""
        SELECT * FROM (VALUES
            ('H1', TIMESTAMP '2024-01-01 08:00:00', 'imv', NULL, 0.40::DOUBLE, NULL, NULL),
            ('H1', TIMESTAMP '2024-01-01 08:00:00', 'imv', NULL, 1.00::DOUBLE, NULL, NULL)
        ) t(hospitalization_id, recorded_dttm, device_category, mode_category,
             fio2_set, lpm_set, peep_set)
    """)
    out = _apply_resp_data_quality(rel, id_name='hospitalization_id')
    rows = duckdb.sql("FROM out SELECT fio2_set").fetchall()
    assert len(rows) == 1, 'duplicate timestamp not collapsed'
    assert rows[0][0] == pytest.approx(1.00), 'worst (highest) FiO2 must win'


def test_duplicate_collapse_is_deterministic_across_runs():
    rel = duckdb.sql("""
        SELECT * FROM (VALUES
            ('H1', TIMESTAMP '2024-01-01 08:00:00', 'imv', NULL, 0.30::DOUBLE, NULL, NULL),
            ('H1', TIMESTAMP '2024-01-01 08:00:00', 'imv', NULL, 0.90::DOUBLE, NULL, NULL),
            ('H1', TIMESTAMP '2024-01-01 08:00:00', 'imv', NULL, 0.60::DOUBLE, NULL, NULL)
        ) t(hospitalization_id, recorded_dttm, device_category, mode_category,
             fio2_set, lpm_set, peep_set)
    """)
    runs = {
        tuple(duckdb.sql(
            "FROM r SELECT fio2_set"
        ).fetchall()[0])
        for r in [_apply_resp_data_quality(rel, id_name='hospitalization_id')
                  for _ in range(5)]
    }
    assert len(runs) == 1, f'non-deterministic collapse: {runs}'


def test_distinct_timestamps_not_collapsed():
    rows = [('H1', 8, 'imv', 0.40, None), ('H1', 9, 'imv', 1.00, None)]
    assert len(_out(rows)) == 2


# --- PEEP on nasal cannula (borrowed from waterfall.py:246-249) ----------
def test_peep_above_zero_on_nasal_cannula_resets_device():
    rows = [('H1', 8, 'nasal_cannula', 0.40, 5.0)]
    assert _out(rows)[0][2] is None, 'physiologically impossible NC+PEEP not reset'


def test_peep_zero_on_nasal_cannula_kept():
    rows = [('H1', 8, 'nasal_cannula', 0.40, 0.0)]
    assert _out(rows)[0][2] == 'nasal_cannula'


def test_peep_above_zero_on_imv_kept():
    rows = [('H1', 8, 'imv', 0.40, 10.0)]
    assert _out(rows)[0][2] == 'imv'


def test_peep_guard_skipped_when_peep_set_absent():
    """Callers that load respiratory_support without peep_set must still run."""
    rel = duckdb.sql("""
        SELECT 'H1' AS hospitalization_id, TIMESTAMP '2024-01-01 00:00:00' AS recorded_dttm,
               'nasal_cannula' AS device_category, NULL::VARCHAR AS mode_category,
               0.3::DOUBLE AS fio2_set, 2.0::DOUBLE AS lpm_set
    """)
    out = _apply_resp_data_quality(rel, id_name='hospitalization_id')
    assert duckdb.sql("FROM out SELECT device_category").fetchone()[0] == 'nasal_cannula'



def _rows_rel(rows):
    """rows: (device, fio2, lpm) all at 08:00, in the order given."""
    values = ', '.join(
        "('H1', TIMESTAMP '2024-01-01 08:00:00', %s, NULL::VARCHAR, %s, %s, NULL::DOUBLE)" % (
            'NULL::VARCHAR' if d is None else "'%s'" % d,
            'NULL::DOUBLE' if f is None else '%r::DOUBLE' % f,
            'NULL::DOUBLE' if l is None else '%r::DOUBLE' % l)
        for d, f, l in rows)
    return duckdb.sql("SELECT * FROM (VALUES %s) t(%s)" % (values, ', '.join(COLS)))


def _collapsed(rows):
    out = _apply_resp_data_quality(_rows_rel(rows), id_name='hospitalization_id')
    return duckdb.sql("FROM out SELECT device_category, fio2_set, lpm_set").fetchall()


@pytest.mark.parametrize('rows', [
    [('nasal_cannula', None, 2.0), ('nasal_cannula', None, 6.0)],
    [('nasal_cannula', None, 6.0), ('nasal_cannula', None, 2.0)],
])
def test_duplicate_collapse_independent_of_input_order(rows):
    """Each setting collapses worst-wins on its own, so input order cannot matter."""
    assert _collapsed(rows) == [('nasal_cannula', None, 6.0)]


@pytest.mark.parametrize('rows', [
    [('imv', 0.4, None), (None, 0.6, None)],
    [(None, 0.6, None), ('imv', 0.4, None)],
])
def test_duplicate_collapse_keeps_device_from_sibling_row(rows):
    """A site charting the device and the settings as separate rows at one time
    must not lose the device."""
    got = _collapsed(rows)
    assert got[0][0] == 'imv' and got[0][1] == pytest.approx(0.6)


def test_duplicate_collapse_prefers_more_supportive_device():
    assert _collapsed([('nasal_cannula', 0.4, None), ('imv', 0.4, None)])[0][0] == 'imv'


def test_duplicate_collapse_count_logged(clifpy_caplog):
    with clifpy_caplog.at_level(logging.INFO):
        _collapsed([('imv', 0.4, None), ('imv', 0.6, None), (None, 0.5, None)])
    assert any('2' in r.getMessage() and 'same-timestamp' in r.getMessage()
               for r in clifpy_caplog.records), 'collapsed-row count not logged'


def test_stray_fraction_in_percentage_column_nulled():
    """Scaling a percentage column must not turn a stray fraction into FiO2 0.006."""
    got = _out([('H1', 8, 'imv', 40.0, None), ('H1', 9, 'imv', 60.0, None),
                ('H1', 10, 'imv', 0.6, None)])
    assert [r[3] for r in got] == [pytest.approx(0.4), pytest.approx(0.6), None]


@pytest.mark.parametrize('value, kept', [(0.1, False), (0.19, False), (0.2, True), (0.21, True)])
def test_fio2_below_room_air_nulled(value, kept):
    got = _out([('H1', 8, 'imv', 0.5, None), ('H1', 9, 'imv', value, None)])
    assert (got[1][3] is not None) == kept


def test_impossible_fio2_count_logged(clifpy_caplog):
    with clifpy_caplog.at_level(logging.WARNING):
        _out([('H1', 8, 'imv', 0.5, None), ('H1', 9, 'imv', 0.05, None)])
    assert any('outside' in r.getMessage() for r in clifpy_caplog.records)
