"""Tests for unmeasured urine events in the SOFA-2 UO scorer.

An unmeasured event (an optional `output_unmeasured` flag on an output row,
e.g. a counted void) carries no volume. A trailing 6/12/24 h bucket that holds
one gets no rate and is excluded from the anuria rule; relations without the
column score exactly as if the flag were all false.
"""

from datetime import datetime, timedelta, timezone

import duckdb
import polars as pl
import pytest

from clifpy.utils.sofa2._core import SOFA2Config
from clifpy.utils.sofa2._kidney import _calculate_uo_score

UTC = timezone.utc


def _t(day, hour, minute=0):
    return datetime(2024, 1, day, hour, minute, tzinfo=UTC)


def _y(hour):
    """Time on 2023-12-31."""
    return datetime(2023, 12, 31, hour, tzinfo=UTC)


def _score(rows, with_flag=True):
    """rows: (stay, recorded_dttm, volume, unmeasured). Returns (scored, intermediates)."""
    stays = sorted({r[0] for r in rows})
    cohort = pl.DataFrame({
        'hospitalization_id': stays,
        'start_dttm': [_t(1, 0)] * len(stays),
        'end_dttm': [_t(2, 0)] * len(stays),
    })
    weight = pl.DataFrame({
        'hospitalization_id': stays,
        'recorded_dttm': [_y(12)] * len(stays),
        'vital_category': ['weight_kg'] * len(stays),
        'vital_value': [70.0] * len(stays),
    })
    inp = pl.DataFrame(
        schema={
            'hospitalization_id': pl.Utf8,
            'recorded_dttm': pl.Datetime('us', 'UTC'),
            'input_volume': pl.Float64,
        }
    )
    out = pl.DataFrame({
        'hospitalization_id': [r[0] for r in rows],
        'recorded_dttm': [r[1] for r in rows],
        'output_volume': [float(r[2]) for r in rows],
        'output_group': ['urine'] * len(rows),
        'output_unmeasured': [r[3] for r in rows],
    })
    if not with_flag:
        out = out.drop('output_unmeasured')
    cohort_rel, weight_rel, inp_rel, out_rel = (
        duckdb.from_arrow(d.to_arrow()) for d in (cohort, weight, inp, out)
    )
    cfg = SOFA2Config(uo_first_measurement_baseline='first_measurement')
    return _calculate_uo_score(cohort_rel, out_rel, inp_rel, weight_rel, cfg, dev=True)


def _row(rel, stay, at):
    cols = rel.columns
    hits = [
        dict(zip(cols, r)) for r in rel.fetchall()
        if r[cols.index('hospitalization_id')] == stay
        and r[cols.index('recorded_dttm')] == at
    ]
    assert len(hits) == 1
    return hits[0]


def _scored(rel, stay):
    cols = rel.columns
    hits = [dict(zip(cols, r)) for r in rel.fetchall() if r[0] == stay]
    assert len(hits) == 1
    return hits[0]


H1 = [
    ('H1', _t(1, 8), 100, False),
    ('H1', _t(1, 10), 0, True),
    ('H1', _t(1, 14), 150, False),
    ('H1', _t(1, 20), 420, False),
]


def test_bucket_holding_a_void_has_no_rate():
    _, inter = _score(H1)
    row = _row(inter['with_weight'], 'H1', _t(1, 14))
    assert row['uo_unmeasured_6hr'] is True and row['uo_tm_6hr'] == pytest.approx(6.0)
    assert row['uo_rate_6hr'] is None  # the flag, not the hours gate


def test_bucket_after_the_void_is_scored():
    _, inter = _score(H1)
    row = _row(inter['with_weight'], 'H1', _t(1, 20))
    assert row['uo_unmeasured_6hr'] is False
    assert row['uo_rate_6hr'] == pytest.approx(1.0)
    assert row['uo_unmeasured_12hr'] is True and row['uo_rate_12hr'] is None
    assert row['uo_tm_12hr'] == pytest.approx(12.0)


def test_void_only_in_the_24h_bucket_blocks_only_the_24h_rate():
    rows = [
        ('H6', _y(20), 0, False),
        ('H6', _t(1, 4), 0, True),   # 16 h before the anchor: inside 24 h only
        ('H6', _t(1, 8), 100, False),
        ('H6', _t(1, 14), 150, False),
        ('H6', _t(1, 20), 420, False),
    ]
    _, inter = _score(rows)
    row = _row(inter['with_weight'], 'H6', _t(1, 20))
    assert row['uo_unmeasured_6hr'] is False and row['uo_unmeasured_12hr'] is False
    assert row['uo_unmeasured_24hr'] is True
    assert row['uo_tm_24hr'] >= 24
    assert row['uo_rate_24hr'] is None  # the flag, not the hours gate
    assert row['uo_rate_6hr'] is not None


def test_void_stays_in_the_lag_chain():
    _, inter = _score(H1)
    row = _row(inter['with_tm'], 'H1', _t(1, 14))
    assert row['tm_since_last_uo_min'] == 240
    assert row['unmeasured'] is False
    assert _row(inter['with_tm'], 'H1', _t(1, 10))['unmeasured'] is True


def test_counted_voids_alone_are_not_anuria():
    rows = []
    for h in range(0, 24, 2):
        rows.append(('H2', _t(1, h), 0, True))
        rows.append(('H3', _t(1, h), 0, False))
    scored, _ = _score(rows)
    h2, h3 = _scored(scored, 'H2'), _scored(scored, 'H3')
    assert h2['uo_score'] == 0
    assert h2['uo_rate_6hr'] is None and h2['uo_rate_12hr'] is None
    assert h3['uo_score'] == 3


def test_mixed_timestamp_counts_as_unmeasured():
    rows = [
        ('H4', _t(1, 8), 100, False),
        ('H4', _t(1, 14), 150, False),
        ('H4', _t(1, 14), 0, True),
        ('H4', _t(1, 20), 420, False),
    ]
    _, inter = _score(rows)
    row = _row(inter['with_weight'], 'H4', _t(1, 14))
    assert row['uo_unmeasured_6hr'] is True and row['uo_rate_6hr'] is None


def test_void_before_window_start_invalidates_reaching_buckets():
    rows = [
        ('H5', _y(18), 100, False),
        ('H5', _y(22), 0, True),
        ('H5', _t(1, 1), 150, False),
        ('H5', _t(1, 7), 420, False),
    ]
    _, inter = _score(rows)
    at_01 = _row(inter['with_weight'], 'H5', _t(1, 1))
    at_07 = _row(inter['with_weight'], 'H5', _t(1, 7))
    assert at_01['uo_unmeasured_6hr'] is True and at_01['uo_rate_6hr'] is None
    assert at_07['uo_unmeasured_6hr'] is False
    assert at_07['uo_rate_6hr'] == pytest.approx(1.0)


def test_without_flag_column_results_match_all_false():
    measured = [r for r in H1 if not r[3]]
    without, _ = _score(measured, with_flag=False)
    all_false, _ = _score(measured)
    order = 'hospitalization_id, start_dttm'
    assert without.order(order).fetchall() == all_false.order(order).fetchall()
    assert without.columns == all_false.columns
