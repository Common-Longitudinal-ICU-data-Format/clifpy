"""Liver and hemo fall back to the latest pre-window value of their own lab.

When a window has no in-window bilirubin (or platelet count), the subscore uses the
most recent one in the lookback period before the window. A more recent lab of another
category (a creatinine, a blood gas) must not hide it.
"""

import duckdb
import pytest

from clifpy.utils.sofa2._utils import SOFA2Config
from clifpy.utils.sofa2._hemo import _calculate_hemo_subscore
from clifpy.utils.sofa2._liver import _calculate_liver_subscore
from clifpy.utils.sofa2._kidney import _calculate_kidney_subscore

START = "TIMESTAMPTZ '2024-01-01 12:00:00+00'"


def _cohort():
    return duckdb.sql(f"""
        FROM (VALUES ('H1')) v(hospitalization_id)
        SELECT hospitalization_id, start_dttm: {START}, end_dttm: {START} + INTERVAL '24 hours'
    """)


def _labs(rows):
    """rows: (lab_category, value, hours before the window start)."""
    values = ', '.join(
        f"('H1', {START} - INTERVAL '{h} hours', '{c}', {v}::DOUBLE)" for c, v, h in rows)
    return duckdb.sql(f"""
        FROM (VALUES {values}) v(hospitalization_id, lab_collect_dttm, lab_category, lab_value_numeric)
    """)


def _row(rel, *cols):
    vals = rel.select(', '.join(cols)).fetchall()
    assert len(vals) == 1, f'{len(vals)} windows'
    return vals[0]


@pytest.mark.parametrize('later', ['creatinine', 'po2_arterial', 'platelet_count'])
@pytest.mark.parametrize('name', ['bilirubin_total', 'bilirubin'])
def test_liver_lookback_survives_a_later_lab_of_another_category(name, later):
    labs = _labs([(name, 3.5, 2), (later, 1.0, 1)])
    score, value = _row(_calculate_liver_subscore(_cohort(), labs, SOFA2Config()),
                        'sofa2_liver', 'bilirubin_total')
    assert (score, value) == (2, 3.5)


@pytest.mark.parametrize('later', ['bilirubin_total', 'creatinine', 'ph_arterial'])
def test_hemo_lookback_survives_a_later_lab_of_another_category(later):
    labs = _labs([('platelet_count', 40.0, 4), (later, 1.0, 2)])
    score, value = _row(_calculate_hemo_subscore(_cohort(), labs, SOFA2Config()),
                        'sofa2_hemo', 'platelet_count')
    assert (score, value) == (4, 40.0)


def test_liver_lookback_takes_the_latest_bilirubin():
    labs = _labs([('bilirubin_total', 8.0, 10), ('bilirubin_total', 2.0, 3), ('creatinine', 1.0, 1)])
    assert _row(_calculate_liver_subscore(_cohort(), labs, SOFA2Config()), 'bilirubin_total') == (2.0,)


# A row without a numeric value (a canceled or text-only result), drawn after the real
# value but before the window (hours 1) or inside the window (hours -2), hides nothing.
VALUELESS_AT = [1, -2]


@pytest.mark.parametrize('hours', VALUELESS_AT)
def test_valueless_bilirubin_does_not_hide_the_lookback(hours):
    labs = _labs([('bilirubin_total', 3.5, 3), ('bilirubin_total', 'NULL', hours)])
    assert _row(_calculate_liver_subscore(_cohort(), labs, SOFA2Config()),
                'sofa2_liver', 'bilirubin_total') == (2, 3.5)


@pytest.mark.parametrize('hours', VALUELESS_AT)
def test_valueless_platelets_do_not_hide_the_lookback(hours):
    labs = _labs([('platelet_count', 40.0, 4), ('platelet_count', 'NULL', hours)])
    assert _row(_calculate_hemo_subscore(_cohort(), labs, SOFA2Config()),
                'sofa2_hemo', 'platelet_count') == (4, 40.0)


@pytest.mark.parametrize('hours', VALUELESS_AT)
def test_valueless_creatinine_does_not_hide_the_lookback(hours):
    crrt = duckdb.sql(f"FROM (VALUES ('H1', {START})) v(hospitalization_id, recorded_dttm) WHERE false")
    labs = _labs([('creatinine', 2.5, 3), ('creatinine', 'NULL', hours)])
    assert _row(_calculate_kidney_subscore(_cohort(), labs, crrt, SOFA2Config()),
                'sofa2_kidney', 'creatinine') == (2, 2.5)


def test_lookback_still_ends_at_the_lookback_limit():
    cfg = SOFA2Config()
    labs = _labs([
        ('bilirubin_total', 3.5, cfg.liver_lookback_hours + 6),
        ('platelet_count', 40.0, cfg.hemo_lookback_hours + 6),
        ('creatinine', 1.0, 1),
    ])
    assert _row(_calculate_liver_subscore(_cohort(), labs, cfg), 'sofa2_liver') == (None,)
    assert _row(_calculate_hemo_subscore(_cohort(), labs, cfg), 'sofa2_hemo') == (None,)
