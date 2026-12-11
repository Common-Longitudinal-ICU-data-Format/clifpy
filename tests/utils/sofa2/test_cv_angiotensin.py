"""SOFA-2 cardiovascular: angiotensin II counts as another vasopressor.

CV reads every drug in `_cv.PRESSOR_PREFERRED_UNITS`, which lists the CLIF 2.1
name `angiotensin` and the CLIF 3.0 name `angiotensin_ii`. Made-up stays,
each 100 kg, infusion 09:00 start and 10:30 going, no MAP rows:

- H1: angiotensin_ii 20 ng/kg/min alone -> 2 (another vasopressor)
- H2: angiotensin_ii 20 ng/kg/min plus norepinephrine 0.1 mcg/kg/min -> 3
- H3: the 2.1 name `angiotensin` 20 ng/kg/min alone -> 2
"""
from datetime import datetime, timezone

import duckdb
import polars as pl
import pytest

from clifpy.utils.sofa2._cv import _calculate_cv_subscore
from clifpy.utils.sofa2._utils import SOFA2Config


def _at(hour, minute=0):
    return datetime(2024, 1, 1, hour, minute, tzinfo=timezone.utc)


STAYS = ['H1', 'H2', 'H3']


@pytest.fixture
def cv():
    cohort = pl.DataFrame({
        'hospitalization_id': STAYS,
        'start_dttm': [_at(8)] * len(STAYS),
        'end_dttm': [datetime(2024, 1, 2, 8, tzinfo=timezone.utc)] * len(STAYS),
    })
    infusions = [
        ('H1', 'angiotensin_ii', 20.0, 'ng/kg/min'),
        ('H2', 'angiotensin_ii', 20.0, 'ng/kg/min'),
        ('H2', 'norepinephrine', 0.1, 'mcg/kg/min'),
        ('H3', 'angiotensin', 20.0, 'ng/kg/min'),
    ]
    meds = pl.DataFrame(
        [
            (stay, t, cat, dose, unit, action)
            for stay, cat, dose, unit in infusions
            for t, action in [(_at(9), 'start'), (_at(10, 30), 'going')]
        ],
        schema=['hospitalization_id', 'admin_dttm', 'med_category', 'med_dose',
                'med_dose_unit', 'mar_action_category'],
        orient='row',
    )
    vitals = pl.DataFrame({
        'hospitalization_id': STAYS,
        'recorded_dttm': [_at(8)] * len(STAYS),
        'vital_category': ['weight_kg'] * len(STAYS),
        'vital_value': [100.0] * len(STAYS),
    })
    ecmo = pl.DataFrame(schema={
        'hospitalization_id': pl.Utf8,
        'recorded_dttm': pl.Datetime('us', 'UTC'),
        'ecmo_configuration_category': pl.Utf8,
        'mcs_group': pl.Utf8,
    })
    rel = _calculate_cv_subscore(
        duckdb.from_arrow(cohort.to_arrow()),
        duckdb.from_arrow(meds.to_arrow()),
        duckdb.from_arrow(vitals.to_arrow()),
        duckdb.from_arrow(ecmo.to_arrow()),
        SOFA2Config(),
    )
    # only the score columns: the *_dttm_offset intervals do not convert to polars
    cols = ['hospitalization_id', 'sofa2_cv']
    return {row[0]: dict(zip(cols, row)) for row in rel.select(*cols).fetchall()}


def test_angiotensin_ii_alone_counts_as_another_vasopressor(cv):
    assert cv['H1']['sofa2_cv'] == 2


def test_angiotensin_ii_with_norepinephrine_scores_three(cv):
    assert cv['H2']['sofa2_cv'] == 3


def test_2_1_name_angiotensin_still_counts(cv):
    assert cv['H3']['sofa2_cv'] == 2
