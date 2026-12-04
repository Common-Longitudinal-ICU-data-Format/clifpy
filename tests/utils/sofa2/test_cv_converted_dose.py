"""SOFA-2 cardiovascular: doses are scored in mcg/kg/min, after conversion.

`_calculate_cv_subscore` converts every pressor dose to mcg/kg/min, and the
thresholds it scores against (norepinephrine + epinephrine 0.2 / 0.4,
dopamine 20 / 40) are per kg. A site that charts mcg/min must therefore be
scored on the converted dose, never on the charted number. Made-up stays,
each 100 kg:

- H1: norepinephrine 10 mcg/min = 0.1 mcg/kg/min -> 2 (the raw 10 would score 4)
- H2: dopamine 1000 mcg/min = 10 mcg/kg/min -> 2 (the raw 1000 would score 4)
- H3: norepinephrine 0.3 mcg/kg/min, already per kg -> 3 (unchanged)

A dose whose conversion fails (no weight on record, or a volume unit) is never
scored: it is in no unit the thresholds are written in. Where only "running"
matters (another vasopressor present, the 60-minute rule) the row still counts.
No weights for these stays:

- H4: norepinephrine 0.3 mcg/kg/min plus phenylephrine 50 mcg/min (fails) -> 4:
  the phenylephrine still counts as another vasopressor
- H5: norepinephrine 10 mcg/min (fails) -> no dose scored, no MAP -> NULL
- H6: dopamine 1000 mcg/min (fails) -> dose not scored, but a vasopressor is
  running -> 2
- H7: norepinephrine 0.3 mcg/kg/min for 10 min, a stop charted as 0 ml/hr, then
  a 90-min restart charted in ml/hr (all failing) -> NULL: the earlier 0.3 must
  not carry into the restart
"""
from datetime import datetime, timezone

import duckdb
import polars as pl
import pytest

from clifpy.utils.sofa2._cv import _calculate_cv_subscore
from clifpy.utils.sofa2._utils import SOFA2Config


def _at(hour, minute=0):
    return datetime(2024, 1, 1, hour, minute, tzinfo=timezone.utc)


STAYS = ['H1', 'H2', 'H3', 'H4', 'H5', 'H6', 'H7']
WEIGHED = ['H1', 'H2', 'H3']


@pytest.fixture
def cv_result():
    cohort = pl.DataFrame({
        'hospitalization_id': STAYS,
        'start_dttm': [_at(8)] * len(STAYS),
        'end_dttm': [datetime(2024, 1, 2, 8, tzinfo=timezone.utc)] * len(STAYS),
    })
    # each infusion runs 90 minutes (09:00 start, 10:30 going), past the 60-min rule
    infusions = [
        ('H1', 'norepinephrine', 10.0, 'mcg/min'),
        ('H2', 'dopamine', 1000.0, 'mcg/min'),
        ('H3', 'norepinephrine', 0.3, 'mcg/kg/min'),
        ('H4', 'norepinephrine', 0.3, 'mcg/kg/min'),
        ('H4', 'phenylephrine', 50.0, 'mcg/min'),
        ('H5', 'norepinephrine', 10.0, 'mcg/min'),
        ('H6', 'dopamine', 1000.0, 'mcg/min'),
    ]
    restart = [  # H7: a short per-kg run, a failed stop, a failed 90-min restart
        ('H7', _at(9), 'norepinephrine', 0.3, 'mcg/kg/min', 'start'),
        ('H7', _at(9, 10), 'norepinephrine', 0.0, 'ml/hr', 'stop'),
        ('H7', _at(12), 'norepinephrine', 5.0, 'ml/hr', 'start'),
        ('H7', _at(13, 30), 'norepinephrine', 5.0, 'ml/hr', 'going'),
    ]
    meds = pl.DataFrame(
        [
            (stay, t, cat, dose, unit, action)
            for stay, cat, dose, unit in infusions
            for t, action in [(_at(9), 'start'), (_at(10, 30), 'going')]
        ] + restart,
        schema=['hospitalization_id', 'admin_dttm', 'med_category', 'med_dose',
                'med_dose_unit', 'mar_action_category'],
        orient='row',
    )
    vitals = pl.DataFrame({
        'hospitalization_id': WEIGHED,
        'recorded_dttm': [_at(8)] * len(WEIGHED),
        'vital_category': ['weight_kg'] * len(WEIGHED),
        'vital_value': [100.0] * len(WEIGHED),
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
    cols = ['hospitalization_id', 'norepi_epi_maxsum', 'dopa_max', 'sofa2_cv']
    return {row[0]: dict(zip(cols, row)) for row in rel.select(*cols).fetchall()}


def test_norepinephrine_in_mcg_per_min_is_scored_per_kg(cv_result):
    assert cv_result['H1']['norepi_epi_maxsum'] == pytest.approx(0.1)
    assert cv_result['H1']['sofa2_cv'] == 2


def test_dopamine_in_mcg_per_min_is_scored_per_kg(cv_result):
    assert cv_result['H2']['dopa_max'] == pytest.approx(10.0)
    assert cv_result['H2']['sofa2_cv'] == 2


def test_dose_already_per_kg_is_unchanged(cv_result):
    assert cv_result['H3']['norepi_epi_maxsum'] == pytest.approx(0.3)
    assert cv_result['H3']['sofa2_cv'] == 3


def test_failed_conversion_still_counts_as_another_vasopressor(cv_result):
    assert cv_result['H4']['norepi_epi_maxsum'] == pytest.approx(0.3)
    assert cv_result['H4']['sofa2_cv'] == 4


def test_failed_norepinephrine_dose_is_not_scored(cv_result):
    assert cv_result['H5']['norepi_epi_maxsum'] == 0
    assert cv_result['H5']['sofa2_cv'] is None


def test_failed_dopamine_dose_is_not_scored_but_counts_as_running(cv_result):
    assert cv_result['H6']['dopa_max'] == 0
    assert cv_result['H6']['sofa2_cv'] == 2


def test_dose_does_not_carry_across_a_failed_stop(cv_result):
    assert cv_result['H7']['norepi_epi_maxsum'] == 0
    assert cv_result['H7']['sofa2_cv'] is None
