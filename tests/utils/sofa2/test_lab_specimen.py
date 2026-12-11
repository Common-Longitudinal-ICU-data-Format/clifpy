"""SOFA-2 labs count blood samples only.

In CLIF 3.0 the sample type lives in `lab_specimen_category`: `creatinine` may be
urine, peritoneal or pleural fluid, `potassium` may be urine, and `bilirubin`
holds body-fluid samples next to blood. Every lab-reading subscore keeps a row only
when its specimen is `plasma_blood` or not recorded; tables without the column
score exactly as before.
"""

import duckdb
import pytest

from clifpy.utils.sofa2._utils import SOFA2Config, _agg_labs, _blood_labs
from clifpy.utils.sofa2._kidney import _calculate_kidney_subscore
from clifpy.utils.sofa2._hemo import _calculate_hemo_subscore
from clifpy.utils.sofa2._liver import _calculate_liver_subscore
from clifpy.utils.sofa2._resp import _calculate_resp_subscore

T = "TIMESTAMPTZ '2024-01-01 10:00:00+00'"


def _cohort(start='2024-01-01 00:00:00+00', end='2024-01-02 00:00:00+00'):
    return duckdb.sql(f"""
        FROM (VALUES ('H1')) v(hospitalization_id)
        SELECT hospitalization_id
            , start_dttm: TIMESTAMPTZ '{start}'
            , end_dttm: TIMESTAMPTZ '{end}'
    """)


def _labs(rows, with_specimen=True):
    """rows: (lab_category, value, specimen). One stay, all at 10:00 UTC."""
    values = ', '.join(
        f"('H1', {T}, '{c}', {v}::DOUBLE, {'NULL' if s is None else repr(s)}::VARCHAR)"
        for c, v, s in rows
    )
    rel = duckdb.sql(f"""
        FROM (VALUES {values})
            v(hospitalization_id, lab_collect_dttm, lab_category, lab_value_numeric, lab_specimen_category)
    """)
    if not with_specimen:
        rel = rel.select('hospitalization_id, lab_collect_dttm, lab_category, lab_value_numeric')
    return rel


def _empty_crrt():
    return duckdb.sql(f"""
        FROM (VALUES ('H1', {T})) v(hospitalization_id, recorded_dttm) WHERE false
    """)


def _one(rel, col):
    vals = rel.select(col).fetchall()
    assert len(vals) == 1, f'{len(vals)} windows'
    return vals[0][0]


# Known non-blood specimens: CLIF 3.0 (urine, peritoneal, pleural, bal) and CLIF 2.1
# (urine, csf, other). Everything else, including either version's blood spelling,
# a missing value or an unexpected spelling, is kept.
KEPT = ['plasma_blood', ' PLASMA_BLOOD ', 'blood/plasma/serum', 'serum', None, '']
DROPPED = ['urine', ' Urine ', 'pleural', 'peritoneal', 'bal', 'csf', 'CSF', 'other']
SPECIMENS = KEPT + DROPPED


def test_blood_labs_keeps_blood_and_missing():
    rel = _labs([('creatinine', 1.0, s) for s in SPECIMENS])
    kept = _blood_labs(rel)
    assert kept.columns == rel.columns
    assert sorted(kept.select('lab_specimen_category').fetchall(), key=str) == sorted(
        [(s,) for s in KEPT], key=str)


def test_blood_labs_without_specimen_column_is_unchanged():
    rel = _labs([('creatinine', 1.0, 'urine'), ('creatinine', 2.0, None)], with_specimen=False)
    kept = _blood_labs(rel)
    assert kept.columns == rel.columns
    assert sorted(kept.fetchall()) == sorted(rel.fetchall())


def test_blood_labs_drops_rows_without_a_value():
    rel = _labs([('creatinine', 1.0, 'plasma_blood'), ('creatinine', 'NULL', 'plasma_blood'),
                 ('creatinine', 'NULL', None)])
    assert _blood_labs(rel).select('lab_value_numeric').fetchall() == [(1.0,)]


def test_blood_labs_drops_rows_without_a_value_when_no_specimen_column():
    rel = _labs([('creatinine', 1.0, None), ('creatinine', 'NULL', None)], with_specimen=False)
    assert _blood_labs(rel).select('lab_value_numeric').fetchall() == [(1.0,)]


def test_blood_labs_non_varchar_null_column():
    rel = duckdb.sql(f"""
        FROM (VALUES ('H1', {T}, 'creatinine', 1.0), ('H1', {T}, 'creatinine', 2.0))
            v(hospitalization_id, lab_collect_dttm, lab_category, lab_value_numeric)
        SELECT *, lab_specimen_category: CAST(NULL AS INTEGER)
    """)
    assert len(_blood_labs(rel).fetchall()) == 2


def test_blood_labs_is_idempotent():
    rel = _labs([('creatinine', 1.0, s) for s in SPECIMENS])
    assert sorted(_blood_labs(_blood_labs(rel)).fetchall(), key=str) == sorted(
        _blood_labs(rel).fetchall(), key=str)


def test_urine_creatinine_does_not_score_kidney():
    labs = _labs([('creatinine', 1.0, 'plasma_blood'), ('creatinine', 80.0, 'urine')])
    out = _calculate_kidney_subscore(_cohort(), labs, _empty_crrt(), SOFA2Config())
    assert _one(out, 'creatinine') == 1.0
    assert _one(out, 'sofa2_kidney') == 0


def test_2_1_blood_spelling_scores_kidney():
    labs = _labs([('creatinine', 2.5, 'blood/plasma/serum'), ('creatinine', 80.0, 'urine')])
    out = _calculate_kidney_subscore(_cohort(), labs, _empty_crrt(), SOFA2Config())
    assert _one(out, 'creatinine') == 2.5
    assert _one(out, 'sofa2_kidney') == 2


def test_urine_potassium_does_not_meet_rrt_criteria():
    labs = _labs([
        ('creatinine', 1.5, 'plasma_blood'),
        ('potassium', 4.0, 'plasma_blood'),
        ('potassium', 7.0, 'urine'),
    ])
    out = _calculate_kidney_subscore(_cohort(), labs, _empty_crrt(), SOFA2Config())
    assert _one(out, 'sofa2_kidney') == 1


def test_pleural_bilirubin_does_not_score_liver():
    labs = _labs([('bilirubin', 1.0, 'plasma_blood'), ('bilirubin', 3.5, 'pleural')])
    out = _calculate_liver_subscore(_cohort(), labs, SOFA2Config())
    assert _one(out, 'sofa2_liver') == 0


# A 3.0-named bilirubin that the blood rule keeps scores like any other blood lab:
# a blank, padded or 2.1-spelled specimen is blood (or not recorded), not body fluid.
BILI_KEPT_SPELLINGS = ['', '  ', ' plasma_blood ', 'blood/plasma/serum']


@pytest.mark.parametrize('specimen', BILI_KEPT_SPELLINGS)
def test_bilirubin_3_0_name_with_kept_specimen_scores_liver(specimen):
    labs = _labs([('bilirubin', 3.5, specimen)])
    assert _one(_calculate_liver_subscore(_cohort(), labs, SOFA2Config()), 'sofa2_liver') == 2


@pytest.mark.parametrize('specimen', BILI_KEPT_SPELLINGS)
def test_agg_labs_bilirubin_3_0_name_with_kept_specimen(specimen):
    labs = _labs([('bilirubin', 3.5, specimen)])
    assert _one(_agg_labs(_cohort(), labs), 'bilirubin_total') == 3.5


def test_blood_bilirubin_3_0_name_scores_liver():
    labs = _labs([('bilirubin', 3.5, 'plasma_blood')])
    out = _calculate_liver_subscore(_cohort(), labs, SOFA2Config())
    assert _one(out, 'sofa2_liver') == 2


def test_urine_platelets_do_not_lower_hemo():
    labs = _labs([('platelet_count', 200.0, 'plasma_blood'), ('platelet_count', 20.0, 'urine')])
    out = _calculate_hemo_subscore(_cohort(), labs, SOFA2Config())
    assert _one(out, 'sofa2_hemo') == 0


def test_agg_labs_ignores_non_blood_rows():
    labs = _labs([('creatinine', 1.0, 'plasma_blood'), ('creatinine', 80.0, 'urine')])
    assert _one(_agg_labs(_cohort(), labs), 'creatinine') == 1.0


def test_resp_ignores_non_blood_pao2():
    # IMV at FiO2 0.5 with blood PaO2 200 and 250 (P/F > 300 → 0); a pleural
    # "PaO2" of 50 at the same time would read as P/F 100 on advanced support.
    cohort = _cohort('2024-01-01 08:00:00+00', '2024-01-02 08:00:00+00')
    resp = duckdb.sql(f"""
        FROM (VALUES ('H1', {T}, 'imv', 0.5::DOUBLE, NULL::DOUBLE, NULL::VARCHAR))
            v(hospitalization_id, recorded_dttm, device_category, fio2_set, lpm_set, mode_category)
    """)
    labs = duckdb.sql(f"""
        FROM (VALUES
            ('H1', {T}, 'po2_arterial', 200.0, 'plasma_blood'),
            ('H1', TIMESTAMPTZ '2024-01-01 14:00:00+00', 'po2_arterial', 250.0, 'plasma_blood'),
            ('H1', {T}, 'po2_arterial', 50.0, 'pleural'))
            v(hospitalization_id, lab_collect_dttm, lab_category, lab_value_numeric, lab_specimen_category)
    """)
    vitals = duckdb.sql(f"""
        FROM (VALUES ('H1', {T}, 'spo2', 99.0::DOUBLE))
            v(hospitalization_id, recorded_dttm, vital_category, vital_value) WHERE false
    """)
    ecmo = duckdb.sql(f"""
        FROM (VALUES ('H1', {T}, NULL::VARCHAR, NULL::VARCHAR))
            v(hospitalization_id, recorded_dttm, mcs_group, ecmo_configuration_category) WHERE false
    """)
    out = _calculate_resp_subscore(cohort, resp, labs, vitals, ecmo, SOFA2Config())
    assert _one(out, 'sofa2_resp') == 0


def _labs_int_null_specimen(rows):
    """CLIF 2.1 demo shape: lab_specimen_category present but all NULL and typed INTEGER."""
    values = ', '.join(f"('H1', {T}, '{c}', {v}::DOUBLE)" for c, v in rows)
    return duckdb.sql(f"""
        FROM (VALUES {values}) v(hospitalization_id, lab_collect_dttm, lab_category, lab_value_numeric)
        SELECT *, lab_specimen_category: CAST(NULL AS INTEGER)
    """)


def test_liver_scores_with_integer_null_specimen_column():
    labs = _labs_int_null_specimen([('bilirubin_total', 3.5)])
    assert _one(_calculate_liver_subscore(_cohort(), labs, SOFA2Config()), 'sofa2_liver') == 2


def test_agg_labs_with_integer_null_specimen_column():
    labs = _labs_int_null_specimen([('bilirubin_total', 3.5), ('creatinine', 1.0)])
    assert _one(_agg_labs(_cohort(), labs), 'bilirubin_total') == 3.5
