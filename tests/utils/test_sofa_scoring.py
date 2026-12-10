"""SOFA-97 cardiovascular and respiratory scoring edge cases, for both implementations.

Each case is one patient's worst values; the scoring step is tested directly so the
expected points can be read off the SOFA-97 table.
"""

import pandas as pd
import polars as pl
import pytest

from clifpy.utils.sofa import _compute_sofa_from_extremal_values
from clifpy.utils.sofa_polars import DEVICE_RANK_DICT, _compute_sofa_scores

ID = "hospitalization_id"
NAN = float("nan")
NUMERIC = ["norepinephrine_mcg_kg_min", "epinephrine_mcg_kg_min", "dopamine_mcg_kg_min", "dobutamine_mcg_kg_min",
           "platelet_count", "bilirubin_total", "creatinine", "po2_arterial", "pao2_imputed", "map", "spo2",
           "fio2_set", "gcs_total", "device_rank"]

CASES = [  # id, worst values, component, expected points
    ("norepi_charted_0_map_75", {"norepinephrine_mcg_kg_min": 0.0, "map": 75}, "sofa_cv_97", 0),
    ("all_pressors_charted_0_map_65", {"norepinephrine_mcg_kg_min": 0.0, "epinephrine_mcg_kg_min": 0.0,
                                       "dopamine_mcg_kg_min": 0.0, "map": 65}, "sofa_cv_97", 1),
    ("norepi_0.05", {"norepinephrine_mcg_kg_min": 0.05}, "sofa_cv_97", 3),
    ("norepi_0.2", {"norepinephrine_mcg_kg_min": 0.2}, "sofa_cv_97", 4),
    ("dopamine_charted_0_map_75", {"dopamine_mcg_kg_min": 0.0, "map": 75}, "sofa_cv_97", 0),
    ("dopamine_3", {"dopamine_mcg_kg_min": 3.0}, "sofa_cv_97", 2),
    ("dopamine_10", {"dopamine_mcg_kg_min": 10.0}, "sofa_cv_97", 3),
    ("dopamine_charted_0_dobutamine_5", {"dopamine_mcg_kg_min": 0.0, "dobutamine_mcg_kg_min": 5.0}, "sofa_cv_97", 2),
    ("norepi_just_above_0", {"norepinephrine_mcg_kg_min": 0.001, "map": 75}, "sofa_cv_97", 3),
    ("epi_just_above_0", {"epinephrine_mcg_kg_min": 0.001, "map": 75}, "sofa_cv_97", 3),
    ("dopamine_just_above_0", {"dopamine_mcg_kg_min": 0.001, "map": 75}, "sofa_cv_97", 2),
    ("norepi_exactly_0.1", {"norepinephrine_mcg_kg_min": 0.1}, "sofa_cv_97", 3),
    ("dopamine_exactly_5", {"dopamine_mcg_kg_min": 5.0}, "sofa_cv_97", 2),
    # a null dose (never charted) must fall through to the MAP rule, alone or next to a dose of 0
    ("all_pressors_null_map_65", {"map": 65}, "sofa_cv_97", 1),
    ("all_pressors_null_map_75", {"map": 75}, "sofa_cv_97", 0),
    ("norepi_null_epi_0_map_65", {"epinephrine_mcg_kg_min": 0.0, "map": 65}, "sofa_cv_97", 1),
    ("norepi_null_dopamine_0_map_75", {"dopamine_mcg_kg_min": 0.0, "map": 75}, "sofa_cv_97", 0),
    ("norepi_null_epi_0.05", {"epinephrine_mcg_kg_min": 0.05, "map": 75}, "sofa_cv_97", 3),
    ("norepi_0_dobutamine_null_dopamine_3", {"norepinephrine_mcg_kg_min": 0.0, "dopamine_mcg_kg_min": 3.0},
     "sofa_cv_97", 2),
    ("pressors_0_map_null", {"norepinephrine_mcg_kg_min": 0.0, "dopamine_mcg_kg_min": 0.0}, "sofa_cv_97", None),
    ("dopamine_exactly_15", {"dopamine_mcg_kg_min": 15.0}, "sofa_cv_97", 3),
    ("dopamine_15.01", {"dopamine_mcg_kg_min": 15.01}, "sofa_cv_97", 4),
    ("epi_0.11", {"epinephrine_mcg_kg_min": 0.11}, "sofa_cv_97", 4),
    ("norepi_0.11", {"norepinephrine_mcg_kg_min": 0.11}, "sofa_cv_97", 4),
    ("map_exactly_70", {"map": 70.0}, "sofa_cv_97", 0),
    ("map_69.9", {"map": 69.9}, "sofa_cv_97", 1),
    # NaN (e.g. dose / weight_kg = 0/0) is missing, not the largest number
    ("norepi_nan_map_75", {"norepinephrine_mcg_kg_min": NAN, "map": 75}, "sofa_cv_97", 0),
    ("dopamine_nan_map_65", {"dopamine_mcg_kg_min": NAN, "map": 65}, "sofa_cv_97", 1),
    ("map_nan", {"map": NAN}, "sofa_cv_97", None),
    ("creatinine_nan", {"creatinine": NAN}, "sofa_renal", None),
    ("bilirubin_nan", {"bilirubin_total": NAN}, "sofa_liver", None),
    ("platelets_nan", {"platelet_count": NAN}, "sofa_coag", None),
    ("gcs_nan", {"gcs_total": NAN}, "sofa_cns", None),
    ("po2_nan_imv", {"po2_arterial": NAN, "fio2_set": 0.5, "device": "IMV"}, "sofa_resp", None),
    ("fio2_nan_imv", {"po2_arterial": 75, "fio2_set": NAN, "device": "IMV"}, "sofa_resp", None),
    ("pf_150_cpap", {"po2_arterial": 75, "fio2_set": 0.5, "device": "CPAP"}, "sofa_resp", 3),
    ("pf_80_cpap", {"po2_arterial": 40, "fio2_set": 0.5, "device": "CPAP"}, "sofa_resp", 4),
    ("pf_80_nippv", {"po2_arterial": 40, "fio2_set": 0.5, "device": "NIPPV"}, "sofa_resp", 4),
    ("pf_80_imv", {"po2_arterial": 40, "fio2_set": 0.5, "device": "IMV"}, "sofa_resp", 4),
    ("pf_150_imv", {"po2_arterial": 75, "fio2_set": 0.5, "device": "IMV"}, "sofa_resp", 3),
    ("pf_150_high_flow", {"po2_arterial": 75, "fio2_set": 0.5, "device": "High Flow NC"}, "sofa_resp", 2),
    ("pf_80_room_air", {"po2_arterial": 40, "fio2_set": 0.5, "device": "Room Air"}, "sofa_resp", 2),
    ("pf_250", {"po2_arterial": 125, "fio2_set": 0.5, "device": "Nasal Cannula"}, "sofa_resp", 2),
    ("pf_350", {"po2_arterial": 175, "fio2_set": 0.5, "device": "Room Air"}, "sofa_resp", 1),
    ("pf_150_nippv", {"po2_arterial": 75, "fio2_set": 0.5, "device": "NIPPV"}, "sofa_resp", 3),
    ("pf_150_device_null", {"po2_arterial": 75, "fio2_set": 0.5}, "sofa_resp", 2),
    ("pf_exactly_100_imv", {"po2_arterial": 50, "fio2_set": 0.5, "device": "IMV"}, "sofa_resp", 3),
    ("pf_exactly_200_imv", {"po2_arterial": 100, "fio2_set": 0.5, "device": "IMV"}, "sofa_resp", 2),
    ("pf_exactly_200_room_air", {"po2_arterial": 100, "fio2_set": 0.5, "device": "Room Air"}, "sofa_resp", 2),
    ("pf_exactly_300", {"po2_arterial": 150, "fio2_set": 0.5, "device": "IMV"}, "sofa_resp", 1),
    ("pf_exactly_400", {"po2_arterial": 200, "fio2_set": 0.5, "device": "Room Air"}, "sofa_resp", 0),
    ("pf_null_imv", {"device": "IMV"}, "sofa_resp", None),
]


def _score(impl: str, values: dict) -> pd.Series:
    row = {c: values.get(c) for c in NUMERIC}
    if "device" in values:
        row["device_rank"] = DEVICE_RANK_DICT[values["device"]]
    if impl == "polars":
        df = pl.DataFrame({ID: ["H1"], **{c: [v] for c, v in row.items()}},
                          schema_overrides={c: pl.Float64 for c in NUMERIC})
        if "device" in values:
            df = df.with_columns(pl.lit(values["device"]).alias("device_category"))
        return _compute_sofa_scores(df, ID).to_pandas().iloc[0]
    df = pd.DataFrame({ID: ["H1"], **{c: [v] for c, v in row.items()}}).astype({c: float for c in NUMERIC})
    return _compute_sofa_from_extremal_values(df, ID).iloc[0]


@pytest.mark.parametrize("impl", ["polars", "duckdb"])
@pytest.mark.parametrize("values, component, expected", [c[1:] for c in CASES], ids=[c[0] for c in CASES])
def test_sofa_97_points(impl, values, component, expected):
    got = _score(impl, values)[component]
    if expected is None:
        assert pd.isna(got)
    else:
        assert got == expected
