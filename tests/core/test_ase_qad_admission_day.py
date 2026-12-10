"""Regression test for admission-day antimicrobial clipping in ASE QAD (DATE vs TIMESTAMP).

Bug
---
``QAD_QUERY`` restricts antimicrobial administrations to the hospitalization with::

    AND a.med_admin_day >= h.admission_dttm
    AND a.med_admin_day <= h.discharge_dttm

``med_admin_day`` is a DATE while ``admission_dttm`` is a TIMESTAMP. DuckDB casts the
DATE to midnight for the comparison, so *every antimicrobial administered on the
admission calendar day was silently dropped* unless the patient was admitted at
exactly 00:00. For the canonical sepsis presentation (ED admission mid-day, first
antibiotic dose that same day), this shifted the QAD run start by one day and made
exactly-4-day courses fail the >=4 QAD criterion — and could erase the QAD anchor
entirely.

Fixed by comparing dates: ``a.med_admin_day >= DATE(h.admission_dttm)``.

These tests execute ``QAD_QUERY`` directly against minimal registered tables so the
scenario is exact and fast (no file I/O, no table loaders).
"""

from datetime import date, datetime

import duckdb
import pandas as pd
import pytest

from clifpy.utils.ase import QAD_QUERY


def _run_qad(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    return con.execute(QAD_QUERY).fetchdf()


def _register(con, hospitalizations, antibiotics, blood_cultures):
    con.register("hospitalizations", hospitalizations)
    con.register("antibiotics", antibiotics)
    con.register("blood_cultures", blood_cultures)


def _tables(admission_time: datetime):
    """One patient: blood culture + 4 consecutive daily IV antibiotic days
    starting on the admission calendar day. Meets ASE presumed infection
    (4 QADs anchored in the culture window) per CDC toolkit Fig 2/4."""
    hosp = pd.DataFrame(
        {
            "hospitalization_id": ["H1"],
            "patient_id": ["P1"],
            "admission_dttm": [admission_time],
            "discharge_dttm": [datetime(2024, 3, 12, 11, 0)],
            "discharge_category": ["home"],
        }
    )
    abx = pd.DataFrame(
        {
            "hospitalization_id": ["H1"] * 4,
            "med_category": ["cefepime"] * 4,
            "med_admin_day": [
                date(2024, 3, 5),  # admission calendar day
                date(2024, 3, 6),
                date(2024, 3, 7),
                date(2024, 3, 8),
            ],
            "is_iv_im": [1, 1, 1, 1],
        }
    )
    cultures = pd.DataFrame(
        {
            "hospitalization_id": ["H1"],
            "bc_id": [1],
            "culture_time": [datetime(2024, 3, 5, 15, 0)],
            "culture_day": [date(2024, 3, 5)],
        }
    )
    return hosp, abx, cultures


@pytest.mark.parametrize(
    "admission_time",
    [
        pytest.param(datetime(2024, 3, 5, 14, 30), id="mid-day admission (bug case)"),
        pytest.param(datetime(2024, 3, 5, 0, 0), id="midnight admission (always worked)"),
    ],
)
def test_admission_day_antibiotics_count_toward_qad(admission_time):
    """First antibiotic dose on the admission calendar day must count as QAD 1
    regardless of the admission time of day."""
    con = duckdb.connect()
    _register(con, *_tables(admission_time))
    out = _run_qad(con)

    assert len(out) == 1, "expected one evaluated blood culture"
    row = out.iloc[0]
    assert row["qad_days"] == 4, (
        f"admission-day dose dropped: qad_days={row['qad_days']} "
        f"(admission at {admission_time})"
    )
    assert row["meets_qad_criteria"] == 1
    assert pd.Timestamp(row["qad_start_day"]).date() == date(2024, 3, 5)


def test_discharge_day_antibiotics_still_count():
    """Symmetric guard: a dose on the discharge calendar day (before the
    discharge timestamp's midnight cast could bite) is retained."""
    hosp, abx, cultures = _tables(datetime(2024, 3, 5, 14, 30))
    # move last dose to the discharge calendar day
    abx.loc[3, "med_admin_day"] = date(2024, 3, 12)
    # doses now 3/5, 3/6, 3/7, 3/12 -> run of 3 from anchor (gap > 1 day breaks)
    con = duckdb.connect()
    _register(con, hosp, abx, cultures)
    out = _run_qad(con)
    assert len(out) == 1
    # the 3/12 dose must not be dropped by the discharge-side comparison:
    # it forms its own covered day, but the initial consecutive run is 3
    assert out.iloc[0]["qad_days"] == 3
    assert out.iloc[0]["meets_qad_criteria"] == 0
