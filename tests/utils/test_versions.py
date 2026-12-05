"""Tests for the version helper (contract 4.1): ``clifpy.utils.versions``.

Known answers use real crosswalk entries (clif_2.1_to_3.0.yaml) and values the
normalizer derives (``IMV`` -> ``imv``). Source: the 2.1 and 3.0 schema
permissible values under clifpy/schemas.
"""

import logging

import duckdb
import polars as pl
import pytest

from clifpy.utils.versions import (
    TABLE_MAP_2_1_TO_3_0,
    TABLES_NEEDING_ADAPTER,
    normalize_columns,
)

# (table, column, 2.1 spelling, 3.0 spelling, rule)
KNOWN = [
    # curated renames in the YAML
    ("hospitalization", "discharge_category", "Skilled Nursing Facility (SNF)", "snf", "yaml rename"),
    ("hospitalization", "discharge_category", "Psychiatric Hospital", "mental_health_hosp", "yaml rename"),
    ("respiratory_support", "device_category", "High Flow NC", "hfnc", "yaml rename"),
    ("respiratory_support", "mode_category", "Pressure Support/CPAP", "ps_or_cpap", "yaml rename"),
    # derived by normalize_category_value
    ("respiratory_support", "device_category", "IMV", "imv", "normalizer"),
    ("respiratory_support", "device_category", "Room Air", "room_air", "normalizer"),
    ("hospitalization", "discharge_category", "Home", "home", "normalizer"),
]


def _frame(table_col_values, col):
    return pl.DataFrame({"id": list(range(len(table_col_values))), col: table_col_values,
                         "other": [f"keep{i}" for i in range(len(table_col_values))]})


def _duck(df):
    con = duckdb.connect()
    con.register("src_arrow", df.to_arrow())
    con.execute("CREATE TABLE src AS SELECT * FROM src_arrow")
    return con.table("src")


def _vals(out, col):
    """Column values of any supported output kind, in id order."""
    if isinstance(out, pl.LazyFrame):
        out = out.collect()
    if isinstance(out, pl.DataFrame):
        return out.sort("id")[col].to_list()
    return [r[0] for r in out.order("id").project(col).fetchall()]


@pytest.fixture
def clifpy_caplog(caplog):
    # setup_logging sets propagate=False on "clifpy"; attach the handler directly.
    lg = logging.getLogger("clifpy")
    # Only when it does not propagate, else every record would be captured twice.
    attach = not lg.propagate
    if attach:
        lg.addHandler(caplog.handler)
    caplog.set_level(logging.DEBUG, logger="clifpy")
    yield caplog
    if attach:
        lg.removeHandler(caplog.handler)


def _warnings(caplog):
    return [r for r in caplog.records if r.levelno == logging.WARNING and r.name.startswith("clifpy")]


@pytest.mark.parametrize("table,col,old,new,rule", KNOWN)
def test_known_answer_21_value_becomes_30(table, col, old, new, rule):
    out, report = normalize_columns(_frame([old], col), table, [col])
    assert out[col].to_list() == [new], rule
    assert report[col]["n_values_converted"] == 1
    assert report[col]["unresolved"] == [] and report[col]["ambiguous"] == []


def test_30_value_unchanged_and_not_counted():
    out, report = normalize_columns(_frame(["snf", "home"], "discharge_category"),
                                    "hospitalization", ["discharge_category"])
    assert out["discharge_category"].to_list() == ["snf", "home"]
    assert report["discharge_category"]["n_values_converted"] == 0


def test_null_stays_null_and_other_columns_untouched():
    src = _frame(["IMV", None, "Room Air"], "device_category")
    out, _ = normalize_columns(src, "respiratory_support", ["device_category"])
    assert out["device_category"].to_list() == ["imv", None, "room_air"]
    assert out["id"].to_list() == [0, 1, 2]
    assert out["other"].to_list() == ["keep0", "keep1", "keep2"]
    assert out.height == 3


def test_unknown_value_unchanged_not_lowercased_and_reported(clifpy_caplog):
    src = _frame(["Weird Device", "IMV", "Weird Device"], "device_category")
    out, report = normalize_columns(src, "respiratory_support", ["device_category"])
    assert out["device_category"].to_list() == ["Weird Device", "imv", "Weird Device"]
    unresolved = report["device_category"]["unresolved"]
    assert [(u["original"], u["count"]) for u in unresolved] == [("Weird Device", 2)]


def test_parity_21_and_30_spelling_give_identical_output():
    old = [k[2] for k in KNOWN if k[1] == "device_category"] + [None]
    new = [k[3] for k in KNOWN if k[1] == "device_category"] + [None]
    out_old, _ = normalize_columns(_frame(old, "device_category"), "respiratory_support", ["device_category"])
    out_new, _ = normalize_columns(_frame(new, "device_category"), "respiratory_support", ["device_category"])
    assert out_old["device_category"].to_list() == out_new["device_category"].to_list() == new
    # same on a column that needs yaml renames
    old = ["Skilled Nursing Facility (SNF)", "Psychiatric Hospital", "Home"]
    new = ["snf", "mental_health_hosp", "home"]
    a, _ = normalize_columns(_frame(old, "discharge_category"), "hospitalization", ["discharge_category"])
    b, _ = normalize_columns(_frame(new, "discharge_category"), "hospitalization", ["discharge_category"])
    assert a["discharge_category"].to_list() == b["discharge_category"].to_list() == new


def test_dataframe_lazyframe_and_duckdb_give_same_values():
    vals = ["IMV", "High Flow NC", None, "Weird Device", "room_air"]
    df = _frame(vals, "device_category")
    expected = ["imv", "hfnc", None, "Weird Device", "room_air"]
    args = ("respiratory_support", ["device_category"])

    out_df, rep_df = normalize_columns(df, *args)
    out_lf, rep_lf = normalize_columns(df.lazy(), *args)
    out_db, rep_db = normalize_columns(_duck(df), *args)

    assert isinstance(out_df, pl.DataFrame)
    assert isinstance(out_lf, pl.LazyFrame)  # still lazy
    assert isinstance(out_db, duckdb.DuckDBPyRelation)
    for out in (out_df, out_lf, out_db):
        assert _vals(out, "device_category") == expected
    assert rep_df == rep_lf == rep_db


def test_other_columns_and_row_count_unchanged_lazy_and_duckdb():
    df = _frame(["IMV", "Room Air", "IMV"], "device_category")
    out_lf, _ = normalize_columns(df.lazy(), "respiratory_support", ["device_category"])
    got = out_lf.collect()
    assert got["other"].to_list() == df["other"].to_list() and got["id"].to_list() == [0, 1, 2]
    out_db, _ = normalize_columns(_duck(df), "respiratory_support", ["device_category"])
    assert out_db.count("*").fetchone()[0] == 3
    assert _vals(out_db, "other") == df["other"].to_list()


def test_unknown_gives_exactly_one_warning_per_column(clifpy_caplog):
    df = pl.DataFrame({
        "id": [0, 1, 2, 3],
        "device_category": ["Weird Device", "Weird Device", "Odd Mask", "IMV"],
        "mode_category": ["Strange Mode", "SIMV", "SIMV", "SIMV"],
    })
    out, _ = normalize_columns(df, "respiratory_support", ["device_category", "mode_category"])
    warns = _warnings(clifpy_caplog)
    assert len(warns) == 2
    dev = [w.getMessage() for w in warns if "device_category" in w.getMessage()]
    mode = [w.getMessage() for w in warns if "mode_category" in w.getMessage()]
    assert len(dev) == 1 and len(mode) == 1
    assert "Weird Device" in dev[0] and "Odd Mask" in dev[0] and "2" in dev[0]
    assert "Strange Mode" in mode[0]
    assert out["device_category"].to_list()[:3] == ["Weird Device", "Weird Device", "Odd Mask"]


def test_no_warning_when_all_values_resolve(clifpy_caplog):
    normalize_columns(_frame(["IMV", "Room Air", None], "device_category"),
                      "respiratory_support", ["device_category"])
    assert _warnings(clifpy_caplog) == []


@pytest.mark.parametrize("kind", ["df", "lazy", "duckdb"])
def test_missing_column_raises_naming_it(kind):
    df = _frame(["IMV"], "device_category")
    src = {"df": df, "lazy": df.lazy(), "duckdb": _duck(df)}[kind]
    with pytest.raises((KeyError, ValueError), match="mode_category"):
        normalize_columns(src, "respiratory_support", ["device_category", "mode_category"])


def test_q9_corynebacterium_left_unchanged_and_reported_ambiguous(clifpy_caplog):
    src = _frame(["corynebacterium_diptheriae", "clostridium_difficile", "corynebacterium_diptheriae"],
                 "organism_category")
    out, report = normalize_columns(src, "microbiology_culture", ["organism_category"])
    assert out["organism_category"].to_list() == [
        "corynebacterium_diptheriae", "clostridioides_difficile", "corynebacterium_diptheriae"]
    amb = report["organism_category"]["ambiguous"]
    assert [(a["original"], a["count"]) for a in amb] == [("corynebacterium_diptheriae", 2)]
    assert report["organism_category"]["n_values_converted"] == 1


def test_existing_unresolved_entry_albumin_left_unchanged_and_ambiguous():
    src = _frame(["albumin", "norepinephrine"], "med_category")
    out, report = normalize_columns(src, "medication_admin_continuous", ["med_category"])
    assert out["med_category"].to_list() == ["albumin", "norepinephrine"]
    assert [a["original"] for a in report["med_category"]["ambiguous"]] == ["albumin"]


def test_table_map_constants():
    assert TABLE_MAP_2_1_TO_3_0 == {"crrt_therapy": "renal_replacement_therapy", "ecmo_mcs": "mcs"}
    assert TABLES_NEEDING_ADAPTER == frozenset({"ecmo_mcs"})


def test_source_is_not_modified():
    df = _frame(["IMV", "High Flow NC"], "device_category")
    before = df.clone()
    normalize_columns(df, "respiratory_support", ["device_category"])
    assert df.equals(before)

    rel = _duck(df)
    out, _ = normalize_columns(rel, "respiratory_support", ["device_category"])
    out.fetchall()
    assert _vals(rel, "device_category") == ["IMV", "High Flow NC"]
