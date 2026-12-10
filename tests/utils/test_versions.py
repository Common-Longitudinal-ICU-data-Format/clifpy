"""Tests for the version helper (contract 4.1): ``clifpy.utils.versions``.

Known answers use real crosswalk entries (clif_2.1_to_3.0.yaml) and values the
normalizer derives (``IMV`` -> ``imv``). Source: the 2.1 and 3.0 schema
permissible values under clifpy/schemas.
"""

import logging

import duckdb
import polars as pl
import pytest

from clifpy.schemas import load_schema
from clifpy.utils.crosswalk import _permissible_map, load_crosswalk, normalize_category_value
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
    # 2 rows: shown as "<11" in the log (small cells); the exact count stays in the report.
    assert "Weird Device" in dev[0] and "Odd Mask" in dev[0] and "<11" in dev[0]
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


# --- review round 1 -------------------------------------------------------------------


def test_polars_distinct_scan_uses_streaming_engine(monkeypatch):
    calls = []
    real = pl.collect_all

    def spy(*args, **kwargs):
        calls.append(kwargs)
        return real(*args, **kwargs)

    monkeypatch.setattr(pl, "collect_all", spy)
    normalize_columns(_frame(["IMV"], "device_category").lazy(), "respiratory_support", ["device_category"])
    assert calls and all(k.get("engine") == "streaming" for k in calls)


def test_polars_mapping_is_a_when_then_chain_not_replace():
    out, _ = normalize_columns(_frame(["IMV", "High Flow NC"], "device_category").lazy(),
                               "respiratory_support", ["device_category"])
    plan = out.explain()
    assert "replace" not in plan
    assert "when" in plan


def test_categorical_column_stays_categorical():
    df = _frame(["IMV", "High Flow NC", None, "Weird Device"], "device_category").with_columns(
        pl.col("device_category").cast(pl.Categorical))
    out, _ = normalize_columns(df.lazy(), "respiratory_support", ["device_category"])
    got = out.collect()
    assert got.schema["device_category"] == pl.Categorical
    assert got["device_category"].cast(pl.String).to_list() == ["imv", "hfnc", None, "Weird Device"]


def test_enum_column_does_not_raise_and_comes_back_string():
    enum = pl.Enum(["IMV", "High Flow NC", "Weird Device"])
    df = _frame(["IMV", "High Flow NC", None, "Weird Device"], "device_category").with_columns(
        pl.col("device_category").cast(enum))
    out, _ = normalize_columns(df.lazy(), "respiratory_support", ["device_category"])
    got = out.collect()
    assert got.schema["device_category"] == pl.String
    assert got["device_category"].to_list() == ["imv", "hfnc", None, "Weird Device"]


# Spellings that pass 2.1 validation (it lowercases and strips) but differ from the YAML key.
VARIANTS = [
    ("respiratory_support", "device_category", "High Flow NC ", "hfnc"),
    ("respiratory_support", "device_category", "high flow nc", "hfnc"),
    ("respiratory_support", "device_category", "HIGH FLOW NC", "hfnc"),
    ("respiratory_support", "mode_category", "pressure support/cpap", "ps_or_cpap"),
    ("hospitalization", "discharge_category", "skilled nursing facility (snf)", "snf"),
    ("hospitalization", "discharge_category", " Psychiatric hospital", "mental_health_hosp"),
    ("medication_admin_continuous", "med_group", "vasoactives ", "vasoactive"),
    ("medication_admin_intermittent", "med_group", "Vasopressor", "vasoactive"),
    ("patient", "language_category", "unknown or na", "unknown"),
    ("labs", "lab_specimen_category", "Blood/Plasma/Serum", "plasma_blood"),
]


@pytest.mark.parametrize("table,col,old,new", VARIANTS)
def test_case_and_space_variant_maps_like_its_yaml_key(table, col, old, new):
    out, report = normalize_columns(_frame([old], col), table, [col])
    assert out[col].to_list() == [new]
    assert report[col]["unresolved"] == [] and report[col]["ambiguous"] == []
    assert report[col]["n_values_converted"] == 1


@pytest.mark.parametrize("table,col,old,candidates", [
    ("medication_admin_continuous", "med_category", "Albumin", ["albumin_5", "albumin_25"]),
    ("medication_admin_continuous", "med_category", "sodium bicarbonate",
     ["sodium_bicarbonate_150_meq", "sodium_bicarbonate_other"]),
    ("respiratory_support", "mode_category", "blow by", []),
])
def test_unresolved_variant_left_unchanged_and_ambiguous_with_candidates(table, col, old, candidates):
    out, report = normalize_columns(_frame([old, old], col), table, [col])
    assert out[col].to_list() == [old, old]
    assert report[col]["unresolved"] == []
    assert [(a["original"], a["count"], a["candidates"]) for a in report[col]["ambiguous"]] == [
        (old, 2, candidates)]


def test_yaml_keys_stay_distinct_and_off_the_30_lists_after_normalizing():
    # The variant lookup relies on this: no two keys in a column normalize alike, and no
    # normalized key is a 3.0 value (else a 3.0 value would be redirected).
    cw = load_crosswalk()
    for table in set(cw["renames"]) | set(cw["unresolved"]):
        allowed = _permissible_map(load_schema(table, "3.0"))
        for col in set(cw["renames"].get(table, {})) | set(cw["unresolved"].get(table, {})):
            keys = [*cw["renames"].get(table, {}).get(col, {}), *cw["unresolved"].get(table, {}).get(col, {})]
            norm = [normalize_category_value(k) for k in keys]
            assert len(set(norm)) == len(norm), (table, col)
            assert not set(norm) & set(allowed.get(col, [])), (table, col)


@pytest.mark.parametrize("name", ["respiratory_suport", "Respiratory_Support", "respiratory_support "])
def test_unknown_table_name_raises_naming_it(name):
    with pytest.raises(ValueError, match="respiratory_suport|Respiratory_Support|respiratory_support "):
        normalize_columns(_frame(["IMV"], "device_category"), name, ["device_category"])


def test_ecmo_mcs_raises_needs_adapter():
    with pytest.raises(ValueError, match="ecmo_mcs.*adapter"):
        normalize_columns(_frame(["Impella"], "device_category"), "ecmo_mcs", ["device_category"])


@pytest.mark.parametrize("table,col", [
    ("respiratory_support", "device_name"),           # free-text column, no 3.0 list
    ("crrt_therapy", "crrt_mode_category"),           # renamed to mode_category in 3.0; no column map
])
def test_column_without_30_list_raises_before_any_scan(monkeypatch, table, col):
    def no_scan(*a, **k):
        raise AssertionError("scanned the table before checking the column")

    monkeypatch.setattr(pl, "collect_all", no_scan)
    df = _frame(["x"], col)
    for src in (df, df.lazy()):
        with pytest.raises(ValueError, match=col):
            normalize_columns(src, table, [col])


def test_30_table_names_accepted():
    out, report = normalize_columns(_frame(["CVVHDF", "ihd", None], "mode_category"),
                                    "renal_replacement_therapy", ["mode_category"])
    assert out["mode_category"].to_list() == ["cvvhdf", "ihd", None]
    assert report["mode_category"]["unresolved"] == []
    out, report = normalize_columns(_frame(["Impella", "centrimag"], "device_category"), "mcs", ["device_category"])
    assert out["device_category"].to_list() == ["impella", "centrimag"]


def test_crrt_therapy_uses_renal_replacement_therapy_list():
    out, report = normalize_columns(_frame(["CVVHDF"], "mode_category"), "crrt_therapy", ["mode_category"])
    assert out["mode_category"].to_list() == ["cvvhdf"]


def test_valid_30_value_not_reported_or_warned(clifpy_caplog):
    out, report = normalize_columns(_frame(["mL", "occurrences", None], "output_unit"), "output", ["output_unit"])
    assert out["output_unit"].to_list() == ["mL", "occurrences", None]
    assert report["output_unit"]["unresolved"] == [] and report["output_unit"]["ambiguous"] == []
    assert _warnings(clifpy_caplog) == []


def test_warning_masks_small_counts_but_report_keeps_them(clifpy_caplog):
    big = ["Big Device"] * 11
    _, report = normalize_columns(_frame(["Weird Device"] * 3 + big, "device_category"),
                                  "respiratory_support", ["device_category"])
    (msg,) = [w.getMessage() for w in _warnings(clifpy_caplog)]
    assert "'Weird Device' (<11 rows)" in msg and "(3 rows" not in msg
    assert "'Big Device' (11 rows)" in msg
    assert {u["original"]: u["count"] for u in report["device_category"]["unresolved"]} == {
        "Weird Device": 3, "Big Device": 11}


def test_warning_lists_at_most_20_values(clifpy_caplog):
    vals = [f"Odd {i:02d}" for i in range(25)]
    _, report = normalize_columns(_frame(vals, "device_category"), "respiratory_support", ["device_category"])
    (msg,) = [w.getMessage() for w in _warnings(clifpy_caplog)]
    assert "and 5 more" in msg
    assert sum(f"'Odd {i:02d}'" in msg for i in range(25)) == 20
    assert len(report["device_category"]["unresolved"]) == 25


def test_long_value_cut_to_60_chars_in_warning(clifpy_caplog):
    long = "Y" * 100
    normalize_columns(_frame([long], "device_category"), "respiratory_support", ["device_category"])
    (msg,) = [w.getMessage() for w in _warnings(clifpy_caplog)]
    assert "Y" * 60 in msg and "Y" * 61 not in msg


# --- total bilirubin: the helper and clifpy/utils/_bilirubin.py must agree ---

_LABS_COLS = ["lab_category", "lab_specimen_category"]


def _labs(rows):
    return pl.DataFrame({"id": list(range(len(rows))), "lab_category": [r[0] for r in rows],
                         "lab_specimen_category": [r[1] for r in rows]},
                        schema_overrides={"lab_specimen_category": pl.String})


def _scored_ids(df):
    """ids that _bilirubin.py scores as blood total bilirubin."""
    from clifpy.utils._bilirubin import normalize_bilirubin_polars
    return normalize_bilirubin_polars(df).filter(pl.col("lab_category") == "bilirubin_total")["id"].to_list()


def test_bilirubin_terms_match_the_bilirubin_module():
    from clifpy.utils._bilirubin import BILIRUBIN_BLOOD_SPECIMEN, BILIRUBIN_INPUT_CATEGORIES
    out, report = normalize_columns(_labs([("bilirubin_total", "blood/plasma/serum")]), "labs", _LABS_COLS)
    row = out.row(0, named=True)
    assert {"bilirubin_total", row["lab_category"]} == set(BILIRUBIN_INPUT_CATEGORIES)
    assert row["lab_specimen_category"] == BILIRUBIN_BLOOD_SPECIMEN
    labs_30 = _permissible_map(load_schema("labs", "3.0"))["lab_category"]
    assert row["lab_category"] in labs_30 and "bilirubin_total" not in labs_30
    assert not report["lab_category"]["ambiguous"] and not report["lab_category"]["unresolved"]


def test_bilirubin_21_and_30_rows_are_scored_the_same_after_the_helper():
    v21 = _labs([("bilirubin_total", "blood/plasma/serum"), ("bilirubin_total", None),
                 ("bilirubin_conjugated", "blood/plasma/serum")])
    v30 = _labs([("bilirubin", "plasma_blood"), ("bilirubin", None), ("bilirubin_conjugated", "plasma_blood")])
    out21, _ = normalize_columns(v21, "labs", _LABS_COLS)
    out30, _ = normalize_columns(v30, "labs", _LABS_COLS)
    assert out21.equals(out30)
    assert _scored_ids(out21) == _scored_ids(v21) == _scored_ids(v30) == [0, 1]


def test_body_fluid_bilirubin_is_never_made_total_bilirubin(clifpy_caplog):
    v30 = _labs([("bilirubin", "peritoneal"), ("bilirubin", "pleural"), ("bilirubin", "plasma_blood")])
    out, _ = normalize_columns(v30, "labs", _LABS_COLS)
    assert out.equals(v30)  # the helper leaves 3.0 rows alone; the specimen filter stays in _bilirubin.py
    assert _scored_ids(out) == [2]
    # 2.1 'other' has no 3.0 specimen: reported, not mapped to plasma_blood, so the row is not scored
    v21 = _labs([("bilirubin_total", "other")])
    clifpy_caplog.clear()
    out, report = normalize_columns(v21, "labs", _LABS_COLS)
    assert out["lab_specimen_category"].to_list() == ["other"]
    assert [a["original"] for a in report["lab_specimen_category"]["ambiguous"]] == ["other"]
    assert "lab_specimen_category" in clifpy_caplog.text
    assert _scored_ids(out) == []


def test_bilirubin_needs_the_specimen_column_normalized_too():
    # lab_category alone gives 'bilirubin' next to a 2.1 specimen, which _bilirubin.py reads as body fluid
    out, _ = normalize_columns(_labs([("bilirubin_total", "blood/plasma/serum")]), "labs", ["lab_category"])
    assert _scored_ids(out) == []
