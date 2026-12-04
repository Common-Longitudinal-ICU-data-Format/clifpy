"""Generate a 2.1 -> 3.0 structural crosswalk spreadsheet.

Reads the two versioned schema folders and the existing value-rename YAML,
emits an xlsx with four sheets:

  tables           - table-level presence and status
  columns          - per-column dtype / required / category / status
  category_values  - per permissible-value: unchanged_after_normalize,
                     renamed (via yaml), unresolved, added_in_3_0, removed_in_3_0
  utility_mcide    - per-utility references to tables / columns / category
                     values found by scanning string literals, joined with
                     the structural status (heuristic — read "Skipped" notes)

Run:  uv run --with openpyxl python dev/schema_crosswalk.py
Output: <repo root>/output/clif_2.1_to_3.0_structural.xlsx (gitignored)

"Category" columns follow the runtime crosswalk: every *_category, *_group or
*_type column (clifpy.utils.crosswalk), plus *_code_format columns.
"""
from __future__ import annotations

import ast
from pathlib import Path
import yaml
import pandas as pd

from clifpy.utils.crosswalk import _STANDARDIZED_SUFFIXES, normalize_category_value

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_DIR = ROOT / "clifpy" / "schemas"
VALUE_YAML = SCHEMA_DIR / "crosswalks" / "clif_2.1_to_3.0.yaml"
OUT = ROOT / "output" / "clif_2.1_to_3.0_structural.xlsx"
_CATEGORY_SUFFIXES = _STANDARDIZED_SUFFIXES + ("_code_format",)


def is_standardized(col: dict) -> bool:
    return col.get("name", "").endswith(_CATEGORY_SUFFIXES)


def load_schemas(version: str) -> dict[str, dict]:
    out: dict[str, dict] = {}
    for p in sorted((SCHEMA_DIR / version).glob("*_schema.yaml")):
        s = yaml.safe_load(p.read_text(encoding="utf-8"))
        out[s["table_name"]] = s
    return out


# Utility files to scan. Each entry is (display_name, [relative paths]).
# Grouped so sofa2 submodules roll up to one utility.
def _modules(package: str) -> list[str]:
    return sorted(str(p.relative_to(ROOT)) for p in (ROOT / "clifpy/utils" / package).glob("*.py")
                  if p.name != "__init__.py")


UTILITIES: list[tuple[str, list[str]]] = [
    ("ase",                 ["clifpy/utils/ase.py"]),
    ("comorbidity_cci_elix", ["clifpy/utils/comorbidity.py"]),
    ("mdro_flags",          ["clifpy/utils/mdro_flags.py"]),
    ("sofa",                ["clifpy/utils/sofa.py"]),
    ("sofa_polars",         ["clifpy/utils/sofa_polars.py"]),
    ("sofa2",               _modules("sofa2")),
    ("unit_converter",      _modules("unit_converter")),
    ("waterfall",           ["clifpy/utils/waterfall.py"]),
    ("wide_dataset",        ["clifpy/utils/wide_dataset.py"]),
    ("stitching_encounters", ["clifpy/utils/stitching_encounters.py"]),
    ("outlier_handler",     ["clifpy/utils/outlier_handler.py"]),
]


def extract_string_literals(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    out: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            s = node.value.strip()
            if s and len(s) < 80:
                out.add(s)
    return out


def scan_utilities(
    v21: dict[str, dict],
    v30: dict[str, dict],
    columns_df: pd.DataFrame,
    values_df: pd.DataFrame,
) -> pd.DataFrame:
    """Per-utility mCIDE dependency, at category-column granularity.

    Heuristic: scan each utility's string literals. We only count a (table,
    category_column) pair as "used by the utility" when the utility itself
    mentions either the category column name or at least one of that column's
    permissible values. This drops the hospitalization_id-style noise where a
    generic column name made the utility look like it touched every table.

    For each used (table, category_column) we emit one row per referenced value,
    plus one row with value="" when only the column itself is referenced.
    """
    # Build: (table, category_column) -> set of permissible values across versions,
    #        and the set of version(s) each value appears in.
    cat_cols: dict[tuple[str, str], dict[str, set[str]]] = {}  # (t,col) -> {value: {versions}}
    cat_col_versions: dict[tuple[str, str], set[str]] = {}
    for version, schemas in (("2.1", v21), ("3.0", v30)):
        for t, s in schemas.items():
            for c in s.get("columns") or []:
                if not is_standardized(c):
                    continue
                key = (t, c["name"])
                cat_col_versions.setdefault(key, set()).add(version)
                bucket = cat_cols.setdefault(key, {})
                for v in c.get("permissible_values") or []:
                    bucket.setdefault(v, set()).add(version)

    # Status lookups from already-built sheets
    col_status = {(r.table, r.column): r.status for r in columns_df.itertuples()}
    val_status: dict[tuple[str, str, str], str] = {}
    for r in values_df.itertuples():
        if r.value_2_1:
            val_status.setdefault((r.table, r.column, r.value_2_1), r.status)
        if r.value_3_0 and r.value_3_0 != "<removed>":
            for part in str(r.value_3_0).split("|"):
                val_status.setdefault((r.table, r.column, part), r.status)

    # Index values back to the category columns they belong to.
    value_to_cat: dict[str, set[tuple[str, str]]] = {}
    for key, bucket in cat_cols.items():
        for v in bucket:
            value_to_cat.setdefault(v, set()).add(key)
    cat_col_names: dict[str, set[tuple[str, str]]] = {}
    for key in cat_cols:
        cat_col_names.setdefault(key[1], set()).add(key)

    rows: list[dict] = []
    for util, paths in UTILITIES:
        literals: set[str] = set()
        for rel in paths:
            literals |= extract_string_literals(ROOT / rel)

        # Which (table, category_column) pairs does this utility reference?
        used_keys: dict[tuple[str, str], set[str]] = {}  # (t,col) -> {literal values used}
        for lit in literals:
            # literal names a category column directly
            for key in cat_col_names.get(lit, set()):
                used_keys.setdefault(key, set())
            # literal names a permissible value -> implies the column is used
            for key in value_to_cat.get(lit, set()):
                used_keys.setdefault(key, set()).add(lit)

        for (t, col), used_values in sorted(used_keys.items()):
            versions = cat_col_versions[(t, col)]
            col_in_21 = "2.1" in versions
            col_in_30 = "3.0" in versions
            cstatus = col_status.get((t, col), "")
            if used_values:
                for v in sorted(used_values):
                    v_versions = cat_cols[(t, col)].get(v, set())
                    rows.append({
                        "utility": util,
                        "table": t,
                        "category_column": col,
                        "value": v,
                        "column_in_2_1": col_in_21,
                        "column_in_3_0": col_in_30,
                        "value_in_2_1": "2.1" in v_versions,
                        "value_in_3_0": "3.0" in v_versions,
                        "column_status": cstatus,
                        "value_status": val_status.get((t, col, v), ""),
                    })
            else:
                rows.append({
                    "utility": util,
                    "table": t,
                    "category_column": col,
                    "value": "",
                    "column_in_2_1": col_in_21,
                    "column_in_3_0": col_in_30,
                    "value_in_2_1": "",
                    "value_in_3_0": "",
                    "column_status": cstatus,
                    "value_status": "",
                })

    df = pd.DataFrame(rows)
    if len(df):
        df = df.sort_values(["utility", "table", "category_column", "value"]).reset_index(drop=True)
    return df


def main() -> None:
    v21 = load_schemas("2.1")
    v30 = load_schemas("3.0")
    value_map = yaml.safe_load(VALUE_YAML.read_text(encoding="utf-8"))
    renames = value_map.get("renames", {}) or {}
    unresolved = value_map.get("unresolved", {}) or {}

    # tables sheet
    all_tables = sorted(set(v21) | set(v30))
    tables_rows = []
    for t in all_tables:
        in21, in30 = t in v21, t in v30
        status = (
            "unchanged" if in21 and in30
            else "added_in_3_0" if in30
            else "removed_in_3_0"
        )
        tables_rows.append({"table": t, "in_2_1": in21, "in_3_0": in30, "status": status})
    tables_df = pd.DataFrame(tables_rows)

    # columns sheet
    col_rows = []
    cat_rows = []
    for t in all_tables:
        cols21 = {c["name"]: c for c in (v21.get(t, {}).get("columns") or [])}
        cols30 = {c["name"]: c for c in (v30.get(t, {}).get("columns") or [])}
        for name in sorted(set(cols21) | set(cols30)):
            c21, c30 = cols21.get(name), cols30.get(name)
            in21, in30 = c21 is not None, c30 is not None
            dtype21 = c21["data_type"] if c21 else ""
            dtype30 = c30["data_type"] if c30 else ""
            req21 = c21.get("required") if c21 else None
            req30 = c30.get("required") if c30 else None
            is_cat = is_standardized(c21 or {}) or is_standardized(c30 or {})

            notes = []
            if not in21:
                status = "added_in_3_0"
            elif not in30:
                status = "removed_in_3_0"
            else:
                changes = []
                if dtype21 != dtype30:
                    changes.append("type_changed")
                if req21 != req30:
                    changes.append("required_changed")
                if is_cat:
                    pv21 = set((c21.get("permissible_values") or []))
                    pv30 = set((c30.get("permissible_values") or []))
                    if pv21 != pv30:
                        changes.append("category_values_changed")
                status = ",".join(changes) if changes else "unchanged"

            col_rows.append({
                "table": t, "column": name,
                "in_2_1": in21, "in_3_0": in30,
                "dtype_2_1": dtype21, "dtype_3_0": dtype30,
                "required_2_1": req21, "required_3_0": req30,
                "is_category": is_cat,
                "status": status,
                "notes": "; ".join(notes),
            })

            # category values sheet
            if is_cat and in21 and in30:
                pv21 = list((c21.get("permissible_values") or []))
                pv30 = set((c30.get("permissible_values") or []))
                rename_map = (renames.get(t, {}) or {}).get(name, {}) or {}
                unresolved_map = (unresolved.get(t, {}) or {}).get(name, {}) or {}
                mapped_from_21 = set()
                for v in pv21:
                    normalized = normalize_category_value(v)
                    if v in rename_map:
                        target = rename_map[v]
                        cat_rows.append({
                            "table": t, "column": name,
                            "value_2_1": v, "value_3_0": target,
                            "status": "renamed_via_yaml",
                        })
                        mapped_from_21.add(target)
                    elif v in unresolved_map:
                        cands = unresolved_map[v].get("candidates") or []
                        cat_rows.append({
                            "table": t, "column": name,
                            "value_2_1": v,
                            "value_3_0": ("|".join(cands) if cands else "<removed>"),
                            "status": "unresolved",
                        })
                        mapped_from_21.update(cands)
                    elif normalized in pv30:
                        cat_rows.append({
                            "table": t, "column": name,
                            "value_2_1": v, "value_3_0": normalized,
                            "status": "unchanged_after_normalize" if v != normalized else "unchanged",
                        })
                        mapped_from_21.add(normalized)
                    else:
                        cat_rows.append({
                            "table": t, "column": name,
                            "value_2_1": v, "value_3_0": "",
                            "status": "orphan_2_1_no_3_0_match",
                        })
                # added in 3.0
                for v in sorted(pv30 - mapped_from_21):
                    cat_rows.append({
                        "table": t, "column": name,
                        "value_2_1": "", "value_3_0": v,
                        "status": "added_in_3_0",
                    })

    columns_df = pd.DataFrame(col_rows)
    values_df = pd.DataFrame(cat_rows)
    utility_df = scan_utilities(v21, v30, columns_df, values_df)

    OUT.parent.mkdir(parents=True, exist_ok=True)
    with pd.ExcelWriter(OUT, engine="openpyxl") as xw:
        tables_df.to_excel(xw, sheet_name="tables", index=False)
        columns_df.to_excel(xw, sheet_name="columns", index=False)
        values_df.to_excel(xw, sheet_name="category_values", index=False)
        utility_df.to_excel(xw, sheet_name="utility_mcide", index=False)

    # quick summary
    print(f"wrote {OUT}")
    print(f"  tables: {len(tables_df)} rows "
          f"(added={ (tables_df.status=='added_in_3_0').sum() }, "
          f"removed={ (tables_df.status=='removed_in_3_0').sum() })")
    print(f"  columns: {len(columns_df)} rows")
    if len(columns_df):
        print(columns_df["status"].value_counts().to_string())
    print(f"  category_values: {len(values_df)} rows")
    if len(values_df):
        print(values_df["status"].value_counts().to_string())
    print(f"  utility_mcide: {len(utility_df)} rows")
    if len(utility_df):
        print(utility_df.groupby("utility").size().to_string())


if __name__ == "__main__":
    main()
