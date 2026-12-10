"""Version helper (contract 4.1): read CLIF 2.1 or 3.0 category values as 3.0 terms.

Utilities call :func:`normalize_columns` on their own inputs, so the user's data is
never rewritten. The crosswalk rules come from :mod:`clifpy.utils.crosswalk`
(``_plan_column`` and ``clif_2.1_to_3.0.yaml``); this module only applies them lazily.
"""

import functools
import logging
import os
from typing import Any, Dict, List, Tuple

import duckdb
import polars as pl

from ..schemas import _SCHEMA_NAME_OVERRIDES, SUPPORTED_CLIF_VERSIONS, load_schema, schema_dir
from .crosswalk import _permissible_map, _plan_column, _sql_str, load_crosswalk

logger = logging.getLogger(__name__)

#: 2.1 table name -> 3.0 table name (same map the schema loader uses).
TABLE_MAP_2_1_TO_3_0: Dict[str, str] = dict(_SCHEMA_NAME_OVERRIDES["3.0"])

#: 3.0 redesigned these tables (columns and values), so each utility needs its own adapter.
TABLES_NEEDING_ADAPTER = frozenset({"ecmo_mcs"})

# 3.0 name -> 2.1 name, for the crosswalk YAML (keyed by 2.1 names). Adapter tables are left out.
_TABLE_MAP_3_0_TO_2_1 = {v: k for k, v in TABLE_MAP_2_1_TO_3_0.items() if k not in TABLES_NEEDING_ADAPTER}

# Counts under this are shown as "<11" in log messages (small-cell rule); the report keeps them.
_SMALL_CELL = 11
_MAX_LOGGED_VALUES = 20
_MAX_LOGGED_CHARS = 60


@functools.lru_cache(maxsize=None)
def _known_tables() -> frozenset:
    # Listed, not os.path.exists: that accepts 'Respiratory_Support' on case-insensitive disks.
    suffix = "_schema.yaml"
    return frozenset(
        f[: -len(suffix)] for v in SUPPORTED_CLIF_VERSIONS for f in os.listdir(schema_dir(v)) if f.endswith(suffix)
    )


@functools.lru_cache(maxsize=None)
def _permissible_30(table_name: str) -> Dict[str, list]:
    return _permissible_map(load_schema(table_name, "3.0"))


def _logged(value: Any, count: int, note: str = "") -> str:
    shown = f"<{_SMALL_CELL}" if count < _SMALL_CELL else str(count)
    return f"{str(value)[:_MAX_LOGGED_CHARS]!r} ({shown} rows{note})"


def _when_chain(c: str, mapping: Dict[Any, Any], dtype: pl.DataType) -> pl.Expr:
    """old -> new as a when/then chain, which streams (``replace`` does not)."""
    # An Enum cannot hold the new 3.0 values, so it comes back as String.
    col = pl.col(c).cast(pl.String) if isinstance(dtype, pl.Enum) else pl.col(c)
    (old, new), *rest = mapping.items()
    expr = pl.when(col == old).then(pl.lit(new))
    for old, new in rest:
        expr = expr.when(col == old).then(pl.lit(new))
    expr = expr.otherwise(col)
    return (expr.cast(pl.Categorical) if dtype == pl.Categorical else expr).alias(c)


def _quote(col: str) -> str:
    return '"' + col.replace('"', '""') + '"'


def normalize_columns(source, table_name: str, columns: List[str]) -> Tuple[Any, Dict[str, Any]]:
    """Map 2.1 values in ``columns`` to their CLIF 3.0 terms without collecting the table.

    Only the distinct values and their counts are read. A value is mapped only when
    it is not already a 3.0 value and the crosswalk turns it into one; every other
    value (unknown, or a 2.1 value with no single 3.0 match) stays exactly as given,
    is listed in the report, and gives one warning per column. Nulls stay null.

    Parameters
    ----------
    source : polars.DataFrame, polars.LazyFrame or duckdb.DuckDBPyRelation
    table_name : str
        CLIF 2.1 or 3.0 table name, e.g. ``"respiratory_support"`` or
        ``"renal_replacement_therapy"``.
    columns : list of str
        Category columns to normalize; each needs a CLIF 3.0 permissible-value list.
        For labs, pass ``lab_specimen_category`` together with ``lab_category``:
        ``bilirubin_total`` becomes ``bilirubin``, which counts as total bilirubin
        only with specimen ``plasma_blood`` (see ``_bilirubin.py``).

    Returns
    -------
    (out, report)
        ``out`` is the same kind as ``source`` (a relation stays on its connection),
        same columns in the same order. A polars Enum column comes back as String.
        ``report[col]`` has ``n_values_converted`` (rows), ``ambiguous`` and
        ``unresolved`` (lists with ``original`` and exact ``count``). The warning
        shows counts under 11 as ``<11``.

    Raises
    ------
    ValueError
        If ``table_name`` is not a CLIF table name, needs a per-utility adapter
        (``ecmo_mcs``), or a named column is not in ``source`` or has no 3.0 list.
    TypeError
        If ``source`` is not a polars frame or a DuckDB relation.
    """
    if isinstance(source, (pl.DataFrame, pl.LazyFrame)):
        schema = source.collect_schema()
        names = schema.names()
    elif isinstance(source, duckdb.DuckDBPyRelation):
        names = source.columns
    else:
        raise TypeError(f"normalize_columns takes a polars frame or a DuckDB relation, not {type(source).__name__}")
    if table_name in TABLES_NEEDING_ADAPTER:
        raise ValueError(
            f"{table_name!r} was redesigned as {TABLE_MAP_2_1_TO_3_0[table_name]!r} in CLIF 3.0 "
            "(columns and values); it needs a per-utility adapter, not normalize_columns."
        )
    if table_name not in _known_tables():
        raise ValueError(f"{table_name!r} is not a CLIF 2.1 or 3.0 table name.")
    missing = [c for c in columns if c not in names]
    if missing:
        raise ValueError(f"{table_name}: column(s) not found: {', '.join(missing)}")
    permissible = _permissible_30(TABLE_MAP_2_1_TO_3_0.get(table_name, table_name))
    no_list = [c for c in columns if not permissible.get(c)]
    if no_list:
        raise ValueError(f"{table_name}: column(s) with no CLIF 3.0 permissible values: {', '.join(no_list)}")
    yaml_table = _TABLE_MAP_3_0_TO_2_1.get(table_name, table_name)

    if isinstance(source, duckdb.DuckDBPyRelation):
        counts = {
            c: dict(source.filter(f"{_quote(c)} IS NOT NULL").aggregate(f"{_quote(c)}, count(*)", _quote(c)).fetchall())
            for c in columns
        }
    else:
        lf = source.lazy()
        frames = pl.collect_all([lf.select(c).drop_nulls().group_by(c).len() for c in columns], engine="streaming")
        counts = {c: dict(f.iter_rows()) for c, f in zip(columns, frames)}

    crosswalk = load_crosswalk()
    report: Dict[str, Any] = {}
    mappings: Dict[str, Dict[Any, Any]] = {}
    for c in columns:
        allowed = set(permissible[c])
        # 3.0 values pass as they are. Sorted so the report does not depend on engine order.
        col_counts = {v: n for v, n in sorted(counts[c].items()) if v not in allowed}
        value_map, col_report = _plan_column(yaml_table, c, col_counts, crosswalk, permissible)
        # _plan_column lowercases unknown values; map only what lands on a 3.0 value.
        mapping = {o: n for o, n in value_map.items() if o != n and n in allowed}
        col_report["n_values_converted"] = sum(col_counts[o] for o in mapping)
        report[c] = col_report
        if mapping:
            mappings[c] = mapping

        left = [_logged(u["original"], u["count"]) for u in col_report["unresolved"]]
        left += [_logged(a["original"], a["count"], ", ambiguous") for a in col_report["ambiguous"]]
        if len(left) > _MAX_LOGGED_VALUES:
            left = left[:_MAX_LOGGED_VALUES] + [f"and {len(left) - _MAX_LOGGED_VALUES} more"]
        if left:
            logger.warning("%s.%s: values left unchanged, not CLIF 3.0 terms: %s", table_name, c, ", ".join(left))

    if not mappings:
        return source, report
    if isinstance(source, duckdb.DuckDBPyRelation):
        exprs = []
        for c in names:
            q = _quote(c)
            if c in mappings:
                whens = " ".join(f"WHEN {_sql_str(o)} THEN {_sql_str(n)}" for o, n in mappings[c].items())
                exprs.append(f"CASE {q} {whens} ELSE {q} END AS {q}")
            else:
                exprs.append(q)
        return source.project(", ".join(exprs)), report
    return source.with_columns(_when_chain(c, m, schema[c]) for c, m in mappings.items()), report
