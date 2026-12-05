"""Version helper (contract 4.1): read CLIF 2.1 or 3.0 category values as 3.0 terms.

Utilities call :func:`normalize_columns` on their own inputs, so the user's data is
never rewritten. The crosswalk rules come from :mod:`clifpy.utils.crosswalk`
(``_plan_column`` and ``clif_2.1_to_3.0.yaml``); this module only applies them lazily.
"""

import functools
import logging
from typing import Any, Dict, List, Tuple

import duckdb
import polars as pl

from ..schemas import _SCHEMA_NAME_OVERRIDES, load_schema
from .crosswalk import _permissible_map, _plan_column, _sql_str, load_crosswalk

logger = logging.getLogger(__name__)

#: 2.1 table name -> 3.0 table name (same map the schema loader uses).
TABLE_MAP_2_1_TO_3_0: Dict[str, str] = dict(_SCHEMA_NAME_OVERRIDES["3.0"])

#: 3.0 redesigned these tables (columns and values), so each utility needs its own adapter.
TABLES_NEEDING_ADAPTER = frozenset({"ecmo_mcs"})


@functools.lru_cache(maxsize=None)
def _permissible_30(table_name: str) -> Dict[str, list]:
    return _permissible_map(load_schema(table_name, "3.0"))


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
        CLIF table name, e.g. ``"respiratory_support"``.
    columns : list of str
        Category columns to normalize.

    Returns
    -------
    (out, report)
        ``out`` is the same kind as ``source`` (a relation stays on its connection),
        same columns in the same order. ``report[col]`` has ``n_values_converted``
        (rows), ``ambiguous`` and ``unresolved`` (lists with ``original`` and ``count``).

    Raises
    ------
    ValueError
        If a named column is not in ``source``.
    TypeError
        If ``source`` is not a polars frame or a DuckDB relation.
    """
    if isinstance(source, (pl.DataFrame, pl.LazyFrame)):
        names = source.collect_schema().names()
    elif isinstance(source, duckdb.DuckDBPyRelation):
        names = source.columns
    else:
        raise TypeError(f"normalize_columns takes a polars frame or a DuckDB relation, not {type(source).__name__}")
    missing = [c for c in columns if c not in names]
    if missing:
        raise ValueError(f"{table_name}: column(s) not found: {', '.join(missing)}")

    if isinstance(source, duckdb.DuckDBPyRelation):
        counts = {
            c: dict(source.filter(f"{_quote(c)} IS NOT NULL").aggregate(f"{_quote(c)}, count(*)", _quote(c)).fetchall())
            for c in columns
        }
    else:
        lf = source.lazy()
        frames = pl.collect_all([lf.select(c).drop_nulls().group_by(c).len() for c in columns])
        counts = {c: dict(f.iter_rows()) for c, f in zip(columns, frames)}

    crosswalk = load_crosswalk()
    permissible = _permissible_30(table_name)
    report: Dict[str, Any] = {}
    mappings: Dict[str, Dict[Any, Any]] = {}
    for c in columns:
        # Sorted so the report is the same whatever order the engine grouped in.
        col_counts = dict(sorted(counts[c].items()))
        value_map, col_report = _plan_column(table_name, c, col_counts, crosswalk, permissible)
        allowed = set(permissible.get(c, []))
        # _plan_column lowercases unknown values; map only what lands on a 3.0 value.
        mapping = {o: n for o, n in value_map.items() if o != n and o not in allowed and n in allowed}
        col_report["n_values_converted"] = sum(col_counts[o] for o in mapping)
        report[c] = col_report
        if mapping:
            mappings[c] = mapping

        left = [f"{u['original']!r} ({u['count']} rows)" for u in col_report["unresolved"]]
        left += [f"{a['original']!r} ({a['count']} rows, ambiguous)" for a in col_report["ambiguous"]]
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
    return source.with_columns(pl.col(c).replace(m) for c, m in mappings.items()), report
