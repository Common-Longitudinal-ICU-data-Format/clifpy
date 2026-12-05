"""No new pandas in clifpy/. Each work package lowers or removes its files in PANDAS_FILES.

PANDAS_FILES maps a file to its number of pandas hits today. More hits than listed is
growth; fewer means lower the number in the same PR, so the list only shrinks. Unlisted
files must have zero hits.

Same AST approach as tests/utils/med_unit_converter/test_pandas_free_backend.py, applied to every module
under clifpy/. A file in PANDAS_FILES must still use pandas, so the list only shrinks.
Annotations and ``if TYPE_CHECKING:`` blocks are type-only and skipped.
"""
import ast
from pathlib import Path

import pytest

import clifpy

PACKAGE_DIR = Path(clifpy.__file__).parent
PANDAS_NAMES = frozenset({'pd', 'pandas'})
# `.df` is a bridge only when called (DuckDB relation); `self.df` is a table attribute.
PANDAS_BRIDGES = frozenset({
    'to_df', 'fetchdf', 'fetch_df', 'fetch_df_chunk', 'to_pandas', 'from_pandas', 'from_df',
    'iterrows', 'itertuples', 'iloc', 'loc', 'query_df',
})

# Pandas hits per file today. Each work package lowers or removes its files.
PANDAS_FILES = {
    'clifpy/clif_orchestrator.py': 7,
    'clifpy/data/loader.py': 3,
    'clifpy/tables/adt.py': 2,
    'clifpy/tables/airway.py': 1,
    'clifpy/tables/base_table.py': 8,
    'clifpy/tables/chest_xray.py': 1,
    'clifpy/tables/clinical_notes_facts.py': 1,
    'clifpy/tables/clinical_trial.py': 1,
    'clifpy/tables/code_status.py': 1,
    'clifpy/tables/consult_orders.py': 1,
    'clifpy/tables/crrt_therapy.py': 1,
    'clifpy/tables/drain.py': 1,
    'clifpy/tables/ecmo_mcs.py': 1,
    'clifpy/tables/ed_encounter.py': 1,
    'clifpy/tables/hospital_diagnosis.py': 6,
    'clifpy/tables/hospitalization.py': 6,
    'clifpy/tables/input.py': 1,
    'clifpy/tables/invasive_hemodynamics.py': 1,
    'clifpy/tables/labs.py': 13,
    'clifpy/tables/line.py': 1,
    'clifpy/tables/mcs.py': 1,
    'clifpy/tables/medication_admin_continuous.py': 3,
    'clifpy/tables/medication_admin_intermittent.py': 1,
    'clifpy/tables/medication_orders.py': 1,
    'clifpy/tables/microbiology_culture.py': 11,
    'clifpy/tables/microbiology_nonculture.py': 3,
    'clifpy/tables/microbiology_susceptibility.py': 1,
    'clifpy/tables/misc_icu_orders.py': 1,
    'clifpy/tables/model_registry.py': 1,
    'clifpy/tables/output.py': 1,
    'clifpy/tables/patient.py': 1,
    'clifpy/tables/patient_assessments.py': 3,
    'clifpy/tables/patient_attributes.py': 1,
    'clifpy/tables/patient_diagnosis.py': 1,
    'clifpy/tables/patient_procedures.py': 1,
    'clifpy/tables/place_based_index.py': 1,
    'clifpy/tables/position.py': 2,
    'clifpy/tables/provider_type.py': 1,
    'clifpy/tables/renal_replacement_therapy.py': 1,
    'clifpy/tables/respiratory_support.py': 4,
    'clifpy/tables/scores.py': 1,
    'clifpy/tables/therapy_details.py': 1,
    'clifpy/tables/transfusion.py': 1,
    'clifpy/tables/treatment_team.py': 1,
    'clifpy/tables/validated_diagnosis.py': 1,
    'clifpy/tables/vitals.py': 11,
    'clifpy/utils/_bilirubin.py': 3,
    'clifpy/utils/ase.py': 30,
    'clifpy/utils/comorbidity.py': 9,
    'clifpy/utils/crosswalk.py': 4,
    'clifpy/utils/io.py': 6,
    'clifpy/utils/mdro_flags.py': 11,
    'clifpy/utils/outlier_handler.py': 12,
    'clifpy/utils/report_generator.py': 3,
    'clifpy/utils/sofa.py': 8,
    'clifpy/utils/sofa2/_core.py': 11,
    'clifpy/utils/sofa_polars.py': 23,
    'clifpy/utils/stitching_encounters.py': 15,
    'clifpy/utils/unit_converter/_inputs.py': 3,
    'clifpy/utils/unit_converter/_outputs.py': 1,
    'clifpy/utils/validator.py': 29,
    'clifpy/utils/waterfall.py': 25,
    'clifpy/utils/wide_dataset.py': 33,
}


class _PandasFinder(ast.NodeVisitor):
    def __init__(self, label):
        self.label, self.hits = label, []

    def _hit(self, node, what):
        self.hits.append(f'{self.label}:{node.lineno} {what}')

    def visit_FunctionDef(self, node):
        for decorator in node.decorator_list:
            self.visit(decorator)
        for default in [*node.args.defaults, *node.args.kw_defaults]:
            if default is not None:
                self.visit(default)
        for statement in node.body:  # annotations are type-only: not visited
            self.visit(statement)

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_AnnAssign(self, node):
        self.visit(node.target)
        if node.value is not None:
            self.visit(node.value)

    def visit_If(self, node):
        test = node.test
        if (isinstance(test, ast.Name) and test.id == 'TYPE_CHECKING') or (
                isinstance(test, ast.Attribute) and test.attr == 'TYPE_CHECKING'):
            for statement in node.orelse:
                self.visit(statement)
            return
        self.generic_visit(node)

    def visit_Import(self, node):
        for alias in node.names:
            if alias.name.split('.')[0] == 'pandas' or alias.asname in PANDAS_NAMES:
                self._hit(node, f'import {alias.name}')

    def visit_ImportFrom(self, node):
        if (node.module or '').split('.')[0] == 'pandas' or any(
                a.name in PANDAS_NAMES or a.asname in PANDAS_NAMES for a in node.names):
            self._hit(node, f'from {node.module} import ...')

    def visit_Name(self, node):
        if node.id in PANDAS_NAMES:
            self._hit(node, f'name {node.id}')

    def visit_Call(self, node):
        if isinstance(node.func, ast.Attribute) and node.func.attr == 'df':
            self._hit(node, '.df()')
        self.generic_visit(node)

    def visit_Attribute(self, node):
        if node.attr in PANDAS_BRIDGES:
            self._hit(node, f'.{node.attr}')
        self.generic_visit(node)


def _scan(source: str, label: str) -> list:
    finder = _PandasFinder(label)
    finder.visit(ast.parse(source))
    return finder.hits


def _files_using_pandas() -> dict:
    found = {}
    for path in sorted(PACKAGE_DIR.rglob('*.py')):
        rel = path.relative_to(PACKAGE_DIR.parent).as_posix()
        hits = _scan(path.read_text(encoding='utf-8'), rel)
        if hits:
            found[rel] = hits
    return found


def test_pandas_hits_match_the_allowlist():
    found = {f: len(h) for f, h in _files_using_pandas().items()}
    grown = {f: (n, PANDAS_FILES.get(f, 0)) for f, n in found.items() if n > PANDAS_FILES.get(f, 0)}
    assert not grown, f'more pandas than allowed (file: found, allowed): {grown}'
    shrunk = {f: (found.get(f, 0), n) for f, n in PANDAS_FILES.items() if found.get(f, 0) < n}
    assert not shrunk, f'fewer pandas hits, lower the number (file: found, listed): {shrunk}'


@pytest.mark.parametrize('snippet, flagged', [
    ('import pandas as pd', True),
    ('from pandas import DataFrame', True),
    ('x = pd.DataFrame()', True),
    ('x = rel.df()', True),
    ('x = frame.to_pandas()', True),
    ('for i, r in df.iterrows(): pass', True),
    ('x = df.itertuples()', True),
    ('x = df.iloc[0]', True),
    ('x = df.loc[0]', True),
    ('x = con.query_df(q)', True),
    ('from numpy import pd', True),
    ('import numpy as pd', True),
    ('import numpy as np', False),
    ('x = self.df', False),
    ('x = rel.pl()', False),
    ('def f(a: pd.DataFrame) -> pd.DataFrame:\n    return a', False),
    ('if TYPE_CHECKING:\n    import pandas', False),
])
def test_guard_flags_each_kind_of_use(snippet, flagged):
    assert bool(_scan(snippet, 'snippet')) is flagged
