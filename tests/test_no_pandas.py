"""No new pandas in clifpy/. Each work package removes its files from PANDAS_FILES.

Same AST approach as the unit-converter guard in PR #161, applied to every module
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
})

# Files that use pandas today. Each work package removes its files.
PANDAS_FILES = {
    'clifpy/clif_orchestrator.py',
    'clifpy/data/loader.py',
    'clifpy/tables/adt.py',
    'clifpy/tables/airway.py',
    'clifpy/tables/base_table.py',
    'clifpy/tables/chest_xray.py',
    'clifpy/tables/clinical_notes_facts.py',
    'clifpy/tables/clinical_trial.py',
    'clifpy/tables/code_status.py',
    'clifpy/tables/consult_orders.py',
    'clifpy/tables/crrt_therapy.py',
    'clifpy/tables/drain.py',
    'clifpy/tables/ecmo_mcs.py',
    'clifpy/tables/ed_encounter.py',
    'clifpy/tables/hospital_diagnosis.py',
    'clifpy/tables/hospitalization.py',
    'clifpy/tables/input.py',
    'clifpy/tables/invasive_hemodynamics.py',
    'clifpy/tables/labs.py',
    'clifpy/tables/line.py',
    'clifpy/tables/mcs.py',
    'clifpy/tables/medication_admin_continuous.py',
    'clifpy/tables/medication_admin_intermittent.py',
    'clifpy/tables/medication_orders.py',
    'clifpy/tables/microbiology_culture.py',
    'clifpy/tables/microbiology_nonculture.py',
    'clifpy/tables/microbiology_susceptibility.py',
    'clifpy/tables/misc_icu_orders.py',
    'clifpy/tables/model_registry.py',
    'clifpy/tables/output.py',
    'clifpy/tables/patient.py',
    'clifpy/tables/patient_assessments.py',
    'clifpy/tables/patient_attributes.py',
    'clifpy/tables/patient_diagnosis.py',
    'clifpy/tables/patient_procedures.py',
    'clifpy/tables/place_based_index.py',
    'clifpy/tables/position.py',
    'clifpy/tables/provider_type.py',
    'clifpy/tables/renal_replacement_therapy.py',
    'clifpy/tables/respiratory_support.py',
    'clifpy/tables/scores.py',
    'clifpy/tables/therapy_details.py',
    'clifpy/tables/transfusion.py',
    'clifpy/tables/treatment_team.py',
    'clifpy/tables/validated_diagnosis.py',
    'clifpy/tables/vitals.py',
    'clifpy/utils/ase.py',
    'clifpy/utils/comorbidity.py',
    'clifpy/utils/crosswalk.py',
    'clifpy/utils/io.py',
    'clifpy/utils/mdro_flags.py',
    'clifpy/utils/outlier_handler.py',
    'clifpy/utils/report_generator.py',
    'clifpy/utils/sofa.py',
    'clifpy/utils/sofa2/_core.py',
    'clifpy/utils/sofa_polars.py',
    'clifpy/utils/stitching_encounters.py',
    'clifpy/utils/unit_converter.py',
    'clifpy/utils/validator.py',
    'clifpy/utils/waterfall.py',
    'clifpy/utils/wide_dataset.py',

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
            if alias.name.split('.')[0] == 'pandas':
                self._hit(node, f'import {alias.name}')

    def visit_ImportFrom(self, node):
        if (node.module or '').split('.')[0] == 'pandas':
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


def test_no_new_pandas_files():
    new = {f: h for f, h in _files_using_pandas().items() if f not in PANDAS_FILES}
    assert not new, 'pandas in files not on the allowlist:\n' + '\n'.join(
        h for hits in new.values() for h in hits[:3])


def test_allowlist_only_shrinks():
    found = _files_using_pandas()
    stale = sorted(f for f in PANDAS_FILES if f not in found)
    assert not stale, f'no longer use pandas, remove from PANDAS_FILES: {stale}'


@pytest.mark.parametrize('snippet, flagged', [
    ('import pandas as pd', True),
    ('from pandas import DataFrame', True),
    ('x = pd.DataFrame()', True),
    ('x = rel.df()', True),
    ('x = frame.to_pandas()', True),
    ('x = self.df', False),
    ('x = rel.pl()', False),
    ('def f(a: pd.DataFrame) -> pd.DataFrame:\n    return a', False),
    ('if TYPE_CHECKING:\n    import pandas', False),
])
def test_guard_flags_each_kind_of_use(snippet, flagged):
    assert bool(_scan(snippet, 'snippet')) is flagged
