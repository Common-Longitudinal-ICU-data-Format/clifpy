"""Find the synthetic 10k folder; shared by the baselines and the memory check."""
import os
import subprocess
from pathlib import Path

FOLDER_NAME = 'synth_clif_10k'


def _main_checkout():
    # a worktree's `..` is not the main checkout's `..`; git knows where the main one is.
    # None when git is missing, older than 2.31 (--path-format) or this is not a checkout.
    try:
        common = subprocess.run(['git', 'rev-parse', '--path-format=absolute', '--git-common-dir'],
                                capture_output=True, text=True, cwd=Path(__file__).parent, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None
    return Path(common).parent


def synth_dir():
    """Absolute path of synth_clif_10k, or None when absent. Raises for any other folder
    name so site data can never end up in tracked JSON."""
    env = os.environ.get('CLIF_SYNTH_10K')
    if env:
        path = Path(env).resolve()
    else:
        main = _main_checkout()
        if main is None:
            return None
        path = main.parent / 'synthetic_clif' / FOLDER_NAME
    if path.name != FOLDER_NAME:
        raise ValueError(f'CLIF_SYNTH_10K must point to a folder named {FOLDER_NAME}, got {path.name!r}')
    return path if path.is_dir() else None


# tables each synthetic-data run reads
ASE_TABLES = ('microbiology_culture', 'medication_admin_intermittent', 'hospitalization', 'patient', 'labs',
              'hospital_diagnosis', 'medication_admin_continuous', 'adt', 'respiratory_support')
SOFA_TABLES = ('hospitalization', 'labs', 'vitals', 'patient_assessments', 'respiratory_support',
               'medication_admin_continuous')
MDRO_TABLES = ('microbiology_culture', 'microbiology_susceptibility')


def check_conforming(directory: Path, tables) -> None:
    """Raise ValueError naming each table with columns missing against the 2.1 schema's required
    columns (parquet footer only), so a non-conforming folder fails here, not deep in a utility."""
    import pyarrow.parquet as pq
    import yaml
    schemas = Path(__file__).parents[2] / 'clifpy' / 'schemas' / '2.1'
    problems = []
    for table in tables:
        spec = yaml.safe_load((schemas / f'{table}_schema.yaml').read_text(encoding='utf-8'))
        required = {c['name'] for c in spec['columns'] if c.get('required')} | set(spec.get('required_columns') or [])
        path = directory / f'clif_{table}.parquet'
        if not path.exists():
            problems.append(f'{table}: file missing')
            continue
        missing = sorted(required - set(pq.read_schema(path).names))
        if missing:
            problems.append(f'{table}: missing {missing}')
    if problems:
        raise ValueError(f'{directory.name} is not CLIF 2.1: ' + '; '.join(problems))
