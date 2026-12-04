"""Build the 2.1 baselines: aggregates of each utility's output, never rows.

Regenerate:  uv run --frozen python -m tests.baselines.regenerate [name ...]
With no names it also builds ase and mdro_flags, which need a conforming 2.1 synth_clif_10k
(CLIF_SYNTH_10K); otherwise name the demo baselines: comorbidity stitching waterfall sofa_polars.
Per column: row count, null count, then by type: n_unique only for ids; sum, mean,
min, max and p5/p25/p50/p75/p95 for numerics; value counts for booleans and strings
with at most 50 values (else n_unique); min and max for datetimes.
"""
import hashlib
import json
import sys
import warnings
from pathlib import Path

import polars as pl

from tests.baselines.synth import ASE_TABLES, FOLDER_NAME, MDRO_TABLES, check_conforming, synth_dir  # noqa: F401

HERE = Path(__file__).parent
REPO = HERE.parents[1]
DEMO = REPO / 'clifpy' / 'data' / 'clif_demo'  # root files are CLIF 2.1
QUANTILES = (0.05, 0.25, 0.5, 0.75, 0.95)
ASE_N_STAYS = 1000
MDRO_ORGANISMS = ('pseudomonas_aeruginosa',)  # the only organism in clifpy/data/mdro.yaml

DEMO_NAMES = ('comorbidity', 'stitching', 'waterfall', 'sofa_polars')
SLOW_NAMES = ('ase', 'mdro_flags')


def _is_id(name):
    return name.endswith('_id') or name == 'encounter_block'


def profile_column(s: pl.Series) -> dict:
    out = {'dtype': str(s.dtype), 'rows': s.len(), 'nulls': s.null_count()}
    if _is_id(s.name):
        out['n_unique'] = s.n_unique()
    elif s.dtype == pl.Boolean or s.dtype == pl.String or s.dtype == pl.Categorical:
        if s.n_unique() <= 50:
            vc = s.drop_nulls().cast(pl.String).value_counts().sort(s.name)
            out['value_counts'] = {k: v for k, v in zip(vc[s.name].to_list(), vc['count'].to_list())}
        else:
            out['n_unique'] = s.n_unique()
    elif s.dtype.is_numeric():
        if s.dtype.is_float():
            out['nans'] = s.is_nan().sum()
            s = s.drop_nans()
        s = s.drop_nulls().sort()  # sorted: a float sum must not depend on row order
        if s.len():
            out.update(sum=s.sum(), mean=s.mean(), min=s.min(), max=s.max())
            out['quantiles'] = {f'p{int(q * 100)}': s.quantile(q, 'linear') for q in QUANTILES}
    elif s.dtype.is_temporal():
        s = s.drop_nulls()
        if s.len():
            out.update(min=str(s.min()), max=str(s.max()))
    return out


def digest(frame: pl.DataFrame, exclude=()) -> str:
    """sha256 over the sorted rows of the id, integer, boolean, string and datetime columns.
    Floats are left out so the digest is stable across OSes; it catches
    scores swapped between stays, which the column aggregates cannot."""
    def keep(c):
        d = frame[c].dtype
        return c not in exclude and (_is_id(c) or d.is_integer()
                                     or d in (pl.Datetime, pl.Date, pl.Boolean, pl.String, pl.Categorical))
    cols = sorted(filter(keep, frame.columns))
    # instants as epoch seconds: independent of time unit and library version
    rows = frame.select([pl.col(c).dt.epoch('s') if frame[c].dtype in (pl.Datetime, pl.Date) and c in cols
                         else pl.col(c) for c in cols]).select(pl.all().cast(pl.String)).sort(cols)
    return hashlib.sha256(rows.write_csv().encode('utf-8')).hexdigest()


def profile_frame(frame, exclude=()) -> dict:
    if not isinstance(frame, pl.DataFrame):
        frame = pl.from_pandas(frame)
    return {'rows': frame.height, 'columns': {c: profile_column(frame[c]) for c in frame.columns},
            'digest': digest(frame, exclude)}


def block_digest(mapping: pl.DataFrame) -> str:
    """Digest of which stays share an encounter_block, independent of block numbering."""
    blocks = sorted(sorted(g) for g in
                    mapping.group_by('encounter_block').agg('hospitalization_id')['hospitalization_id'].to_list())
    return hashlib.sha256(json.dumps(blocks).encode('utf-8')).hexdigest()


def _demo(table):
    return pl.read_parquet(DEMO / f'clif_{table}.parquet')


def _build_comorbidity():
    from clifpy.tables import HospitalDiagnosis
    from clifpy.utils.comorbidity import calculate_cci, calculate_elix
    diag = HospitalDiagnosis.from_file(str(DEMO), 'parquet', 'UTC', clif_version='2.1')
    return {'cci': profile_frame(calculate_cci(diag)), 'elixhauser': profile_frame(calculate_elix(diag))}


def _build_stitching():
    from clifpy.utils.stitching_encounters import stitch_encounters
    hosp, adt, mapping = stitch_encounters(_demo('hospitalization').to_pandas(), _demo('adt').to_pandas())
    mapping_pl = pl.from_pandas(mapping)  # block numbers are arbitrary labels: digest membership instead
    return {'hospitalization': profile_frame(hosp, ('encounter_block',)),
            'adt': profile_frame(adt, ('encounter_block',)),
            'encounter_mapping': {**profile_frame(mapping, ('encounter_block',)),
                                  'blocks_digest': block_digest(mapping_pl)}}


def _build_waterfall():
    from clifpy.utils.waterfall import process_resp_support_waterfall
    out = process_resp_support_waterfall(_demo('respiratory_support').to_pandas(), verbose=False)
    return {'waterfall': profile_frame(out)}


def _build_sofa_polars():
    from clifpy.utils.sofa_polars import compute_sofa_polars
    cohort = _demo('hospitalization').select(
        'hospitalization_id',
        pl.col('admission_dttm').alias('start_dttm'),
        pl.col('discharge_dttm').alias('end_dttm'))
    # timezone=None (the default) crashes in datetime standardisation on this base
    return {'sofa': profile_frame(compute_sofa_polars(str(DEMO), cohort, timezone='UTC'))}


def _input_rows(directory, tables):
    return {t: pl.scan_parquet(directory / f'clif_{t}.parquet').select(pl.len()).collect().item()
            for t in tables}


def _synth(tables):
    directory = synth_dir()
    if directory is None:
        raise FileNotFoundError('synthetic 10k not found: set CLIF_SYNTH_10K or place it next to the main checkout')
    check_conforming(directory, tables)
    return directory


_ASE_DRUG_LISTS = ('anchor_meds_in_window', 'anchor_parenteral_meds_in_window', 'run_meds')


def _build_ase():
    from clifpy.utils.ase import compute_ase
    tables = ASE_TABLES  # what compute_ase reads (ase.py load_and_register calls)
    directory = _synth(tables)
    ids = sorted(pl.read_parquet(directory / 'clif_hospitalization.parquet',
                                 columns=['hospitalization_id'])['hospitalization_id'].to_list())[:ASE_N_STAYS]
    # a DST zone, so a calendar-day regression (the admission-day bug) shows up
    result = compute_ase(hospitalization_ids=ids, data_directory=str(directory), filetype='parquet',
                         timezone='US/Central', verbose=False)
    # ASE joins drug names with ", " in an order that varies between runs (a utility
    # nondeterminism); compare each list as a set by sorting its items
    result = pl.from_pandas(result)
    result = result.with_columns(
        pl.col(c).str.split(', ').list.sort().list.join(', ') for c in _ASE_DRUG_LISTS if c in result.columns)
    return {'data': directory.name, 'input_rows': _input_rows(directory, tables), 'stays': len(ids),
            'result': profile_frame(result)}


def _build_mdro_flags():
    from clifpy.tables import MicrobiologyCulture, MicrobiologySusceptibility
    from clifpy.utils.mdro_flags import calculate_mdro_flags
    directory = _synth(MDRO_TABLES)
    culture = MicrobiologyCulture.from_file(str(directory), 'parquet', 'UTC', clif_version='2.1')
    susc = MicrobiologySusceptibility.from_file(str(directory), 'parquet', 'UTC', clif_version='2.1')
    return {'data': directory.name,
            'input_rows': _input_rows(directory, ('microbiology_culture', 'microbiology_susceptibility')),
            'organisms': {o: profile_frame(calculate_mdro_flags(culture, susc, o)) for o in MDRO_ORGANISMS}}


def build(name: str) -> dict:
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return globals()[f'_build_{name}']()


def write(name: str, directory: Path = HERE) -> Path:
    path = directory / f'{name}.json'
    text = json.dumps(build(name), indent=1, sort_keys=True) + '\n'  # build first: a failure must not truncate the file
    with open(path, 'w', encoding='utf-8', newline='\n') as f:
        f.write(text)
    return path


if __name__ == '__main__':
    for n in sys.argv[1:] or DEMO_NAMES + SLOW_NAMES:
        print(write(n))
