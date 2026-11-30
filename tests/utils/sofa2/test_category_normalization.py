"""Tests for SQL category normalization.

device_category and mode_category were Title Case in CLIF 2.1 and re-slugged in
3.0. normalize_category_sql maps BOTH vocabularies to one canonical slug, so code
matching against 3.0 literals works on either.
"""
import duckdb
import pytest

from clifpy.utils.sofa2._utils import normalize_category_sql


def _norm(value):
    """Run the generated SQL expression against a single value."""
    rel = duckdb.sql(
        f"SELECT {normalize_category_sql('v')} AS out FROM (SELECT ? AS v) t",
        params=[value],
    )
    return rel.fetchone()[0]


# (2.1 input, expected canonical 3.0 slug)
MECHANICAL = [
    ('Room Air', 'room_air'),
    ('Nasal Cannula', 'nasal_cannula'),
    ('Face Mask', 'face_mask'),
    ('Trach Collar', 'trach_collar'),
    ('IMV', 'imv'),
    ('NIPPV', 'nippv'),
    ('CPAP', 'cpap'),
    ('Other', 'other'),
    ('Pressure Control', 'pressure_control'),
    ('SIMV', 'simv'),
    ('Volume Support', 'volume_support'),
    ('Blow by', 'blow_by'),
]

# Abbreviations that the mechanical rules alone do NOT produce
CURATED = [
    ('High Flow NC', 'hfnc'),
    ('Assist Control-Volume Control', 'acvc'),
    ('Pressure-Regulated Volume Control', 'prvc'),
    ('Pressure Support/CPAP', 'ps_or_cpap'),
]

ALL_SLUGS = sorted({slug for _, slug in MECHANICAL + CURATED})


@pytest.mark.parametrize('raw,slug', MECHANICAL)
def test_mechanical_reformat_maps_to_slug(raw, slug):
    assert _norm(raw) == slug


@pytest.mark.parametrize('raw,slug', CURATED)
def test_curated_abbreviation_maps_to_slug(raw, slug):
    assert _norm(raw) == slug


@pytest.mark.parametrize('slug', ALL_SLUGS)
def test_idempotent_on_canonical_slug(slug):
    assert _norm(slug) == slug


def test_null_passes_through():
    assert _norm(None) is None


@pytest.mark.parametrize('messy,slug', [
    ('  Room Air  ', 'room_air'),
    ('ROOM AIR', 'room_air'),
    ('high flow nc', 'hfnc'),
    ('HFNC', 'hfnc'),
    ('Nasal  Cannula', 'nasal_cannula'),
])
def test_site_variants_normalize(messy, slug):
    """Case, padding and repeated separators must not defeat matching."""
    assert _norm(messy) == slug


@pytest.mark.parametrize('blank', ['', '   ', '_', '__'])
def test_value_normalizing_to_empty_becomes_null(blank):
    """Deliberate divergence from normalize_category_value (which returns '').

    A blank device_category must not read as a real device during episode
    construction, so it is normalized to NULL.
    """
    assert _norm(blank) is None
