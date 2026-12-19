"""How `site_tz` is resolved, and that the resolution survives a hostile environment.

Resolution is two steps, which is worth keeping distinct:

1. **resolve** — explicit ``site_tz`` argument, else ``timezone`` from the config file,
   else ``None``
2. **apply** — convert to the resolved zone, or to UTC when resolution produced nothing

The UTC default is the last resort *after* resolution, not a competing rule.

Step 2 of resolution used to be skipped whenever the caller passed ``table_path`` and
``table_format_type`` explicitly — the most common call shape — so a configured site
timezone was silently ignored and everything came back UTC.
"""

from pathlib import Path

import duckdb
import pandas as pd
import polars as pl
import pytest
import yaml

from clifpy.utils.io import load_data


@pytest.fixture
def eastern_site(tmp_path):
    """A CLIF directory whose config declares US/Eastern, holding MIMIC-shaped data.

    Two rows — one summer, one winter — dated ~150 years forward, the way CLIF-MIMIC
    de-identifies. Both encode an intended 13:00 US/Eastern: MIMIC's ETL localized with
    pytz, whose DST table is frozen past 2037, so both land on 18:00 UTC (EST, -5).
    """
    duckdb.sql("SET timezone='UTC'")
    duckdb.sql(f"""COPY (
        SELECT '1'::VARCHAR AS hospitalization_id,
               TIMESTAMPTZ '2180-07-15 18:00:00-00' AS recorded_dttm,
               'heart_rate' AS vital_category, 88.0 AS vital_value
        UNION ALL
        SELECT '2', TIMESTAMPTZ '2180-12-15 18:00:00-00', 'heart_rate', 92.0
    ) TO '{tmp_path}/clif_vitals.parquet' (FORMAT PARQUET)""")
    (tmp_path / "config.yaml").write_text(
        f'data_directory: "{tmp_path.as_posix()}"\nfiletype: "parquet"\ntimezone: "US/Eastern"\n',
        encoding="utf-8",
    )
    return str(tmp_path), str(tmp_path / "config.yaml")


def _tz(df):
    return df.schema["recorded_dttm"].time_zone


@pytest.mark.tz_conversion
def test_config_timezone_used_when_paths_omitted(eastern_site):
    directory, cfg = eastern_site
    assert _tz(load_data("vitals", config_path=cfg)) == "US/Eastern"


@pytest.mark.tz_conversion
def test_config_timezone_used_when_paths_given_explicitly(eastern_site):
    """The regression: passing the path must not discard the configured timezone."""
    directory, cfg = eastern_site
    assert _tz(load_data("vitals", directory, "parquet", config_path=cfg)) == "US/Eastern"


@pytest.mark.tz_conversion
def test_explicit_site_tz_beats_config(eastern_site):
    directory, cfg = eastern_site
    got = load_data("vitals", directory, "parquet", config_path=cfg, site_tz="US/Central")
    assert _tz(got) == "US/Central"


@pytest.mark.tz_conversion
def test_utc_when_no_config_resolves(demo_dir, tmp_path, monkeypatch):
    """No config anywhere is a supported state, not an error: fall back to UTC."""
    monkeypatch.chdir(tmp_path)          # nothing auto-detectable in cwd
    got = load_data("vitals", demo_dir, "parquet", sample_size=5)
    assert _tz(got) == "UTC"


@pytest.mark.tz_conversion
@pytest.mark.parametrize("fmt", ["polars", "polars_lazy", "pandas"])
def test_mimic_from_a_non_eastern_machine(eastern_site, hostile_default_tz, fmt):
    """The real-world case: MIMIC data, Eastern config, analyst on a Chicago machine.

    Three hazards at once, and all three must hold:

    - the configured zone wins even though the paths were passed explicitly
    - the machine/connection zone (America/Chicago, via hostile_default_tz) never leaks
    - DST stays frozen, matching MIMIC's pytz encoder -- summer and winter both read
      13:00. A rule-projecting decoder would give 14:00 in summer and 13:00 in winter,
      a one-hour split across the year that would look like real variation.
    """
    directory, cfg = eastern_site
    got = load_data("vitals", directory, "parquet", config_path=cfg, return_format=fmt)

    if fmt == "pandas":
        assert str(got["recorded_dttm"].dt.tz) == "US/Eastern"
        assert list(got["recorded_dttm"].dt.hour) == [13, 13]
    else:
        if isinstance(got, pl.LazyFrame):
            got = got.collect()
        assert got.schema["recorded_dttm"].time_zone == "US/Eastern"
        assert got["recorded_dttm"].dt.hour().to_list() == [13, 13]


@pytest.mark.tz_conversion
def test_polars_and_pandas_agree_on_mimic_dates(eastern_site, hostile_default_tz):
    """Both load paths decode far-future dates identically."""
    directory, cfg = eastern_site
    common = dict(table_path=directory, table_format_type="parquet", config_path=cfg)
    pl_hours = load_data("vitals", **common, return_format="polars")["recorded_dttm"].dt.hour().to_list()
    pd_hours = list(load_data("vitals", **common, return_format="pandas")["recorded_dttm"].dt.hour)
    assert pl_hours == pd_hours == [13, 13]


@pytest.fixture
def malformed_config(tmp_path):
    """The Windows failure on any OS: ``\\U`` is an invalid escape in a double-quoted YAML string."""
    # \U needs 8 hex digits, so "\Udata" is invalid; the path is not a real user folder.
    cfg = tmp_path / "bad_config.yaml"
    cfg.write_text('data_directory: "D:\\Udata\\site"\nfiletype: "parquet"\ntimezone: "US/Eastern"\n',
                   encoding="utf-8")
    return str(cfg)


@pytest.mark.tz_conversion
def test_explicit_malformed_config_raises_when_paths_given(eastern_site, malformed_config):
    """KC 2026-12-04: a config the user named that fails to load must not fall back to UTC."""
    directory, _ = eastern_site
    with pytest.raises(yaml.YAMLError, match=r"Invalid YAML in configuration file .*bad_config\.yaml"):
        load_data("vitals", directory, "parquet", config_path=malformed_config)


@pytest.mark.tz_conversion
def test_explicit_malformed_config_raises_when_paths_omitted(malformed_config):
    with pytest.raises(yaml.YAMLError, match=r"Invalid YAML in configuration file .*bad_config\.yaml"):
        load_data("vitals", config_path=malformed_config)


@pytest.mark.tz_conversion
def test_missing_explicit_config_path_raises_when_paths_given(demo_dir, tmp_path):
    """An explicit config_path that does not exist must not fall back to UTC."""
    with pytest.raises(FileNotFoundError, match="Configuration file not found"):
        load_data("vitals", demo_dir, "parquet", config_path=str(tmp_path / "nope.yaml"))


@pytest.mark.tz_conversion
def test_malformed_cwd_config_raises_when_paths_given(demo_dir, tmp_path, monkeypatch):
    """An auto-detected config that exists but does not load must not fall back to UTC."""
    # \U needs 8 hex digits, so "\Udata" is invalid.
    (tmp_path / "config.yaml").write_text(
        'data_directory: "D:\\Udata\\site"\n', encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    with pytest.raises(yaml.YAMLError, match="Invalid YAML in configuration file"):
        load_data("vitals", demo_dir, "parquet")


@pytest.mark.tz_conversion
def test_valid_cwd_config_timezone_used_when_paths_given(eastern_site, monkeypatch):
    directory, cfg = eastern_site
    monkeypatch.chdir(directory)
    assert _tz(load_data("vitals", directory, "parquet")) == "US/Eastern"


@pytest.mark.tz_conversion
@pytest.mark.parametrize("name, text", [
    ("config.json", '{"name": "some-other-tool", "version": 2}'),
    ("config.yaml", ""),
])
def test_foreign_cwd_config_without_timezone_gives_utc(demo_dir, tmp_path, monkeypatch, name, text):
    """A config in the working directory that is not a CLIF config must not break an explicit-path load."""
    (tmp_path / name).write_text(text, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    assert _tz(load_data("vitals", demo_dir, "parquet")) == "UTC"


@pytest.mark.tz_conversion
def test_incomplete_cwd_config_timezone_still_used(demo_dir, tmp_path, monkeypatch):
    """Only ``timezone`` is read from an auto-detected config; its missing fields are not an error."""
    (tmp_path / "config.json").write_text('{"timezone": "US/Eastern"}', encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    assert _tz(load_data("vitals", demo_dir, "parquet")) == "US/Eastern"


@pytest.mark.tz_conversion
def test_explicit_incomplete_config_raises_when_paths_given(demo_dir, tmp_path):
    """An explicit config_path keeps full validation."""
    cfg = tmp_path / "partial.json"
    cfg.write_text('{"timezone": "US/Eastern"}', encoding="utf-8")
    with pytest.raises(ValueError, match="Missing required fields"):
        load_data("vitals", demo_dir, "parquet", config_path=str(cfg))
