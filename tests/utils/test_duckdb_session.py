"""Shared DuckDB session (card C-06, contract 4.2): limits, batching, lifecycle.

Machines are faked; no real hardware is read except in one positivity check.
Rounding assumed for memory: int(fraction * base_bytes); tests allow 1 byte slack.
"""
import math
from pathlib import Path

import duckdb
import pytest

from clifpy.utils._duckdb_config import (
    MachineInfo,
    compute_limits,
    duckdb_session,
    stays_per_batch,
)

GiB = 1024**3


def machine(total_gib=64, system="Linux", cpus=8, affinity=None, cg_mem=None,
            cg_cpu=None, environ=None):
    return MachineInfo(
        total_memory_bytes=total_gib * GiB, system=system, cpu_count=cpus,
        affinity_cpus=affinity, cgroup_memory_max_bytes=cg_mem,
        cgroup_cpu_quota=cg_cpu, environ=environ or {},
    )


def close_to(actual, expected):
    assert abs(actual - int(expected)) <= 1, (actual, expected)


# --- 1. memory limits on faked machines (Q4 b) ---------------------------

@pytest.mark.parametrize("m, expected", [
    (machine(32, "Windows"), 0.5 * 32 * GiB),  # Windows takes half
    (machine(500), 0.7 * 500 * GiB),  # elsewhere 70 %
    (machine(500, environ={"SLURM_MEM_PER_NODE": "65536"}), 0.7 * 64 * GiB),  # MB
    (machine(500, environ={"SLURM_MEM_PER_CPU": "4096", "SLURM_CPUS_PER_TASK": "8"}),
     0.7 * 32 * GiB),
    (machine(128, cg_mem=8 * GiB), 0.7 * 8 * GiB),  # cgroup below RAM wins
    (machine(128, cg_mem=None), 0.7 * 128 * GiB),  # cgroup 'max' = no limit
    (machine(64, cg_mem=500 * GiB), 0.7 * 64 * GiB),  # limit above RAM ignored
])
def test_memory_limit_share_of_smaller_limit(m, expected):
    close_to(compute_limits(m).memory_limit_bytes, expected)


def test_slurm_mem_per_cpu_uses_cpus_on_node_when_no_per_task():
    m = machine(500, environ={"SLURM_MEM_PER_CPU": "4096", "SLURM_CPUS_ON_NODE": "4"})
    close_to(compute_limits(m).memory_limit_bytes, 0.7 * 16 * GiB)


def test_override_memory_wins_bytes_and_string():
    m = machine(500, environ={"SLURM_MEM_PER_NODE": "65536"})
    assert compute_limits(m, {"memory_limit": 3 * GiB}).memory_limit_bytes == 3 * GiB
    # DuckDB convention: GB = 10**9 bytes
    assert compute_limits(m, {"memory_limit": "8GB"}).memory_limit_bytes == 8 * 10**9


# --- 2. threads ----------------------------------------------------------

@pytest.mark.parametrize("m, expected", [
    (machine(cpus=64, affinity=8), 8),
    (machine(cpus=64, environ={"SLURM_CPUS_PER_TASK": "4"}), 4),
    (machine(cpus=64, cg_cpu=2.0), 2),
    (machine(cpus=64, cg_cpu=1.5), 2),  # ceil of the quota
    (machine(cpus=16), 16),
    (machine(cpus=64, affinity=8, cg_cpu=2.0, environ={"SLURM_CPUS_PER_TASK": "4"}), 2),
    (machine(cpus=64, cg_cpu=0.2), 1),  # never below 1
])
def test_threads_follow_allowed_cpus(m, expected):
    assert compute_limits(m).threads == expected


def test_override_threads_wins():
    m = machine(cpus=64, affinity=8)
    assert compute_limits(m, {"threads": 3}).threads == 3
    assert compute_limits(m, {"threads": 32}).threads == 32  # even above the allowed CPUs


# --- 3. detect ------------------------------------------------------------

def test_detect_cgroup_v2(tmp_path):
    (tmp_path / "memory.max").write_text("8589934592\n")
    (tmp_path / "cpu.max").write_text("200000 100000\n")
    m = MachineInfo.detect(cgroup_root=str(tmp_path), environ={"SLURM_CPUS_PER_TASK": "4"})
    assert m.cgroup_memory_max_bytes == 8589934592
    assert m.cgroup_cpu_quota == 2.0
    assert m.environ["SLURM_CPUS_PER_TASK"] == "4"


def test_detect_cgroup_v2_max_means_no_limit(tmp_path):
    (tmp_path / "memory.max").write_text("max\n")
    (tmp_path / "cpu.max").write_text("max 100000\n")
    m = MachineInfo.detect(cgroup_root=str(tmp_path), environ={})
    assert m.cgroup_memory_max_bytes is None
    assert m.cgroup_cpu_quota is None


def test_detect_cgroup_v1(tmp_path):
    (tmp_path / "memory").mkdir()
    (tmp_path / "memory" / "memory.limit_in_bytes").write_text("4294967296\n")
    m = MachineInfo.detect(cgroup_root=str(tmp_path), environ={})
    assert m.cgroup_memory_max_bytes == 4294967296


def test_detect_without_cgroup_files(tmp_path):
    m = MachineInfo.detect(cgroup_root=str(tmp_path), environ={})
    assert m.cgroup_memory_max_bytes is None and m.cgroup_cpu_quota is None


def test_detect_real_machine_is_positive():
    m = MachineInfo.detect()
    assert m.total_memory_bytes > 0 and m.cpu_count >= 1
    assert m.system in {"Windows", "Linux", "Darwin"}
    limits = compute_limits(m)
    assert limits.memory_limit_bytes > 0 and limits.threads >= 1


# --- 4. batch size --------------------------------------------------------

@pytest.mark.parametrize("mb", [0.348, 0.164])  # C-01: SOFA-97, ASE
def test_stays_per_batch_grows_with_memory_shrinks_with_cost(mb):
    sizes = [stays_per_batch(g * GiB, mb) for g in (1, 4, 16, 64)]
    assert all(isinstance(s, int) and s >= 1 for s in sizes)
    assert sizes == sorted(sizes) and sizes[0] < sizes[-1]
    assert stays_per_batch(8 * GiB, mb) > stays_per_batch(8 * GiB, mb * 4)


def test_stays_per_batch_at_least_one_when_memory_tiny():
    assert stays_per_batch(1024, 500.0) == 1


def test_stays_per_batch_cheaper_stay_means_bigger_batch():
    assert stays_per_batch(8 * GiB, 0.164) > stays_per_batch(8 * GiB, 0.348)


# --- 5. session lifecycle -------------------------------------------------

def setting(con, name):
    return con.execute(f"SELECT current_setting('{name}')").fetchone()[0]


def test_session_applies_settings_on_private_connection(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    limits = compute_limits(machine(), {"memory_limit": 1 * GiB, "threads": 2})
    before = duckdb.sql("SELECT current_setting('threads')").fetchone()[0]
    with duckdb_session(limits) as con:
        assert isinstance(con, duckdb.DuckDBPyConnection)
        assert con is not duckdb.default_connection and con is not duckdb.default_connection()
        assert int(setting(con, "threads")) == 2
        # DuckDB reports memory_limit as text like '1.0 GiB'
        assert "1" in str(setting(con, "memory_limit"))
        assert str(setting(con, "preserve_insertion_order")).lower() in {"false", "0"}
        assert Path(setting(con, "temp_directory")).resolve().is_relative_to(tmp_path.resolve())
    after = duckdb.sql("SELECT current_setting('threads')").fetchone()[0]
    assert before == after  # global connection untouched


def test_session_explicit_temp_directory(tmp_path):
    spill = tmp_path / "spill_here"
    with duckdb_session(compute_limits(machine()), temp_directory=str(spill)) as con:
        assert Path(setting(con, "temp_directory")).resolve() == spill.resolve()


def test_session_default_spill_under_output_and_removed(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with duckdb_session(compute_limits(machine())) as con:
        spill = Path(setting(con, "temp_directory"))
        assert spill.resolve().parent == (tmp_path / "output").resolve() or \
            (tmp_path / "output").resolve() in spill.resolve().parents
        assert spill.exists()
    assert not spill.exists()
    with pytest.raises(duckdb.ConnectionException):
        con.execute("SELECT 1")


def test_session_cleans_up_when_body_raises(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(RuntimeError, match="boom"):
        with duckdb_session(compute_limits(machine())) as con:
            spill = Path(setting(con, "temp_directory"))
            assert spill.exists()
            raise RuntimeError("boom")
    assert not spill.exists()
    with pytest.raises(duckdb.ConnectionException):
        con.execute("SELECT 1")


def test_session_default_limits_when_none(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with duckdb_session() as con:
        assert con.execute("SELECT 1").fetchone() == (1,)


# --- 6. spill -------------------------------------------------------------

def test_query_over_memory_limit_spills_instead_of_failing(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    limits = compute_limits(machine(), {"memory_limit": "100MB", "threads": 1})
    with duckdb_session(limits) as con:
        # ~5M rows sorted by a hash string is several times 100MB
        n = con.execute(
            "SELECT count(*) FROM (SELECT md5(i::varchar) || md5((i+1)::varchar) h "
            "FROM range(5000000) t(i) ORDER BY h)"
        ).fetchone()[0]
    assert n == 5_000_000
