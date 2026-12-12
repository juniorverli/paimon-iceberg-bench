import pytest

from pib import env


def _host(monkeypatch, *, avail=6000, swap_free=50, psi=1.0, pages=(0, 0), disk_gb=100.0):
    seq = iter([{"pswpin": 0, "pswpout": 0}, {"pswpin": pages[0], "pswpout": pages[1]}] * 100)
    monkeypatch.setattr(env, "swap_pages", lambda: next(seq))
    monkeypatch.setattr(env.time, "sleep", lambda s: None)
    monkeypatch.setattr(env, "meminfo_mb", lambda: {"MemAvailable": avail, "SwapFree": swap_free})
    monkeypatch.setattr(env, "psi_avg60", lambda: psi)

    class Usage:
        free = disk_gb * 1e9

    monkeypatch.setattr(env.shutil, "disk_usage", lambda p: Usage)


def test_full_swap_without_eviction_passes(monkeypatch):
    _host(monkeypatch, swap_free=50, pages=(3000, 30))  # swap-in of stale pages is context only
    ok, state = env.host_ok(3000, window_s=30)
    assert ok and state["swap_free_mb"] == 50


def test_eviction_blocks(monkeypatch):
    _host(monkeypatch, pages=(0, 900))  # 30 pages/s out
    assert not env.host_ok(3000, window_s=30)[0]


def test_gate_gives_up(monkeypatch):
    _host(monkeypatch, avail=1000)
    with pytest.raises(env.HostNotReady):
        env.wait_for_memory(3000, max_wait_s=-1)
