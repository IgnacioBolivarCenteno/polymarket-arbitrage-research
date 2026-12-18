"""The dashboard's answer to "does my use of the machine hurt the observer?": the machine sampler
(canned /proc files and canned macOS command outputs, no real command run), the observer's
events between status files, the 10-s history (new and old file format, max bands), the two
tiles, the observe.db fill, "compare a period" (endpoint and CLI), the pause buttons and the
dashboard's LaunchAgent. No network, no browser."""

from __future__ import annotations

import json
import os
import plistlib
from pathlib import Path

import pytest
from typer.testing import CliRunner

import apab.cli as cli
from apab.observe import dashboard as dash
from apab.observe import machine as mc
from apab.observe.dashboard import Dashboard, History, ObserverTracker, Thresholds
from apab.observe.status import read_json, write_json_atomic
from apab.observe.store import ObservationStore
from apab.observe.supervisor import write_control

NOW = 1_800_000_000_000
H = 3_600_000

# ------------------------------------------------------------------------------------- canned outputs

PROC_STAT_1 = "cpu  1000 0 500 8000 100 0 0 0 0 0\ncpu0 1 2 3 4\n"
PROC_STAT_2 = "cpu  1600 0 700 8200 100 0 0 0 0 0\n"  # +800 busy, +200 idle: 80 % busy
MEMINFO = "MemTotal:       16000000 kB\nMemFree:          500000 kB\nMemAvailable:    6000000 kB\n"
PSI_QUIET = "some avg10=0.00 avg60=0.10 avg300=0.00 total=1\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
PSI_BAD = "some avg10=35.00 avg60=20.0 avg300=5.0 total=1\nfull avg10=12.00 avg60=2.0 avg300=1.0 total=0\n"
NET_DEV_1 = """Inter-|   Receive                                                |  Transmit
 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
    lo: 9999999    100    0    0    0     0          0         0  9999999     100    0    0    0     0       0          0
  eth0: 1000000   1000    0    0    0     0          0         0   200000    1000    0    0    0     0       0          0
docker0: 5000000  1000    0    0    0     0          0         0  5000000    1000    0    0    0     0       0          0
"""
NET_DEV_2 = NET_DEV_1.replace("  eth0: 1000000", "  eth0: 13500000").replace("1000    0    0    0     0       0          0\ndocker0",
                                                                           "1000    0    0    0     0       0          0\ndocker0")
NET_DEV_2 = NET_DEV_2.replace("   200000    1000", "   700000    1000", 1)
WIRELESS = """Inter-| sta-|   Quality        |   Discarded packets               | Missed | WE
 face | tus | link level noise |  nwid  crypt   frag  retry   misc | beacon | 22
 wlan0: 0000   54.  -56.  -256        0      0      0      0      0        0
"""
MAC_SYSCTL = "kern.memorystatus_level: 57\nkern.memorystatus_vm_pressure_level: 1\nhw.memsize: 17179869184\n"
MAC_SYSCTL_WARN = "kern.memorystatus_level: 9\nkern.memorystatus_vm_pressure_level: 2\nhw.memsize: 17179869184\n"
PMSET_NOTES = ("Note: No thermal warning level has been recorded\nNote: No performance warning level has been recorded\n"
               "Note: No CPU power status has been recorded\n")
PMSET_LIMIT = "Note: No thermal warning level has been recorded\nCPU_Scheduler_Limit \t= 100\nCPU_Available_CPUs \t= 10\n" \
              "CPU_Speed_Limit \t= 72\n"
PMSET_WARN = "Thermal warning level set to 2.\nCPU_Speed_Limit \t= 45\n"
NETSTAT_1 = """Name       Mtu   Network       Address            Ipkts Ierrs     Ibytes    Opkts Oerrs     Obytes  Coll
lo0        16384 <Link#1>                         1234     0     567890     1234     0     567890     0
lo0        16384 127           127.0.0.1          1234     -     567890     1234     -     567890     -
en0        1500  <Link#11>   00:00:00:00:00:01  5000000     0 6000000000  3000000     0  400000000     0
en0        1500  192.168.1     192.168.1.20     5000000     - 6000000000  3000000     -  400000000     -
en0        1500  fe80::%en0/64 fe80::1%en0      5000000     - 6000000000  3000000     -  400000000     -
utun0      1380  <Link#15>                          100     0      20000      100     0      20000     0
awdl0      1500  <Link#13>   00:00:00:00:00:02      10     0       9000       10     0       9000     0
"""
NETSTAT_2 = NETSTAT_1.replace("5000000     0 6000000000  3000000     0  400000000",
                              "5000100     0 6025000000  3000100     0  402500000")


def files(mapping):
    """A read_file that serves canned files; each value may be a list (one per read)."""
    state = {k: list(v) if isinstance(v, list) else [v] for k, v in mapping.items()}

    def read(path):
        seq = state.get(path)
        if not seq:
            return None
        return seq.pop(0) if len(seq) > 1 else seq[0]
    return read


def commands(mapping, calls=None):
    state = {k: list(v) if isinstance(v, list) else [v] for k, v in mapping.items()}

    def run(cmd):
        if calls is not None:
            calls.append(tuple(cmd))
        seq = state.get(cmd[0])
        if not seq:
            return None
        return seq.pop(0) if len(seq) > 1 else seq[0]
    return run


class Clock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t


# ------------------------------------------------------------------------------------- parsers


def test_linux_parsers():
    assert mc.parse_proc_stat(PROC_STAT_1) == (1500.0, 9600.0)
    mem = mc.parse_meminfo(MEMINFO)
    assert mem["free_gb"] == pytest.approx(6.144) and mem["total_gb"] == pytest.approx(16.384)
    assert mc.parse_psi(PSI_QUIET) == 0 and mc.parse_psi(PSI_BAD) == 2 and mc.parse_psi("") is None
    assert mc.parse_proc_net_dev(NET_DEV_1) == (1_000_000, 200_000)  # lo and docker0 left out
    assert mc.parse_proc_wireless(WIRELESS) == -56.0 and mc.parse_proc_wireless("") is None


def test_macos_parsers():
    m = mc.parse_mac_sysctl(MAC_SYSCTL)
    assert m["free_gb"] == pytest.approx(17.179869184 * 0.57) and m["pressure"] == 0
    assert mc.parse_mac_sysctl(MAC_SYSCTL_WARN)["pressure"] == 1
    assert mc.parse_mac_sysctl("garbage")["free_gb"] is None
    assert mc.parse_pmset_therm(PMSET_NOTES) == {"speed_limit": None, "warning": 0}  # Apple silicon, nothing slowed
    assert mc.parse_pmset_therm(PMSET_LIMIT) == {"speed_limit": 72, "warning": 0}
    assert mc.parse_pmset_therm(PMSET_WARN) == {"speed_limit": 45, "warning": 2}
    assert mc.parse_pmset_therm("") == {"speed_limit": None, "warning": None}
    # one <Link#> row per interface; address rows, loopback, tunnels and peer links left out
    assert mc.parse_netstat_ib(NETSTAT_1) == (6_000_000_000, 400_000_000)
    assert mc.parse_netstat_ib("no header\nen0 1 2") is None
    assert mc.parse_ps_cpu(" 12.5\n 80,0\n 0.0\n") == pytest.approx(0.925)
    assert mc.parse_memory_pressure("System-wide memory free percentage: 57%") == 57.0


def test_linux_sampler_rates_and_totals_only():
    clock = Clock()
    s = mc.MachineSampler(platform="linux", mono=clock, run_cmd=commands({}),
                          read_file=files({"/proc/stat": [PROC_STAT_1, PROC_STAT_2], "/proc/meminfo": MEMINFO,
                                           "/proc/pressure/memory": PSI_QUIET, "/proc/net/dev": [NET_DEV_1, NET_DEV_2],
                                           "/proc/net/wireless": WIRELESS}))
    first = s.sample()
    assert first["cpu"] is None and first["net_in"] is None  # rates need two samples
    clock.t += 10.0
    second = s.sample()
    cores = os.cpu_count()
    assert second["cpu"] == pytest.approx(0.8 * cores)
    assert second["net_in"] == pytest.approx(12_500_000 / 10 * 8 / 1e6)  # 10 Mbit/s
    assert second["net_out"] == pytest.approx(0.4)
    assert second["mem_free_gb"] == pytest.approx(6.144) and second["mem_pressure"] == 0
    assert second["speed_limit"] is None and second["therm"] is None  # no heat on Linux
    assert second["wifi_dbm"] == -56.0
    # totals only: every value is a number or None, never a name
    assert all(v is None or isinstance(v, int | float) for v in second.values())
    assert s.cost["samples"] == 2 and s.cost["cpu_s"] >= 0


def test_macos_sampler_from_canned_commands_and_heat_every_minute():
    clock, calls = Clock(), []
    s = mc.MachineSampler(platform="darwin", mono=clock, read_file=files({}),
                          run_cmd=commands({"sysctl": MAC_SYSCTL, "pmset": [PMSET_NOTES, PMSET_LIMIT],
                                            "netstat": [NETSTAT_1, NETSTAT_2], "ps": " 50.0\n 30.0\n"}, calls))
    s._mach_failed = True  # no Mach host statistics here: the ps fallback
    a = s.sample()
    assert a["cpu"] == pytest.approx(0.8) and a["speed_limit"] is None and a["therm"] == 0
    assert a["mem_free_gb"] == pytest.approx(9.79, abs=0.01) and a["wifi_dbm"] is None
    clock.t += 10.0
    b = s.sample()
    assert b["net_in"] == pytest.approx(25_000_000 / 10 * 8 / 1e6) and b["net_out"] == pytest.approx(2.0)
    assert sum(1 for c in calls if c[0] == "pmset") == 1  # heat is read at most once a minute
    clock.t += 60.0
    assert s.sample()["speed_limit"] == 72
    assert all(c[0] in ("sysctl", "pmset", "netstat", "ps") for c in calls)


def test_a_failing_platform_gives_nulls_never_an_exception():
    def boom(*_a, **_k):
        raise RuntimeError("no")
    s = mc.MachineSampler(platform="darwin", read_file=boom, run_cmd=boom)
    s._mach_failed = True
    out = s.sample()
    assert out["cpu"] is None and out["mem_free_gb"] is None and out["net_in"] is None
    s = mc.MachineSampler(platform="linux", read_file=lambda p: None, run_cmd=lambda c: None)
    assert s.sample()["cpu"] is None


def test_other_cpu_and_traffic():
    assert mc.other_cpu(2.0, 0.4) == pytest.approx(1.6) and mc.other_cpu(0.3, 0.4) == 0.0
    assert mc.other_cpu(None, 0.4) is None
    # the observer's payload is 1.10 x on the wire in and 0.11 x out (its own overhead is not "other")
    assert mc.other_traffic(20.0, 1.0, 12.0) == pytest.approx(20.0 - 13.2 + 0.0) and mc.other_traffic(None, None, 3) is None
    assert mc.other_traffic(72.2, 7.05, 65.4) == pytest.approx(0.26, abs=0.01)  # the machine, nothing else heavy
    assert mc.other_traffic(78.2, 7.05, 65.4) == pytest.approx(6.26, abs=0.01)  # plus a 6 Mbit/s video stream
    assert mc.other_traffic(5.0, 2.0, None) == pytest.approx(7.0)  # observer stopped: everything is other


# ------------------------------------------------------------------------------------- the observer's samples


def status(t, *, reconnects=0, counts=None, shed=0, cpu=(100.0, {0: 50.0}), pids=(11, {0: 21}), level="ok",
           open_gaps=None, lag=40.0):
    workers = [{"index": i, "pid": pids[1][i], "cpu_s": c, "state": "running", "restarts": 0,
                "rss_mb": 500.0, "lag_p95_ms": 80.0, "controller_level": level, "tokens_subscribed": 100,
                "tokens_usable": 90, "gaps_open": []} for i, c in cpu[1].items()]
    return {"schema": 1, "state": "running", "written_ms": t,
            "process": {"pid": pids[0], "heartbeat_ms": t, "cpu_s": cpu[0], "status_every_s": 5},
            "feed": {"tokens_subscribed": 100, "tokens_usable": 90,
                     "stats": {"mbit_s": 10.0, "reconnects": reconnects, "lagging": 1,
                               "loop_delay_ms": {"p95": 4.0, "max": 30.0},
                               "shards": [{"lag_ms": lag, "lag_max_ms": 900.0}, {"lag_ms": 20.0}]}},
            "gaps": {"open": open_gaps or {}, "counts": counts or {}, "lag_p95_ms": 90.0},
            "controller": {"level": level, "shed": shed, "signals": {"lag_ms": lag, "loop_delay_p95_ms": 4.0}},
            "workers": workers}


def summary_of(doc):
    return dash.summarize(doc, {"alive": True}, {"alive": True, "state": "running"}, None, now_ms=doc["written_ms"])


def test_observer_tracker_turns_counters_into_events_and_cpu_into_cores():
    tr = ObserverTracker()
    d0 = status(NOW, reconnects=3, counts={"lag": 2, "startup": 1}, shed=0)
    first = tr.sample(d0, summary_of(d0))
    assert first["reconnects"] is None and "g_lag" not in first and first.get("obs_cpu") is None
    assert first["feed_lag_max_ms"] == 900.0 and first["usable_share"] == 0.9 and first["level"] == 0
    assert first["loop_delay_max_ms"] == 30.0 and first["lagging"] == 1
    d1 = status(NOW + 10_000, reconnects=5, counts={"lag": 3, "feed_down": 1, "startup": 1, "socket_down": 2},
                shed=300, cpu=(101.0, {0: 54.0}), level="overloaded", open_gaps={"lag": {}, "worker_down": {}})
    s = tr.sample(d1, summary_of(d1))
    assert s["reconnects"] == 2 and s["g_lag"] == 1 and s["g_feed_down"] == 1 and s["g_other"] == 2
    assert s["sheds"] == 300 and s["shed"] == 300 and s["level"] == 3
    assert s["open_mask"] == dash.OPEN_BITS["lag"] | dash.OTHER_OPEN_BIT
    assert s["obs_cpu"] == pytest.approx(0.5) and tr.worker_cpu[0] == pytest.approx(0.4)
    # a worker restarted (new pid, cpu from 0) and the coordinator restarted (counters from 0)
    d2 = status(NOW + 20_000, reconnects=1, counts={"lag": 1}, shed=0, cpu=(1.0, {0: 2.0}), pids=(12, {0: 22}))
    s = tr.sample(d2, summary_of(d2))
    assert s["reconnects"] == 1 and s["g_lag"] == 1 and s["sheds"] == 0
    assert s["obs_cpu"] == pytest.approx(0.3)
    stopped = {**d2, "state": "stopped"}
    assert tr.sample(stopped, summary_of(stopped)).get("obs_cpu") is None and tr.prev_written is None


# ------------------------------------------------------------------------------------- history


def full_sample(t, **over):
    s = {"t": t, "state": "running", "dt": 10.0, "mbit_s": 12.3456, "feed_lag_ms": 45.2, "feed_lag_max_ms": 160.0,
         "loop_delay_ms": 3.2, "loop_delay_max_ms": 30.0, "eval_lag_p95_ms": 88.0, "share_tracked": 0.5641,
         "usable_share": 1.0, "profitable_now": 3, "profit_now_usd": 0.41, "level": 0, "shed": 0, "sheds": 0,
         "reconnects": 0, "lagging": 0, "g_lag": 0, "g_overload": 0, "g_feed_down": 0, "g_other": 0,
         "open_mask": 0, "obs_cpu": 0.381, "cores": 10, "load1": 1.93, "cpu": 0.8, "other_cpu": 0.42,
         "speed_limit": None, "therm": 0, "mem_free_gb": 7.1, "mem_pressure": 0, "net_in": 12.9, "net_out": 0.35,
         "other_net": 0.9, "wifi_dbm": None}
    s.update(over)
    return s


def test_history_file_is_small_and_round_trips(tmp_path):
    path = tmp_path / "h.jsonl"
    h = History(path)
    h.add(full_sample(NOW))
    h.add(full_sample(NOW + 10_000, reconnects=2, g_lag=1, feed_lag_max_ms=21_000.0, state="paused"))
    lines = path.read_text().splitlines()
    assert all(len(line) < 360 for line in lines)  # about 270 bytes: 8 days of 10-s samples ~ 19 MB
    assert "reconnects" not in lines[0] and '"rc"' not in lines[0]  # zero counts are left out
    r = History(path)
    r.load(NOW + 20_000)
    a, b = r.samples
    assert a["reconnects"] == 0 and a["mbit_s"] == pytest.approx(12.35, abs=0.01) and a["speed_limit"] is None
    assert b["state"] == "paused" and b["reconnects"] == 2 and b["feed_lag_max_ms"] == 21_000.0
    assert len(r) == 2 and dash.HISTORY_EVERY_S == 10.0


def test_old_history_lines_still_load(tmp_path):
    path = tmp_path / "old.jsonl"
    path.write_text(json.dumps({"t": NOW, "state": "running", "mbit_s": 12.5, "feed_lag_ms": 40.0,
                                "loop_delay_ms": 2.0, "eval_lag_p95_ms": 30.0, "share_tracked": 0.75,
                                "profitable_now": 2, "profit_now_usd": 1.25}) + "\nnot json\n")
    h = History(path)
    h.load(NOW)
    (s,) = h.samples
    assert s["mbit_s"] == 12.5 and s["dt"] == 30.0 and s["cores"] is None and s["reconnects"] is None
    p = h.series(1, NOW)["points"][0]
    assert p["feed_lag_ms"] == 40.0 and p["measured"] == 0.0


def test_a_ten_second_stall_shows_as_the_bucket_max(tmp_path):
    h = History(tmp_path / "h.jsonl")
    for i in range(360):  # one hour of 10-s samples; one of them stalled 20 s behind
        lag = 20_000.0 if i == 200 else 45.0
        h.add(full_sample(NOW - H + i * 10_000, feed_lag_ms=lag, feed_lag_max_ms=lag * 2,
                          reconnects=1 if i in (100, 101) else 0))
    series = h.series(1, NOW, max_points=12)  # 5-minute buckets
    worst = max(series["points"], key=lambda p: p["feed_lag_ms_max"])
    assert worst["feed_lag_ms_max"] == 20_000.0 and worst["feed_lag_ms"] < 1000  # the mean hides it, the max not
    assert worst["feed_lag_max_ms"] == 40_000.0
    assert sum(p["reconnects"] for p in series["points"]) == 2  # counts are summed, not averaged
    assert all(p["measured"] == 1.0 for p in series["points"])


# ------------------------------------------------------------------------------------- the two tiles


def test_observer_tile_rule():
    th = Thresholds()
    no_pause = {"paused": False}
    doc = status(NOW)
    v = dash.observer_verdict(summary_of(doc), doc, no_pause, th, now_ms=NOW)
    assert v["word"] == "keeping up" and v["tone"] == "ok"
    # "behind" only by the controller's rule; set-aside relationships and a late network say so
    for d, word in ((status(NOW, level="overloaded"), "behind"), (status(NOW, shed=12), "partly followed"),
                    (status(NOW, lag=1500.0), "network late"),
                    (status(NOW, open_gaps={"feed_down": {"since_ms": NOW - 5000}}), "network late"),
                    (status(NOW, open_gaps={"overload": {"since_ms": NOW - 5000}}), "behind")):
        v = dash.observer_verdict(summary_of(d), d, no_pause, th, now_ms=NOW)
        assert v["word"] == word and v["tone"] == "warn" and v["reasons"], d["controller"]
    d = status(NOW, open_gaps={"archive_drop": {"since_ms": NOW}})  # not a sign of falling behind
    assert dash.observer_verdict(summary_of(d), d, no_pause, th, now_ms=NOW)["word"] == "keeping up"
    stopped = {**doc, "state": "stopped"}
    s = summary_of(stopped)
    p = dash.observer_verdict(s, stopped, {"paused": True, "until_ms": NOW + H}, th, now_ms=NOW)
    assert p["word"] == "paused" and p["tone"] == "neutral" and "resumes by itself" in p["detail"]
    p = dash.observer_verdict(s, stopped, {"paused": True, "until_ms": None}, th, now_ms=NOW)
    assert "until resumed" in p["detail"]
    assert dash.observer_verdict(s, stopped, no_pause, th, now_ms=NOW)["word"] == "not running"


def test_machine_tile_rule_and_the_two_together():
    th = Thresholds()
    quiet = {"cores": 10, "cpu": 0.8, "other_cpu": 0.4, "load1": 1.9, "mem_free_gb": 7.0, "mem_pressure": 0,
             "other_net": 0.9, "net_in": 13.0, "speed_limit": None, "therm": 0}
    assert dash.machine_verdict(quiet, th)["word"] == "quiet"
    for over in ({"other_cpu": 3.0}, {"mem_pressure": 1}, {"mem_free_gb": 1.5}, {"other_net": 6.0}, {"load1": 11.0}):
        v = dash.machine_verdict({**quiet, **over}, th)
        assert v["word"] == "busy" and v["busy"], over
    assert dash.machine_verdict({**quiet, "speed_limit": 72, "other_cpu": 5.0}, th)["word"] == "hot"
    assert dash.machine_verdict({**quiet, "therm": 2}, th)["word"] == "hot"
    assert dash.machine_verdict(None, th)["word"] == "not measured"
    # a Wi-Fi stall with a quiet machine is never blamed on the machine
    text = dash.together({"word": "behind"}, {"word": "quiet"})
    assert "does not coincide with your use" in text and "network" in text
    assert "coincide" in dash.together({"word": "behind"}, {"word": "busy"})
    assert dash.together({"word": "keeping up"}, {"word": "quiet"}) is None


def test_thresholds_come_from_the_controller_settings():
    class Ctl:
        high_lag_ms, high_loop_ms, emergency_lag_ms = 800.0, 200.0, 0.0

    class Obs:
        controller = Ctl()

    class Poly:
        max_feed_lag_ms = 1500.0

    class Settings:
        observe, polymarket = Obs(), Poly()

    th = dash.thresholds_from(Settings())
    assert (th.high_lag_ms, th.high_loop_ms, th.emergency_lag_ms) == (800.0, 200.0, 1500.0)
    assert dash.thresholds_from(object()) == Thresholds()


# ------------------------------------------------------------------------------------- the app


class FakeMac:
    def __init__(self, **values):
        self.values = {"cores": 10, "load1": 1.9, "cpu": 0.82, "speed_limit": None, "therm": 0, "mem_free_gb": 7.1,
                       "mem_total_gb": 17.2, "mem_pressure": 0, "net_in": 12.9, "net_out": 0.35, "wifi_dbm": None}
        self.values.update(values)
        self.cost = {"cpu_s": 0.0, "samples": 0}

    def sample(self):
        self.cost["cpu_s"] += 0.002
        self.cost["samples"] += 1
        return dict(self.values)


def write_run(data: Path, doc: dict) -> None:
    od = data / "observe"
    write_json_atomic(od / "status.json", doc)
    write_json_atomic(od / "supervisor.json", {"state": "running", "pid": os.getpid(), "want": "running",
                                               "restart_count": 0, "restarts": []})


def test_status_has_the_tiles_the_workers_and_the_sampler_cost(tmp_path):
    clock = {"now": NOW}
    doc = status(NOW, pids=(os.getpid(), {0: os.getpid(), 1: os.getpid()}), cpu=(10.0, {0: 50.0, 1: 40.0}))
    doc["workers"][1]["last_exit"] = {"at_ms": NOW - H, "reason": "hang", "exit_code": None}
    write_run(tmp_path, doc)
    app = Dashboard(tmp_path, wall_ms=lambda: clock["now"], machine=FakeMac(cpu=3.0))
    first = app.sample_history()
    assert first["cores"] == 10 and first["other_cpu"] == pytest.approx(3.0)  # no observer CPU yet
    clock["now"] += 10_000
    doc2 = status(NOW + 10_000, pids=(os.getpid(), {0: os.getpid(), 1: os.getpid()}), cpu=(10.5, {0: 54.0, 1: 42.0}))
    doc2["workers"][1]["last_exit"] = doc["workers"][1]["last_exit"]
    write_run(tmp_path, doc2)
    second = app.sample_history()
    assert second["obs_cpu"] == pytest.approx(0.65) and second["other_cpu"] == pytest.approx(2.35)
    assert second["other_net"] == pytest.approx(12.9 - 10.0 * 1.10)  # (out 0.35 is under the observer's own 1.1)
    st = json.loads(app.get("/api/status", {}).body)
    assert st["observer"]["word"] == "keeping up" and st["machine"]["word"] == "quiet"
    assert st["machine"]["sampler_cost"]["cpu_ms_per_sample"] == pytest.approx(2.0)
    assert [w["name"] for w in st["workers"]] == ["worker 0", "worker 1"]
    assert st["workers"][0]["cpu"] == pytest.approx(0.4) and st["workers"][1]["last_exit"] == "hang"
    assert st["thresholds"]["high_lag_ms"] == 1000.0
    # the per-worker controller's shed count comes from the workers' own files
    write_json_atomic(tmp_path / "observe" / "workers" / "worker-0.json", {"controller": {"shed": 7}})
    write_json_atomic(tmp_path / "observe" / "workers" / "worker-1.json", {"controller": {"shed": 5}})
    del doc2["controller"]["shed"]
    write_run(tmp_path, doc2)
    clock["now"] += 10_000
    assert app.sample_history()["shed"] == 12
    st = json.loads(app.get("/api/status", {}).body)
    assert st["observer"]["word"] == "partly followed" and "12 relationships" in st["observer"]["reasons"][0]


def test_single_process_table_row(tmp_path):
    doc = status(NOW, pids=(os.getpid(), {}), cpu=(10.0, {}))
    del doc["workers"]
    write_run(tmp_path, doc)
    app = Dashboard(tmp_path, wall_ms=lambda: NOW, machine=FakeMac())
    (row,) = json.loads(app.get("/api/status", {}).body)["workers"]
    assert row["name"] == "observer (one process)" and row["tokens"] == 100


def test_pause_buttons_write_the_control_file(tmp_path):
    write_run(tmp_path, status(NOW, pids=(os.getpid(), {0: os.getpid()})))
    app = Dashboard(tmp_path, wall_ms=lambda: NOW, machine=FakeMac())
    hdr = {"Host": "127.0.0.1:8765", dash.TOKEN_HEADER: app.token}
    r = app.post("/api/control", hdr, b'{"action": "pause", "minutes": 30}')
    assert r.status == 200 and json.loads(r.body)["resume_at_ms"] == NOW + 30 * 60_000
    ctl = read_json(tmp_path / "observe" / "control.json")
    assert ctl["want"] == "stopped" and ctl["action"] == "pause" and ctl["resume_at_ms"] == NOW + 1_800_000
    # the observer stopped: the tiles and the history say paused, in a neutral colour
    write_run(tmp_path, {**status(NOW), "state": "stopped"})
    st = json.loads(app.get("/api/status", {}).body)
    assert st["pause"]["paused"] and st["observer"]["word"] == "paused" and st["observer"]["tone"] == "neutral"
    assert app.sample_history()["state"] == "paused"
    assert app.post("/api/control", hdr, b'{"action": "pause", "minutes": null}').status == 200
    assert read_json(tmp_path / "observe" / "control.json")["resume_at_ms"] is None
    for bad in (b'{"action": "pause", "minutes": 0}', b'{"action": "pause", "minutes": "30"}',
                b'{"action": "pause", "minutes": true}', b'{"action": "pause", "minutes": 99999}'):
        assert app.post("/api/control", hdr, bad).status == 400
    r = app.post("/api/control", hdr, b'{"action": "resume"}')
    assert r.status == 200 and read_json(tmp_path / "observe" / "control.json")["want"] == "running"
    assert not json.loads(app.get("/api/status", {}).body)["pause"]["paused"]
    # still behind the token
    assert app.post("/api/control", {"Host": "127.0.0.1"}, b'{"action": "pause", "minutes": 30}').status == 403


def test_write_control_pause_document(tmp_path):
    doc = write_control(tmp_path, "pause", resume_at_ms=NOW, wall_ms=lambda: NOW - 1)
    assert {k: doc[k] for k in ("want", "action", "resume_at_ms")} == {"want": "stopped", "action": "pause",
                                                                        "resume_at_ms": NOW}
    assert doc["nonce"] and "resume_at_ms" not in write_control(tmp_path, "stop")


def test_the_page_has_the_new_parts(tmp_path):
    page = Dashboard(tmp_path, machine=FakeMac()).page().body.decode()
    for needle in ('data-minutes="30"', 'data-minutes="120"', "Pause until I resume", 'data-action="resume"',
                   'id="obs-tile"', 'id="mach-tile"', 'id="cmp-form"', 'id="workers"', "/api/compare"):
        assert needle in page


# ------------------------------------------------------------------------------------- observe.db and compare


def make_db(data: Path) -> None:
    store = ObservationStore(data / "observe.db")
    store.insert("obs_sessions", {"started_ms": NOW - 6 * H, "ended_ms": NOW - 5 * H, "end_reason": "stopped: pause"})
    store.insert("obs_sessions", {"started_ms": NOW - 4 * H})
    store.insert("obs_controller", {"session_id": 2, "ts_ms": NOW - 4 * H, "action": "level", "level": "ok"})
    store.insert("obs_controller", {"session_id": 2, "ts_ms": NOW - 3.5 * H, "action": "level", "level": "emergency"})
    store.insert("obs_controller", {"session_id": 2, "ts_ms": NOW - 3.5 * H + 60_000, "action": "level",
                                    "level": "recovering"})
    for i in range(3):
        store.insert("obs_controller", {"session_id": 2, "ts_ms": NOW - 3.5 * H + 1000, "action": "shed", "rid": f"r{i}"})
    store.insert("obs_gaps", {"session_id": 2, "kind": "lag", "start_ms": NOW - 3.2 * H, "end_ms": NOW - 3.2 * H + 90_000,
                              "detail": {"peak_lag_ms": 22839.0}})
    store.insert("obs_gaps", {"session_id": 2, "kind": "feed_down", "start_ms": NOW - 3 * H, "end_ms": NOW - 3 * H + 5000,
                              "detail": {}})
    store.close()


def test_holes_in_the_history_are_filled_from_observe_db(tmp_path):
    make_db(tmp_path)
    app = Dashboard(tmp_path, wall_ms=lambda: NOW, machine=FakeMac())
    rows = app.period_rows(NOW - 6 * H, NOW - 2 * H)
    assert rows and all(r["src"] == "db" for r in rows) and all(r.get("cores") is None for r in rows)
    by = {r["t"] - dash.DB_STEP_MS: r for r in rows}
    assert by[NOW - 5.5 * H]["state"] == "running" and by[NOW - 4.5 * H]["state"] == "paused"
    assert by[NOW - 3.7 * H]["level"] == 0
    em = by[(NOW - 3.5 * H) // 60_000 * 60_000]
    assert em["level"] == 4 and em["sheds"] == 3
    lag = by[(NOW - 3.2 * H) // 60_000 * 60_000]
    assert lag["g_lag"] == 1 and lag["feed_lag_max_ms"] == 22839.0 and lag["open_mask"] & 1
    st = dash.period_stats(rows, NOW - 6 * H, NOW - 2 * H)
    assert st["g_lag"] == 1 and st["g_feed_down"] == 1 and st["sheds"] == 3 and st["level_worst"] == "emergency"
    assert st["machine_share"] == 0 and st["paused_min"] == pytest.approx(60, abs=1)
    series = json.loads(app.get("/api/history", {"hours": ["6"]}).body)
    assert any(p.get("src") == "db" for p in series["points"])


def test_compare_a_busy_hour_with_the_hours_around_it(tmp_path):
    app = Dashboard(tmp_path, wall_ms=lambda: NOW, machine=FakeMac())
    start = NOW - 3 * H
    samples = []
    for i in range(3 * 360):
        t = start + i * 10_000
        busy = H <= i * 10_000 < 2 * H
        samples.append(full_sample(t, other_cpu=4.0 if busy else 0.4, other_net=6.0 if busy else 0.5,
                                   feed_lag_ms=150.0 if busy else 45.0, feed_lag_max_ms=2500.0 if busy else 160.0,
                                   reconnects=1 if i in (500, 600) else 0))
    # ten minutes paused in the busy hour: left out of the observer's figures
    for s in samples[400:460]:
        s.update(state="paused", feed_lag_ms=99_999.0, feed_lag_max_ms=None, reconnects=0)
    for s in samples:
        app.history.add(s)
    r = json.loads(app.get("/api/compare", {"from": [str(start + H)], "to": [str(start + 2 * H)]}).body)
    rows = {x["key"]: x for x in r["rows"]}
    assert rows["other_cpu_mean"]["during"] == pytest.approx(4.0) and rows["other_cpu_mean"]["before"] == pytest.approx(0.4)
    assert rows["other_net_mean"]["during"] == pytest.approx(6.0)
    assert rows["feed_lag_max"]["during"] == 2500.0 and rows["feed_lag_max"]["after"] == 160.0
    assert rows["feed_lag_p95"]["during"] == 150.0  # the paused samples are not in it
    assert rows["reconnects"]["during"] == 2 and rows["reconnects"]["before"] == 0
    assert rows["paused_min"]["during"] == pytest.approx(10.0)
    assert r["periods"]["before"] == {"from_ms": start, "to_ms": start + H}
    # ISO times (UTC without a zone) give the same; the period running into the future is cut at now
    iso = json.loads(app.get("/api/compare", {"from": ["2027-01-15T05:00"], "to": ["2027-01-15T06:00Z"]}).body)
    assert iso["from_ms"] == dash.parse_time("2027-01-15T05:00:00+00:00")
    late = json.loads(app.get("/api/compare", {"from": [str(NOW - H // 2)], "to": [str(NOW + H)]}).body)
    assert late["periods"]["during"]["to_ms"] == NOW and any("not ended" in n for n in late["notes"])
    for bad in ({"from": ["x"], "to": ["1"]}, {"from": [str(NOW)], "to": [str(NOW - 1)]}, {}):
        assert app.get("/api/compare", bad).status == 400


def test_compare_on_the_command_line(tmp_path, monkeypatch):
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndata_dir = "{tmp_path / "data"}"\ndb_path = "{tmp_path / "apab.db"}"\n')
    h = History(tmp_path / "data" / "observe" / dash.HISTORY_FILENAME)
    for i in range(30):
        h.add(full_sample(NOW - H + i * 120_000, reconnects=1 if i == 15 else 0))
    monkeypatch.setattr(dash.time, "time", lambda: NOW / 1000)
    r = CliRunner().invoke(cli.app, ["--config", str(cfg), "observe", "dashboard-compare", "--from",
                                     str(NOW - 40 * 60_000), "--to", str(NOW - 20 * 60_000), "--json"])
    assert r.exit_code == 0, r.output
    out = json.loads(r.output)
    assert {x["key"]: x for x in out["rows"]}["reconnects"]["during"] == 1
    r = CliRunner().invoke(cli.app, ["--config", str(cfg), "observe", "dashboard-compare", "--from",
                                     "2027-01-15T05:00", "--to", "2027-01-15T06:00"])
    assert r.exit_code == 0 and "Other programs' CPU: mean" in r.output and "before" in r.output
    r = CliRunner().invoke(cli.app, ["--config", str(cfg), "observe", "dashboard-compare", "--from", "soon",
                                     "--to", "later"])
    assert r.exit_code == 1


# ------------------------------------------------------------------------------------- LaunchAgent


def test_the_dashboards_launch_agent_is_local_and_read_only_by_default(tmp_path, monkeypatch):
    data = plistlib.loads(dash.launchd_plist(program=["py", "-m", "apab.cli", "observe", "dashboard", "--host",
                                                      "127.0.0.1"], working_dir=tmp_path, log_dir=tmp_path))
    assert data["Label"] == "com.apab.dashboard" and data["KeepAlive"] and data["ProcessType"] == "Background"
    assert data["StandardErrorPath"].endswith("dashboard.err.log")
    for bad in (["x", "--allow-control"], ["x", "--host", "0.0.0.0"]):
        with pytest.raises(ValueError):
            dash.launchd_plist(program=bad, working_dir=tmp_path, log_dir=tmp_path)
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndata_dir = "{tmp_path / "data"}"\n')
    monkeypatch.setenv("HOME", str(tmp_path))
    r = CliRunner().invoke(cli.app, ["--config", str(cfg), "observe", "install-launchd", "--dashboard", "--print"])
    assert r.exit_code == 0, r.output
    assert "com.apab.dashboard" in r.output and "<string>dashboard</string>" in r.output
    assert "--allow-control" not in r.output and "127.0.0.1" in r.output
    r = CliRunner().invoke(cli.app, ["--config", str(cfg), "observe", "install-launchd", "--print"])
    assert "com.apab.observe" in r.output and "<string>supervise</string>" in r.output
