"""The course schedule replaces the default golden jobs and keeps its state.

Nothing here spends a search: the runner's phase logic is pure, and `--preview` returns
before any request.
"""
import importlib.util
import json
import random
import re
import sys
import tomllib
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

DEPLOY = Path(__file__).resolve().parents[1] / "Metric" / "deploy"
RUNNER = DEPLOY / "course" / "run_golden.py"
MEASURE = DEPLOY / "course" / "measure_golden.py"
ISEL = DEPLOY.parents[1] / "IndexSelectionV2" / "config" / "isel.toml"
TAIPEI = ZoneInfo("Asia/Taipei")


def _jobs(name):
    lines = (DEPLOY / name).read_text().splitlines()
    return [line for line in lines if line.strip() and not line.lstrip().startswith("#")]


def _runner(monkeypatch, state):
    monkeypatch.setenv("GOLDEN_COURSE_STATE", str(state))
    spec = importlib.util.spec_from_file_location("run_golden", RUNNER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _measure(monkeypatch, state):
    monkeypatch.setenv("GOLDEN_COURSE_STATE", str(state))
    monkeypatch.syspath_prepend(str(MEASURE.parent))
    monkeypatch.delitem(sys.modules, "run_golden", raising=False)
    spec = importlib.util.spec_from_file_location("measure_golden", MEASURE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _ticks(job):
    """The minutes, hours, days and months a crontab line runs at."""
    fields = job.split()[:4]

    def expand(field, first, last):
        out = set()
        for part in field.split(","):
            span, _, step = part.partition("/")
            if span == "*":
                lo, hi = first, last
            else:
                lo, _, hi = span.partition("-")
                lo, hi = int(lo), int(hi or lo)
            out.update(range(lo, hi + 1, int(step or 1)))
        return out

    return tuple(expand(f, *span) for f, span in
                 zip(fields, [(0, 59), (0, 23), (1, 31), (1, 12)], strict=True))


def test_the_course_crontab_has_no_default_golden_job():
    jobs = _jobs("crontab.course-202612")
    assert not [j for j in jobs if "--create" in j]
    (runner,) = [j for j in jobs if "run_golden.py" in j]
    assert "/root/WebSearchEngine/Metric/deploy/course/run_golden.py" in runner
    # One job: the measure runs in the tick the last phase ends.
    (measure,) = [j for j in jobs if "measure_golden.py" in j]
    assert measure == runner and runner.index("run_golden.py") < runner.index("measure_golden")
    for arg in ("--metric_db_url", "--crawler_db_url", "--select_db_url"):
        assert arg in measure
    # The hourly status and export stay; the export shares the dashboard copy's lock.
    assert [j for j in jobs if "--measure status" in j]
    (export,) = [j for j in jobs if "migrate.py" in j]
    assert 'flock "$GOLDEN_COURSE_STATE/migrate.lock"' in export


def test_the_default_crontab_keeps_its_two_golden_jobs():
    jobs = _jobs("crontab")
    assert len([j for j in jobs if "--create" in j]) == 2
    assert not [j for j in jobs if "run_golden.py" in j]
    assert not [j for j in jobs if "measure_golden.py" in j]


def test_only_dates_decide_when_a_phase_starts(monkeypatch, tmp_path):
    run = _runner(monkeypatch, tmp_path)
    (job,) = [j for j in _jobs("crontab.course-202612") if "run_golden.py" in j]
    minutes, hours, days, months = _ticks(job)
    # Every hour of every day, so a new date or time needs no crontab change.
    assert (hours, days, months) == (set(range(24)), set(range(1, 32)), set(range(1, 13)))
    for day, steps in run.DATES.items():
        for _, start, _ in steps:
            utc = datetime.combine(day, start, TAIPEI).astimezone(UTC)
            assert any((m - utc.minute) % 60 < 5 for m in minutes)


def test_the_phases_run_in_order_and_retry_at_most_three_times(monkeypatch, tmp_path):
    run = _runner(monkeypatch, tmp_path)
    day = datetime(2026, 12, 1, tzinfo=TAIPEI)

    def at(hhmm, state):
        h, m = map(int, hhmm.split(":"))
        return run.scheduled(day + timedelta(hours=h, minutes=m), state)

    assert at("08:04", {}) is None
    assert at("08:05", {}) == ("seed", 10)
    assert at("08:30", {"seed": "done"}) is None
    assert at("09:00", {"seed": "done"}) == ("random", 1000)
    # The caller holds run.lock: a phase still `running` lost its process.
    assert at("08:30", {"seed": "running", "seed_attempts": 1}) == ("seed", 10)
    assert at("09:00", {"seed": "failed"}) == ("seed", 10)
    # A seed that made a batch never runs again, or the day would hold two.
    assert at("09:00", {"seed": "failed", "batch_id": 23}) is None
    done = {"batch_id": 23, "seed": "done"}
    assert at("09:30", {**done, "random": "failed", "random_attempts": 2}) == ("random", 1000)
    assert at("09:30", {**done, "random": "failed", "random_attempts": 3}) is None
    assert at("15:00", {**done, "random": "failed", "random_attempts": 3}) is None
    assert at("15:00", {"seed": "done", "random": "done"}) == ("head", 1000)
    assert at("19:45", {"seed": "done", "random": "done", "head": "done"}) is None
    dec8 = datetime(2026, 12, 8, 9, tzinfo=TAIPEI)
    assert run.scheduled(dec8, {"seed": "done"}) == ("head", 950)


def test_each_batch_is_measured_once_after_its_last_phase(monkeypatch, tmp_path):
    m = _measure(monkeypatch, tmp_path)
    dec1, dec8 = datetime(2026, 12, 1).date(), datetime(2026, 12, 8).date()
    full = {"batch_id": 23, "seed": "done", "random": "done", "head": "done"}
    assert m.due(dec1, full) == ["random", "head"]
    assert m.due(dec8, {"batch_id": 24, "seed": "done", "head": "done"}) == ["head"]
    assert m.due(dec1, {**full, "head": "running"}) is None
    assert m.due(dec1, {**full, "head": "failed"}) is None
    assert m.due(dec1, {k: v for k, v in full.items() if k != "batch_id"}) is None
    assert m.due(dec1, {**full, "measure": "done"}) is None
    assert m.due(dec1, {**full, "measure": "failed"}) is None
    assert m.due(dec1, {**full, "measure_attempts": 1}) == ["random", "head"]
    assert m.due(datetime(2026, 12, 2).date(), full) is None


def test_the_measure_records_its_outcome_in_the_runner_state(monkeypatch, tmp_path):
    m = _measure(monkeypatch, tmp_path)
    now = datetime(2026, 12, 8, 10, 20, tzinfo=TAIPEI)
    fixed = type("Fixed", (datetime,), {"now": classmethod(lambda cls, tz=None: now)})
    monkeypatch.setattr(m, "datetime", fixed)
    monkeypatch.setattr(sys, "argv", ["measure_golden.py", "--metric_db_url", "m",
                                      "--crawler_db_url", "c", "--select_db_url", "s",
                                      "--max-attempts", "2"])
    path = tmp_path / "2026-12-08.json"
    path.write_text(json.dumps({"batch_id": 24, "seed": "done", "head": "done"}))
    calls = []

    def broken(batch_id, tags, args):
        calls.append((batch_id, tags))
        raise OSError("db down")

    monkeypatch.setattr(m, "measure", broken)
    copies = []
    monkeypatch.setattr(m, "migrate", lambda: copies.append(1) or True)
    monkeypatch.setattr(m, "ranked", lambda state, args: False)
    for attempt in (1, 2):
        with pytest.raises(SystemExit):
            m.main()
        state = json.loads(path.read_text())
        assert state["measure_attempts"] == attempt and state["measure_error"] == "OSError"
    assert state["measure"] == "failed"
    m.main()                                    # failed: left for a person
    assert calls == [(24, ["head"])] * 2 and copies == []

    path.write_text(json.dumps({"batch_id": 24, "seed": "done", "head": "done"}))
    monkeypatch.setattr(m, "measure", lambda batch_id, tags, args: calls.append((batch_id, tags)))
    m.main()
    m.main()                                    # done: measured once
    state = json.loads(path.read_text())
    assert state["measure"] == "done" and state["measured_tags"] == ["head"]
    assert calls == [(24, ["head"])] * 3
    # The dashboard got the indexCov at once; the rank rate is not written yet.
    assert copies == [1] and "dashboard_index_at" in state and "dashboard_rank_at" not in state


def test_every_batch_ends_on_its_taipei_day(monkeypatch, tmp_path):
    # IndexSelection's golden day is the UTC date and its deadline 16:00 UTC, the end of
    # the runner's Taipei day: a batch must be measured before it.
    run = _runner(monkeypatch, tmp_path)
    run.validate(run.DATES)
    assert {date(2027, 1, 1), date(2027, 1, 16)} <= set(run.DATES)
    for day, steps in run.DATES.items():
        last = datetime.combine(day, steps[-1][1], TAIPEI).astimezone(UTC)
        assert last.date() == day and last.hour < 16


def test_the_golden_days_still_to_run_are_index_selections(monkeypatch, tmp_path):
    # IndexSelection freezes the list and ranks the batch on its own golden days, and
    # ranks by the end of guard.month_window (UTC): DATES must agree with both.
    run = _runner(monkeypatch, tmp_path)
    cfg = tomllib.loads(ISEL.read_text())
    days = set(cfg["guard"]["month_days"]) & set(cfg["schedule"]["swap_freeze_days"])
    assert all(day.day in days for day in run.DATES if day >= date.today())
    last = datetime.combine(date(2027, 1, 1), run.LAST_START, TAIPEI).astimezone(UTC)
    assert last.time() < time.fromisoformat(cfg["guard"]["month_window"][1])


def test_a_rerun_samples_and_cuts_the_same_keywords(monkeypatch, tmp_path):
    run = _runner(monkeypatch, tmp_path)
    rows = [{"keyword": f"k{i:02d}", "frequency": 1000 * (i % 3)} for i in range(60)]
    picks = []
    # The orders Metric may read the batch in: tagging a keyword moves its row.
    for order in (rows, rows[::-1], rows[1::2] + rows[::2]):
        keywords = run.ordered(order)
        random.seed(date(2027, 1, 1).toordinal())
        # HeadQueryStrategy's cut: a stable sort by frequency.
        head = sorted(keywords, key=lambda k: k["frequency"], reverse=True)[:25]
        picks.append((random.sample(keywords, 10), head))
    assert picks[0] == picks[1] == picks[2]


@pytest.mark.parametrize("steps, problem", [
    ([("random", time(9), 1000)], "start with seed"),
    ([("seed", time(8, 5), 10), ("seed", time(9), 10)], "appear once"),
    ([("seed", time(8, 5), 10), ("tail", time(9), 10)], "unknown phase"),
    ([("seed", time(9), 10), ("random", time(8, 30), 1000)], "must increase"),
    ([("seed", time(7, 55), 10)], "between 08:00 and 23:00"),
    ([("seed", time(8, 5), 10), ("head", time(23, 30), 1000)], "between 08:00 and 23:00"),
    ([("seed", time(8, 5), 10), ("head", time(15), 0)], "positive target"),
])
def test_validate_refuses_a_schedule_that_cannot_run(monkeypatch, tmp_path, steps, problem):
    run = _runner(monkeypatch, tmp_path)
    with pytest.raises(ValueError, match=problem):
        run.validate({date(2027, 2, 1): steps})


def test_preview_fails_on_invalid_dates(monkeypatch, tmp_path, capsys):
    run = _runner(monkeypatch, tmp_path)
    monkeypatch.setattr(run, "DATES", {date(2027, 2, 1): [("head", time(15), 1000)]})
    monkeypatch.setattr(sys, "argv", ["run_golden.py", "--preview"])
    with pytest.raises(SystemExit) as stop:
        run.main()
    assert stop.value.code == 1 and "Invalid DATES" in capsys.readouterr().err


MEASURED = {"batch_id": 25, "seed": "done", "random": "done", "head": "done",
            "measure": "done", "measured_at": "2026-12-15T15:50:54+08:00",
            "measured_tags": ["random", "head"]}


def test_the_dashboard_is_copied_after_the_measure_and_after_the_rank_write(
        monkeypatch, tmp_path):
    m = _measure(monkeypatch, tmp_path)
    path = tmp_path / "2026-12-15.json"
    state = dict(MEASURED)
    path.write_text(json.dumps(state))
    copies, written = [], {"rank": False}
    monkeypatch.setattr(m, "migrate", lambda: copies.append(1) or True)
    monkeypatch.setattr(m, "ranked", lambda state, args: written["rank"])
    m.update_dashboard(path, state, None)
    assert len(copies) == 1 and "dashboard_index_at" in json.loads(path.read_text())
    m.update_dashboard(path, state, None)       # the rank job has not written yet
    assert len(copies) == 1
    written["rank"] = True
    m.update_dashboard(path, state, None)
    assert len(copies) == 2 and "dashboard_rank_at" in json.loads(path.read_text())
    m.update_dashboard(path, state, None)
    assert len(copies) == 2


def test_a_failed_dashboard_copy_is_tried_again_at_the_next_tick(monkeypatch, tmp_path, capsys):
    m = _measure(monkeypatch, tmp_path)
    path = tmp_path / "2026-12-15.json"
    state = dict(MEASURED)
    path.write_text(json.dumps(state))
    monkeypatch.setattr(m, "migrate", lambda: False)
    m.update_dashboard(path, state, None)

    def down():
        raise OSError("postgresql://user:secret@host")

    monkeypatch.setattr(m, "migrate", down)
    m.update_dashboard(path, state, None)
    out = capsys.readouterr().out
    assert "dashboard index copy failed: OSError" in out and "secret" not in out
    assert "dashboard_index_at" not in json.loads(path.read_text())
    monkeypatch.setattr(m, "migrate", lambda: True)
    m.update_dashboard(path, state, None)
    assert "dashboard_index_at" in json.loads(path.read_text())


def test_nothing_is_copied_before_the_measure(monkeypatch, tmp_path):
    m = _measure(monkeypatch, tmp_path)
    assert m.dashboard_due({k: v for k, v in MEASURED.items() if k != "measure"}) is None
    assert m.dashboard_due({**MEASURED, "measure": "failed"}) is None
    assert m.dashboard_due(MEASURED) == "index"
    assert m.dashboard_due({**MEASURED, "dashboard_index_at": "x"}) == "rank"
    assert m.dashboard_due({**MEASURED, "dashboard_index_at": "x",
                            "dashboard_rank_at": "y"}) is None


class _Session:
    def __init__(self, ranked_nums, seen):
        self.ranked_nums, self.seen = ranked_nums, seen

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params):
        self.seen.append((sql, params))
        table = sql.split("FROM ")[1].split()[0]
        value = self.ranked_nums.get(table)
        return type("Result", (), {"first": lambda _: None if value == "none" else (value,)})()


@pytest.mark.parametrize("ranked_nums, expected", [
    ({"metric_randomset_total": 1162, "metric_headset_total": 1114}, True),
    ({"metric_randomset_total": 1162, "metric_headset_total": None}, False),
    ({"metric_randomset_total": "none", "metric_headset_total": 1114}, False),
])
def test_ranked_reads_the_utc_day_metric_measured(monkeypatch, tmp_path, ranked_nums, expected):
    m = _measure(monkeypatch, tmp_path)
    seen = []
    utils = type(sys)("Database.utils")
    utils.createDB = lambda *a: type("Db", (), {
        "session": lambda _: _Session(ranked_nums, seen)})()
    sqlalchemy = type(sys)("sqlalchemy")
    sqlalchemy.text = str
    monkeypatch.setitem(sys.modules, "Database.utils", utils)
    monkeypatch.setitem(sys.modules, "sqlalchemy", sqlalchemy)
    # 07:30 in Taipei on Dec 16 is still Dec 15 in UTC, the day Metric's rows carry.
    state = {**MEASURED, "measured_at": "2026-12-16T07:30:00+08:00"}
    args = type("Args", (), {"metric_db_url": "m"})()
    assert m.ranked(state, args) is expected
    assert seen[0][1] == {"d": date(2026, 12, 15)}


def test_dec_8_shrinks_to_keep_dec_15_whole(monkeypatch, tmp_path):
    run = _runner(monkeypatch, tmp_path)
    dec8, dec1 = datetime(2026, 12, 8).date(), datetime(2026, 12, 1).date()
    assert run.allowed_target(dec8, "head", 950, left=2500, hourly=5000) == 490
    assert run.allowed_target(dec8, "head", 950, left=2010, hourly=5000) is None
    # Dec 1 head keeps 2,010 for Dec 15 and does not shrink.
    assert run.allowed_target(dec1, "head", 1000, left=3010, hourly=5000) == 1000
    assert run.allowed_target(dec1, "head", 1000, left=3009, hourly=5000) is None


def test_the_state_lives_where_the_env_says(monkeypatch, tmp_path):
    run = _runner(monkeypatch, tmp_path)
    assert run.STATE == tmp_path


@pytest.mark.parametrize("name", ["crontab", "crontab.course-202612"])
def test_the_compose_and_image_know_each_crontab(name):
    root = DEPLOY.parents[1]
    assert re.search(r"Metric/deploy/crontab Metric/deploy/crontab\.course-202612",
                     (root / "Dockerfile").read_text())
    assert "METRIC_CRONTAB" in (root / "docker-compose.yml").read_text()
    assert (DEPLOY / name).exists()
