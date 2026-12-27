"""An app: declaring its parts, one version at a time, its workers, and running until a signal."""

import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest
from mongomock import MongoClient
from pydantic import BaseModel, create_model
from pydantic_core import core_schema
from pymongo.errors import AutoReconnect

from pymonque import BaseApp, BaseDistributions, Document, VersionMismatch, collection, pile, schedulers, task, tasks, utc_now

from tests.helpers import ago, away, run, waitFor


holding = threading.Event()
goOn = threading.Event()


class Plain:
    """Its repr is its address, another one in every process."""


class Job(BaseModel):
    tags: list[str] = list({"a", "b", "c"})     # in another order in every process


class Group(Document):
    name: str = ""


class App(BaseApp):
    groups  = collection(Group)
    jobs    = pile(Job)
    heavy   = tasks()

    @task
    def sync(self, accountId: int, mode: str = "all") -> int:
        return accountId

    @task
    def sort(self, tags: frozenset[str] = frozenset({"a", "b", "c"}), how: Plain = Plain()): ...

    @task
    def hold(self) -> str:
        holding.set()
        goOn.wait(10)

        return "finished"

    @task(timeout=0.05)
    def stuck(self):
        goOn.wait(10)

    @task
    def stop(self, seconds: float = 0.3, times: int = 1, again: bool = False) -> str:
        """Asks this process to stop, takes some time to finish, and may insist."""

        for _ in range(times):
            goOn.wait(0.1 * (times - 1))
            os.kill(os.getpid(), signal.SIGTERM)

        while not goOn.wait(seconds) and again:
            os.kill(os.getpid(), signal.SIGTERM)

        return "finished"



class Newer(App):
    @task
    def more(self): ...


@pytest.fixture
def app(make):
    holding.clear()
    goOn.clear()
    yield make(App)
    goOn.set()


@pytest.fixture
def newer(make):
    return make(Newer)


def beat(app):
    """Declare a scheduler whose beat is due."""

    app.scheduler.ensure("s", App.sync(accountId=3), app.distribution("constant", dailyFrequency=1))
    app.scheduler.collection.update_one({}, {"$set": {"deadline": ago(seconds=1)}})


def python(code: str, **env) -> subprocess.Popen:
    """Run code in a process of its own, `app` being an App on a database in memory."""

    command = [sys.executable, "-c", f"from tests.test_app import *; app = App(MongoClient().test); {code}"]
    root = Path(__file__).parent.parent

    return subprocess.Popen(command, cwd=root, env={**os.environ, **env}, stdout=subprocess.PIPE, text=True)


# --- declaring ---

def test_building_an_app_writes_nothing(app, db):
    assert {"groups", "pymonque_pile_jobs", "pymonque_task", "pymonque_task_heavy", "pymonque_scheduler"} <= set(db.list_collection_names())
    assert all(db[name].count_documents({}) == 0 for name in db.list_collection_names())


@pytest.mark.parametrize("engine", ["nosuch", "groups"])
def test_schedulers_emit_into_an_engine_that_the_app_has(engine):
    with pytest.raises(TypeError, match=f"nightly emits into {engine}, which is not a task engine"):
        type("Bad", (App,), {"nightly": schedulers(emitsInto=engine)})


@pytest.mark.parametrize("parts", [
    {"db": pile()}, {"piles": collection(Group)}, {"pollInterval": pile()}, {"registry": collection(Group)},
    {"run": task(lambda self: None)}, {"task": pile()}, {"scheduler": tasks()}, {"cleanupFinished": pile()},
], ids=lambda parts: next(iter(parts)))
def test_a_part_or_a_task_cannot_take_a_name_of_the_app(parts):
    for bases in (BaseApp,), (type("Mixin", (), parts), BaseApp):
        with pytest.raises(TypeError, match="another name"):
            type("Bad", bases, parts if len(bases) == 1 else {})


def test_the_default_engines_can_be_replaced_by_their_kind_and_times_may_come_back_aware(make):
    class Moved(App):
        task = tasks("jobs_to_do")
        scheduler = schedulers("beats")

    db = MongoClient(tz_aware=True)["test"]
    app = make(Moved, db)
    beat(app)
    app.scheduler.work()

    assert (app.task.work().result, app.scheduler.work()) == (3, None)
    assert (db["jobs_to_do"].count_documents({}), db["beats"].count_documents({})) == (1, 1)


# --- the fingerprint ---

def parse(value): return value


class Parsed:
    """A type validated by a function of yours, as in the usual recipe for an ObjectId."""

    @classmethod
    def __get_pydantic_core_schema__(cls, source, handler):
        return core_schema.no_info_plain_validator_function(parse)


class Validating(BaseApp):
    @task
    def take(self, id: Parsed): ...


@pytest.mark.parametrize("cls", [App, Validating])
def test_every_process_has_the_same_fingerprint(cls):
    processes = [python(f"print({cls.__name__}(app.db).fingerprint)", PYTHONHASHSEED=seed) for seed in "123"]

    assert {each.communicate()[0].strip() for each in processes} == {cls(MongoClient()["test"]).fingerprint}


def syncOf(accountId, *default):
    """The task sync of App with another body, and this type and default."""

    def sync(self, accountId, mode):
        raise NotImplementedError

    sync.__annotations__ = {"accountId": accountId, "mode": str}
    sync.__defaults__ = default

    return sync


class Rhythms(BaseDistributions):
    @staticmethod
    def often(): ...


CHANGES = {
    "an argument's type":       {"sync": task(syncOf(str, "all"))},
    "an argument now required": {"sync": task(syncOf(int))},
    "a timeout":                {"sync": task(timeout=9)(syncOf(int, "all"))},
    "a skipAfter":              {"sync": task(skipAfter=9)(syncOf(int, "all"))},
    "a task less":              {"sync": None},
    "a task more":              {"another": task(syncOf(int, "all"))},
    "an engine more":           {"light": tasks()},
    "a pile's model":           {"jobs": pile(create_model("Job", tags=(list[int], [])))},
    "a pile's tries":           {"jobs": pile(Job, maxAttempts=2)},
    "a collection's name":      {"groups": collection(Group, "other")},
    "a collection's key":       {"groups": collection(Group, key="name")},
    "what missed beats become": {"scheduler": schedulers(missed="skip")},
    "where beats go":           {"scheduler": schedulers(emitsInto="heavy")},
    "a distribution more":      {"distributions": Rhythms},
}


@pytest.mark.parametrize("what", CHANGES)
def test_the_fingerprint_changes_with_what_processes_must_agree_on_and_not_with_a_body(what):
    def fingerprint(**changed):
        return type("Changed", (App,), changed)(MongoClient()["test"]).fingerprint

    described = type("Job", (Job,), {"__doc__": "Said in other words."})
    same = fingerprint(sync=task(syncOf(int, "none")), jobs=pile(described))

    assert same == fingerprint() != fingerprint(**CHANGES[what])


# --- one version at a time ---

def test_a_process_is_listed_while_its_workers_run(app):
    app.startWorkers(taskWorkers=2, schedulerWorkers=1)
    [listed] = app.liveWorkers()

    assert (listed["fingerprint"], listed["pid"]) == (app.fingerprint, os.getpid())
    assert listed["workers"] == {"task": 2, "heavy": 2, "scheduler": 1}
    assert (app.stopWorkers(timeout=5), app.liveWorkers()) == (True, [])


def test_a_forked_process_is_another_one(app, monkeypatch):
    app.checkIn()
    monkeypatch.setattr(os, "getpid", lambda: 1)
    app.checkIn()

    assert len({each["uid"] for each in app.liveWorkers()}) == 2
    app.checkOut()
    monkeypatch.undo()
    assert [each["pid"] for each in app.liveWorkers()] == [os.getpid()]


@pytest.mark.parametrize("otherVersion", [True, False])
def test_a_process_that_was_gone_stops_if_another_version_took_over(make, newer, otherVersion):
    app = make(type("Quick", (App,), {"leaseSeconds": 0.3}))
    app.startWorkers(taskWorkers=1)

    if otherVersion:
        newer.checkIn()

    app._lastSeen = ago(minutes=2)      # it was suspended

    assert waitFor(lambda: app._lastSeen > ago(minutes=1))
    assert waitFor(lambda: not app.running, timeout=0.3) is otherVersion


def test_a_process_gives_signs_of_life_and_says_how_many_calls_it_left_behind(app, make):
    app = make(type("Quick", (App,), {"leaseSeconds": 0.3}))        # every third of it
    app.checkIn()
    run(app, App.stuck())
    app.registry.collection.update_one({}, {"$set": {"lastSeen": ago(hours=1)}})

    assert waitFor(app.liveWorkers) and app.liveWorkers()[0]["leftBehind"] == 1
    goOn.set()
    assert waitFor(lambda: app.liveWorkers()[0]["leftBehind"] == 0)


def test_workers_refuse_to_start_beside_another_version(app, newer, make):
    app.registry.collection.insert_one({"uid": "silent", "fingerprint": "older", "lastSeen": ago(minutes=2)})
    app.checkIn()       # without workers of its own: a script, say
    make(App).startWorkers(taskWorkers=1)

    with pytest.raises(VersionMismatch, match=app.fingerprint):
        newer.startWorkers(taskWorkers=1)

    assert not newer.running and {each["fingerprint"] for each in newer.liveWorkers()} == {app.fingerprint}


def test_starting_flags_the_waiting_tasks_no_version_has_any_more(app, newer):
    orphans = [engine.schedule(Newer.more(), key="k") for engine in (newer.task, newer.heavy)]
    newer.checkIn()

    with pytest.raises(VersionMismatch):
        app.startWorkers(taskWorkers=1)

    assert app.task.work() is None and app.task.get(orphans[0].uid).status == "pending"     # the other may still run it
    newer.checkOut()
    app.startWorkers(taskWorkers=1)

    for engine, orphan in zip((app.task, app.heavy), orphans):
        assert (engine.get(orphan.uid).status, engine.get(orphan.uid).activeKey) == ("incompatible", None)


# --- workers ---

def test_workers_run_every_engine_unless_told_which(app):
    beat(app)
    app.startWorkers(taskWorkers={"heavy": 1})
    left, taken = (engine.schedule(App.sync(accountId=1)) for engine in (app.task, app.heavy))

    assert app.heavy.wait(taken, 5).status == "done"
    assert app.task.get(left.uid).status == "pending"

    app.startWorkers(taskWorkers=1, schedulerWorkers=1)
    assert waitFor(lambda: app.task.count(status="done") == 2)

    with pytest.raises(ValueError, match="nosuch"):
        app.startWorkers(taskWorkers={"nosuch": 1})


def test_asked_to_stop_workers_finish_what_they_have_and_take_nothing_more(app):
    held = app.task.schedule(App.hold())
    app.startWorkers(taskWorkers={"task": 1})
    assert holding.wait(5)

    app.requestStop()
    left = app.task.schedule(App.sync(accountId=1))
    assert (app.stopWorkers(timeout=0.05), app.running) == (False, True)

    goOn.set()
    assert app.stopWorkers(timeout=5) is True
    assert (app.task.get(held.uid).result, app.task.get(left.uid).status) == ("finished", "pending")


def test_workers_can_start_again_while_old_ones_still_finish(app):
    app.task.schedule(App.hold())
    app.startWorkers(taskWorkers={"task": 1})
    assert holding.wait(5) and app.stopWorkers(timeout=0) is False

    app.startWorkers(taskWorkers={"task": 1})
    assert app.task.wait(app.task.schedule(App.sync(accountId=1)), 5).status == "done"


def test_a_start_that_fails_leaves_nobody_working(app, monkeypatch):
    start = threading.Thread.start

    def limited(thread):
        if thread.name == "pymonque-heavy-0":
            raise RuntimeError("can't start new thread")

        start(thread)

    monkeypatch.setattr(threading.Thread, "start", limited)

    with pytest.raises(RuntimeError):
        app.startWorkers(taskWorkers=1)

    assert waitFor(lambda: not app.running) and app.liveWorkers() == []


def test_a_start_that_fails_leaves_what_was_there_before_alone(app, newer, monkeypatch):
    newer.registry.collection.insert_one({"uid": "older", "fingerprint": "older", "lastSeen": utc_now()})
    newer.checkIn()     # a web process, say, that lends a worker

    with pytest.raises(VersionMismatch):
        newer.startWorkers(taskWorkers=1)

    assert len(newer.liveWorkers()) == 2
    app.registry.deleteMany({})
    app.startWorkers(taskWorkers=1)
    away(monkeypatch, app.task.collection, "update_many", times=1)

    with pytest.raises(AutoReconnect):
        app.startWorkers(schedulerWorkers=1)

    assert app.task.wait(app.task.schedule(App.sync(accountId=1)), 5).status == "done"


def test_only_an_idle_worker_waits_and_not_when_it_is_stopped(make):
    app = make(App, pollInterval=60)
    began = time.monotonic()

    for _ in range(2):      # workers can be started again
        _, last = [app.task.schedule(App.sync(accountId=1)) for _ in range(2)]
        app.startWorkers(taskWorkers=1, schedulerWorkers=1)
        assert (app.task.wait(last, 5).status, app.stopWorkers(timeout=5)) == ("done", True)

    assert time.monotonic() - began < 5


def test_a_worker_outlives_a_database_that_is_away(app, monkeypatch, caplog):
    away(monkeypatch, app.task.collection, "find_one_and_update", times=3)
    app.startWorkers(taskWorkers=1)

    assert app.task.wait(app.task.schedule(App.sync(accountId=1)), 5).status == "done"
    assert "task: a worker failed" in caplog.text


# --- run ---

@pytest.fixture
def handlers():
    """A handler that run() has to put back, and that keeps a signal it misses from ending the tests."""

    def mine(*_): ...

    signals = signal.SIGINT, signal.SIGTERM
    previous = [signal.signal(each, mine) for each in signals]
    yield
    after = [signal.signal(each, handler) for each, handler in zip(signals, previous)]
    assert after == [mine, mine]


def runs(app, **settings) -> bool:
    """Run an app, which has to stop by itself."""

    tooLong = threading.Timer(5, app.requestStop)
    tooLong.start()

    try:
        drained = app.run(**settings)
        assert tooLong.is_alive(), "it did not stop"

        return drained
    finally:
        tooLong.cancel()


def test_run_works_until_a_signal_and_finishes_what_is_in_flight(app, handlers):
    stops, left = app.task.schedule(App.stop()), app.task.schedule(App.sync(accountId=1))

    assert runs(app, taskWorkers={"task": 1}) is True
    assert (app.task.get(stops.uid).result, app.task.get(left.uid).status) == ("finished", "pending")

    with pytest.raises(ValueError, match="taskWorkers"):
        app.run()


def test_run_waits_no_longer_than_its_timeout(app, handlers):
    app.task.schedule(App.stop(seconds=5))

    assert runs(app, taskWorkers=1, timeout=0.05) is False


@pytest.mark.parametrize("step", ["startWorkers", "checkIn"])
def test_a_signal_while_the_workers_start_is_not_lost(app, monkeypatch, handlers, step):
    original = getattr(app, step)

    def interrupted(*args):
        os.kill(os.getpid(), signal.SIGTERM)
        original(*args)

    monkeypatch.setattr(app, step, interrupted)
    assert runs(app, taskWorkers=1) is True


def test_a_run_that_is_refused_puts_the_signal_handlers_back(app, newer, handlers):
    newer.checkIn()

    with pytest.raises(VersionMismatch):
        runs(app, taskWorkers=1)


def test_a_signal_a_second_later_exits_at_once():
    process = python("app.task.schedule(App.stop(again=True)); app.run(taskWorkers=1)")

    assert process.wait(9) == 128 + signal.SIGTERM


def test_a_stop_that_arrives_twice_or_while_it_retires_is_one_stop(app, make, handlers):
    app = make(App, retireAfter=1)
    app.task.schedule(App.stuck())
    twice = app.task.schedule(App.stop(times=2))        # by then the process retires

    assert runs(app, taskWorkers={"task": 2}) is True and app.retired
    assert app.task.get(twice.uid).result == "finished"


def test_a_process_with_too_many_calls_left_behind_retires(app, make, handlers):
    app = make(App, retireAfter=2)

    for _ in range(4):
        app.task.schedule(App.stuck())

    app.task.work()
    goOn.set()          # the first one ends after all, and does not count
    assert waitFor(lambda: not any(each.name == "pymonque-stuck" and each.is_alive() for each in threading.enumerate()))
    goOn.clear()

    assert runs(app, taskWorkers={"task": 1}) is True and app.retired
    assert (app.task.count(status="timeout"), app.task.count(status="pending")) == (3, 1)
