"""Tasks: when one runs and how it ends, its limits, keys, cancelling, waiting and cleaning up."""

import asyncio
import functools
import math
import threading
from datetime import timedelta

import pytest
from pymongo import IndexModel
from pymongo.errors import DuplicateKeyError

from pymonque import BaseApp, TaskFactory, current_task, pile, task, tasks

from tests.helpers import ago, inThreads, run, waitFor, workerDied


goOn = threading.Event()


def raises(error):
    raise error


# what a task does, and how it then ends: its status, its result, and what its error has in it
ENDINGS = {
    "returns":              (lambda: [1], "done", [1], None),
    "raises":               (lambda: raises(ValueError("no")), "failed", None, "in raises\n    raise error\nValueError: no"),
    "exits":                (lambda: raises(SystemExit(3)), "failed", None, "SystemExit: 3"),
    "is cancelled":         (lambda: raises(asyncio.CancelledError()), "failed", None, "CancelledError"),
    "raises 17 MB":         (lambda: raises(ValueError("x" * 17_000_000 + "\ud800 end")), "failed", None, "xxx\\ud800 end"),
    "returns 17 MB":        (lambda: "x" * 17_000_000, "done", None, "could not be stored"),
    "returns a set":        (lambda: {1, 2}, "done", None, "could not be stored"),
    "returns a huge int":   (lambda: 2 ** 70, "done", None, "could not be stored"),
    "returns half a sign":  (lambda: "\ud800", "done", None, "could not be stored"),
}


class App(BaseApp):
    heavy = tasks()
    scraps = pile()

    @task
    def add(self, a: int, b: int = 1) -> int:
        self.ran.append(a)

        return a + b

    @task
    def do(self, what: str):
        return ENDINGS[what][0]()

    @task(timeout=5)
    def doInTime(self, what: str):
        return ENDINGS[what][0]()

    @task(timeout=0.05)
    def hang(self):
        goOn.wait(5)
        self.ran.append("late")

    @task(skipAfter=60)
    def tellNews(self) -> str:
        return "fresh"

    @task
    def again(self) -> list:
        return [self.task.schedule(App.again(), key="k").uid, self.task.cancelMany()]

    @task
    def passOn(self) -> str:
        own = current_task()
        self.heavy.schedule(App.add(a=1), factory=own.factory)

        return own.uid

    @task(timeout=5)
    def passOnInTime(self) -> str:
        return self.passOn()


@pytest.fixture
def app(make):
    goOn.clear()
    app = make(App)
    app.ran = []
    yield app
    goOn.set()


# --- running ---

def test_what_is_due_runs_and_the_longest_due_first(app):
    for minutes in (1, 3, -1, 2):
        app.task.schedule(App.add(a=minutes), ago(minutes=minutes))

    while ended := app.task.work():
        assert ended.createdAt <= ended.claimedAt <= ended.finishedAt and 0 <= ended.executionTime < 1

    assert app.ran == [3, 2, 1]


@pytest.mark.parametrize("name", ["do", "doInTime"])
@pytest.mark.parametrize("what", ENDINGS)
def test_a_task_ends_as_what_it_does_whatever_that_is(app, caplog, name, what):
    _, status, result, error = ENDINGS[what]
    ended = run(app, app.task(name, what=what))

    assert (ended.status, ended.result) == (status, result)
    assert error in ended.error and len(ended.error) < 200_000 if error else ended.error is None
    assert (error or "") in caplog.text


def test_ctrl_c_is_not_the_tasks_doing_and_goes_on(app, monkeypatch):
    task = app.task.schedule(App.do(what="is interrupted"))
    monkeypatch.setitem(ENDINGS, "is interrupted", (lambda: raises(KeyboardInterrupt()),))

    with pytest.raises(KeyboardInterrupt):
        app.task.work()

    assert app.task.get(task.uid).status == "running"       # until its lease runs out, as if the process had died


async def coroutine(self): ...
def generator(self): yield
async def both(self): yield


@pytest.mark.parametrize("function", [coroutine, generator, both, staticmethod(coroutine)])
def test_a_function_that_calling_does_not_run_is_refused(function):
    with pytest.raises(TypeError, match="cannot be a task"):
        task(function)

    task(functools.wraps(coroutine)(lambda self: asyncio.run(coroutine(self))))     # this one does run it


def test_a_call_that_outlives_its_timeout_is_given_up_and_changes_nothing_later(app):
    ended = run(app, App.hang())
    assert ended.status == "timeout" and "in hang" in ended.error       # where it was

    goOn.set()
    assert waitFor(lambda: app.ran == ["late"])
    assert (app.task.work(), app.task.get(ended.uid)) == (None, ended)


@pytest.mark.parametrize("call", [App.passOn(), App.passOnInTime()], ids=repr)
def test_a_task_knows_which_it_is_and_queues_others_for_the_scheduler_it_came_from(app, call):
    task = app.task.schedule(call, factory=TaskFactory(name="nightly"))

    assert (app.task.work().result, current_task()) == (task.uid, None)
    assert app.heavy.findOne().factory == task.factory


@pytest.mark.parametrize("seconds", [0, -1, math.inf, math.nan])
def test_a_timeout_that_is_no_length_of_time_is_refused(seconds):
    with pytest.raises(ValueError, match="timeout"):
        task(timeout=seconds)(raises)


def test_a_task_too_late_to_be_worth_it_is_outdated(app):
    assert run(app, App.tellNews(), ago(minutes=2)).status == "outdated"
    assert run(app, App.tellNews(), ago(seconds=5)).result == "fresh"
    assert run(app, App.add(a=1), ago(days=900)).status == "done"       # has no limit


def test_a_stored_task_that_does_not_fit_its_model_fails_and_the_next_one_runs(app):
    broken = app.task.schedule(App.add(a=1), ago(minutes=5))
    app.task.collection.update_one({"uid": broken.uid}, {"$set": {"createdAt": "yesterday"}})
    app.task.schedule(App.add(a=2))

    assert app.task.work().result == 3
    assert "createdAt" in app.task.collection.find_one({"uid": broken.uid, "status": "failed"})["error"]


def test_an_engine_declared_above_the_tasks_says_it_hides_the_decorator():
    with pytest.raises(TypeError, match="declare it after the tasks"):
        class Bad(BaseApp):
            task = tasks()

            @task
            def sync(self): ...


# --- keys ---

def test_a_key_has_one_task_at_a_time_due_as_soon_as_anybody_asked(app):
    first = app.task.schedule(App.add(a=1), ago(minutes=-10), key="k")

    for minutes, due in ((20, 10), (5, 5), (9, 5)):
        again = app.task.schedule(App.add(a=2), ago(minutes=-minutes), key="k")

        assert (again.uid, again.work, again.leaseUntil) == (first.uid, first.work, again.deadline)
        assert ago(minutes=-due - 0.1) > again.deadline > ago(minutes=-due + 0.1)

    app.task.schedule(App.add(a=2), key="k")
    assert app.task.work().uid == first.uid


@pytest.mark.parametrize("status, call", [
    ("done", App.add(a=1)), ("failed", App.do(what="raises")), ("timeout", App.hang()), ("outdated", App.tellNews()),
    ("canceled", App.add(a=1)),
])
def test_however_a_task_ends_its_key_is_free_again(app, status, call):
    task = app.task.schedule(call, ago(minutes=5), key="k")
    app.task.cancel(task.uid) if status == "canceled" else app.task.work()
    ended = app.task.get(task.uid)

    assert (ended.status, ended.key, ended.activeKey) == (status, "k", None)
    assert app.task.schedule(call, key="k").uid != task.uid


def test_a_running_task_has_its_key_and_cannot_be_cancelled(app):
    task = app.task.schedule(App.again(), key="k")

    assert app.task.work().result == [task.uid, 0]
    assert app.task.count() == 1


def test_a_task_whose_worker_died_does_not_hold_its_key(app):
    dead = app.task.schedule(App.add(a=1), key="k")
    workerDied(app.task, dead.uid)

    assert app.task.schedule(App.add(a=2), key="k").uid != dead.uid
    assert app.task.get(dead.uid).status == "failed"


def test_processes_racing_on_a_key_queue_one_task(app):
    uids = set()
    inThreads(8, lambda: uids.add(app.task.schedule(App.add(a=1), key="k").uid))

    assert len(uids) == app.task.count() == 1


def test_a_duplicate_on_an_index_of_your_own_is_raised(make):
    class Unique(App):
        task = tasks(extraIndexes=[IndexModel("work.kwargs.a", unique=True)])

    app = make(Unique)
    app.task.schedule(App.add(a=1))

    with pytest.raises(DuplicateKeyError):
        app.task.schedule(App.add(a=1), key="k")


# --- cancelling, waiting, cleaning up ---

def test_waiting_tasks_can_be_cancelled(app):
    one, *_ = [app.task.schedule(App.add(a=a)) for a in (1, 2, 2, 3)]

    assert [app.task.cancel(uid) for uid in (one.uid, one.uid, "nobody")] == [True, False, False]
    assert app.task.cancelMany({"work.kwargs.a": 2}) == 2
    assert (app.task.work().result, app.task.work(), app.task.count(status="canceled")) == (4, None, 3)


def test_wait_returns_the_task_once_it_has_ended(app):
    task = app.task.schedule(App.add(a=1))

    with pytest.raises(TimeoutError, match="still pending"):
        app.task.wait(task, timeout=0.05, interval=0.01)

    app.startWorkers(taskWorkers=1)
    assert app.task.wait(task, timeout=5).result == app.task.wait(task.uid).result == 2

    with pytest.raises(LookupError):
        app.task.wait("nobody")


def test_what_ended_long_enough_ago_is_deleted(app):
    app.task.schedule(App.do(what="raises"))
    app.heavy.schedule(App.add(a=1))
    app.scraps.add(n=1)
    app.task.work(), app.heavy.work(), app.scraps.claim().done()

    for part in app.task, app.heavy, app.scraps:
        part.collection.update_many({}, {"$set": {"finishedAt": ago(days=31)}})

    app.registry.collection.insert_one({"uid": "gone", "lastSeen": ago(days=31)})
    app.task.schedule(App.add(a=1), ago(days=99))       # has not ended
    assert [app.task.purge(status, olderThan=timedelta(days=2)) for status in ("done", "pending")] == [0, 0]
    assert app.cleanupFinished(days=32) == {"tasks": 0, "items": 0, "workers": 0}
    assert app.cleanupFinished() == {"tasks": 2, "items": 1, "workers": 1}
    assert app.task.count() == 1
