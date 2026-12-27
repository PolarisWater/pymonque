"""What tasks and items share: one holder at a time, a lease kept for as long as the work takes, what a dead
worker held, and a database that is away."""

import threading
import time

import pytest
from pymongo import ReadPreference, WriteConcern
from pymongo.errors import AutoReconnect

from pymonque import BaseApp, Document, collection, pile, task

from tests.helpers import ago, away, inThreads, run, waitFor, workerDied


holding = threading.Event()
goOn = threading.Event()


class App(BaseApp):
    leaseSeconds = 1

    notes = collection(Document)
    jobs = pile()

    @task
    def count(self, n: int):
        self.ran.append(n)

    @task
    def hold(self) -> str:
        with self.jobs.work():
            holding.set()
            goOn.wait(10)

        return "kept"

    @task(timeout=0.3)
    def holdTooLong(self):
        self.hold()

    @task(timeout=0.3)
    def drainSlowly(self):
        for _ in range(2):
            with self.jobs.work() as item:
                goOn.wait(10)
                self.ran.append(item and item.data["n"])


@pytest.fixture
def app(make):
    holding.clear()
    goOn.clear()
    app = make(App)
    app.ran = []
    yield app
    goOn.set()


@pytest.fixture
def working(app):
    """A task that holds an item, in a thread of its own."""

    item, task = app.jobs.add(n=1), app.task.schedule(App.hold())
    worker = threading.Thread(target=app.task.work)
    worker.start()
    assert holding.wait(5)

    def finish():
        goOn.set()
        worker.join()

        return app.task.get(task.uid), app.jobs.get(item.uid)

    return finish


def test_nothing_is_worked_twice(app):
    app.jobs.addMany([{"n": n} for n in range(60)])

    for n in range(60, 120):
        app.task.schedule(App.count(n=n))

    def drain():
        while app.task.work():
            pass

        while item := app.jobs.claim():
            app.ran.append(item.data["n"])
            item.done()

    inThreads(6, drain)
    assert sorted(app.ran) == list(range(120))


def test_work_is_held_for_as_long_as_it_takes(app, working):
    until = time.monotonic() + 2.2      # two leases

    while time.monotonic() < until:
        assert app.task.work() is app.jobs.claim() is None      # one whose lease ran out would be given up here
        time.sleep(0.1)

    assert [each.status for each in working()] == ["done", "done"]


def test_an_item_held_by_a_call_that_was_given_up_is_let_go(app):
    app.jobs.add(n=1)

    assert run(app, App.holdTooLong()).status == "timeout"
    assert app.jobs.claim() is None         # its lease has yet to run out
    assert waitFor(lambda: app.jobs.claim() or app.jobs.count(status="failed"))


def test_leases_are_renewed_by_a_thread_that_ends_with_the_work(working):
    def keepers():
        return [each for each in threading.enumerate() if each.name == "pymonque-keeper"]

    assert keepers()
    working()
    assert waitFor(lambda: not keepers())


def test_a_task_whose_worker_died_fails_and_is_not_run_again(app, caplog):
    task = app.task.schedule(App.count(n=1), key="k")
    workerDied(app.task, task.uid)

    assert (app.task.work(), app.ran) == (None, [])
    assert (app.task.get(task.uid).status, app.task.get(task.uid).activeKey) == ("failed", None)
    assert "died" in app.task.get(task.uid).error and "1 failed" in caplog.text


def lapsed(app):
    for part in app.task, app.jobs:
        part.collection.update_many({}, {"$set": {"leaseUntil": ago(seconds=1)}})


def test_an_ending_after_the_claim_was_lost_is_not_recorded(app, make, working, caplog):
    lapsed(app)

    assert make(App).task.cancelMany() == 1         # to another process, this one looks dead
    assert working()[0].status == "canceled"
    assert "not recorded" in caplog.text


def test_a_process_that_was_suspended_does_not_give_up_its_own_work(app, working):
    lapsed(app)

    assert app.task.work() is app.jobs.claim() is None and app.task.cancelMany() == 0
    assert [each.status for each in working()] == ["done", "done"]


def test_a_call_that_was_given_up_gets_nothing_more(app):
    app.jobs.addMany([{"n": 1}, {"n": 2}])
    app.task.schedule(App.drainSlowly())

    assert app.task.work().status == "timeout"
    goOn.set()
    assert waitFor(lambda: app.ran == [1, None])
    assert app.jobs.claim().data == {"n": 2}


def test_an_ending_waits_for_the_database_but_no_longer_than_a_lease(app, monkeypatch):
    app.jobs.addMany([{"n": 1}, {"n": 2}])
    kept, lost = app.jobs.claim(), app.jobs.claim()
    away(monkeypatch, app.jobs.collection, "update_one", times=1)
    assert kept.done("kept") is True
    assert app.jobs.get(kept.uid).result == "kept"

    away(monkeypatch, app.jobs.collection, "update_one", times=9)

    with pytest.raises(AutoReconnect):
        lost.done()


def test_an_ending_that_was_written_though_the_reply_was_lost_counts(app, monkeypatch):
    app.jobs.add(n=1)
    item = app.jobs.claim()
    update_one = app.jobs.collection.update_one
    lost = [AutoReconnect("the reply was lost")]

    def written(*args):
        update_one(*args)

        if lost:
            raise lost.pop()

        return update_one(*args)

    monkeypatch.setattr(app.jobs.collection, "update_one", written)
    assert item.done("kept") is True


def test_a_lease_that_could_not_be_renewed_is_tried_again(app, monkeypatch, caplog):
    app.jobs.add(n=1)

    with app.jobs.work() as item:
        away(monkeypatch, app.jobs.collection, "update_one", times=1)
        assert waitFor(lambda: app.jobs.get(item.uid).leaseUntil > item.leaseUntil)

    assert "not renewed" in caplog.text


def test_claims_are_written_by_majority_and_read_from_the_primary(make, db):
    loose = db.client.get_database(db.name, write_concern=WriteConcern(1), read_preference=ReadPreference.SECONDARY_PREFERRED)
    app = make(App, loose)

    for part in app.task, app.jobs, app.registry:       # of two versions starting at once, one must see the other
        assert (part.collection.write_concern, part.collection.read_preference) == (WriteConcern("majority"), ReadPreference.PRIMARY)

    assert app.notes.collection.write_concern == WriteConcern(1)        # yours stay as you gave them
