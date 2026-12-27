"""A database that 3.1 has written: its records load, its work goes on, and its live workers are respected.

The documents and indexes are what 3.1.0 left on MongoDB 7, with uids and times to test by."""

from datetime import datetime

import pytest
from pydantic import BaseModel
from pymongo import IndexModel

from pymonque import BaseApp, VersionMismatch, pile, task, tasks

from tests.helpers import ago, workerDied


class Email(BaseModel):
    to:         str
    subject:    str = "hi"


class App(BaseApp):
    outbox = pile(Email, maxAttempts=3)
    heavy = tasks()

    @task(timeout=60, skipAfter=3600)
    def add(self, a: int, b: int = 1) -> int:
        return a + b


THEN, LATER, LEASED = ago(minutes=9), ago(minutes=-60), ago(minutes=-4)
NIGHTLY = "db5cf82c-0bdf-56a7-b68c-1620a00fa2c8"
A_BEAT, ITS_TASK = datetime(2026, 1, 1, 12), "2b6ec78c-24d9-5153-ae22-45edebfd0d54"

TASK = {
    "status": "pending", "work": {"functionName": "add", "kwargs": {"a": 2}}, "deadline": THEN,
    "factory": {"uid": "b233c364-7b3b-4226-9908-584ef3b4d1d1", "name": "default"}, "createdAt": THEN, "claimedAt": None,
    "finishedAt": None, "leaseUntil": THEN, "claimId": None, "executionTime": None, "result": None, "error": None,
    "key": None, "activeKey": None,
}
ITEM = {
    "status": "pending", "data": {"to": "ada", "subject": "hi"}, "createdAt": THEN, "claimedAt": None, "finishedAt": None,
    "leaseUntil": THEN, "attempts": 0, "claimId": None, "result": None, "error": None,
}
HELD = {"status": "running", "claimedAt": THEN, "leaseUntil": LEASED, "claimId": "9e76f3e6-d129-48ef-99fd-b8eb515bfc15"}
ENDED = {"claimedAt": THEN, "finishedAt": THEN, "leaseUntil": LEASED}

UID = IndexModel("uid", unique=True)
CLAIM = IndexModel([("status", 1), ("leaseUntil", 1)])
KEY = IndexModel("activeKey", unique=True, partialFilterExpression={"activeKey": {"$type": "string"}})

STORED = {
    "pymonque_task": ([UID, CLAIM, KEY], [
        TASK | {"uid": "waiting"},
        TASK | {"uid": "keyed", "deadline": LATER, "leaseUntil": LATER, "key": "k", "activeKey": "k"},
        TASK | {"uid": "held"} | HELD,
        TASK | {"uid": "done"} | ENDED | {"status": "done", "executionTime": 0.000113, "result": 2},
        TASK | {"uid": "failed"} | ENDED | {"status": "failed", "executionTime": 0.000493, "error": "Traceback …"},
        TASK | {"uid": "canceled", "status": "canceled", "finishedAt": THEN, "key": "gone"},
    ]),
    "pymonque_task_heavy": ([UID, CLAIM, KEY], [TASK | {"uid": "waiting"}]),
    "pymonque_pile_outbox": ([UID, CLAIM], [
        ITEM | {"uid": "waiting"},
        ITEM | {"uid": "held"} | HELD | {"attempts": 1},
        ITEM | {"uid": "done"} | ENDED | {"status": "done", "attempts": 1, "result": {"sent": 1}},
        ITEM | {"uid": "failed"} | ENDED | {"status": "failed", "attempts": 1, "error": "refused"},
    ]),
    "pymonque_scheduler": ([UID, IndexModel("leaseUntil")], [{
        "uid": NIGHTLY, "claimId": None, "deadline": LATER, "distribution": {"functionName": "constant", "kwargs": {"dailyFrequency": 24}},
        "leaseUntil": LATER, "name": "nightly", "status": "enabled", "work": {"functionName": "add", "kwargs": {"a": 5}},
    }]),
    "pymonque_workers": ([UID, IndexModel("lastSeen")], [{
        "uid": "e650fe27-d57c-432b-9a3e-97d02406287b", "abandonedThreads": 0, "fingerprint": "d2edccd154f6", "host": "worker", "pid": 9,
        "lastSeen": THEN, "startedAt": THEN, "schedulerWorkers": {"scheduler": 0}, "taskWorkers": {"task": 1, "heavy": 0},
    }]),
}


@pytest.fixture
def app(make, db):
    for name, (indexes, documents) in STORED.items():
        db[name].insert_many([dict(each) for each in documents])

        for index in indexes:
            made = dict(index.document)
            db[name].create_index(list(made.pop("key").items()), **made)

    return make(App)


def test_every_record_loads(app):
    assert [(each.uid, each.result) for each in app.task.find()] == [(each["uid"], each["result"]) for each in STORED["pymonque_task"][1]]
    assert [each.data for each in app.outbox.find()] == [Email(to="ada")] * 4


def test_a_task_is_stored_as_3_1_does_which_may_still_be_working(app, db):
    app.task.schedule(App.add(a=2), THEN)
    stored = db["pymonque_task"].find_one({"uid": {"$nin": [each["uid"] for each in STORED["pymonque_task"][1]]}}, {"_id": 0})

    assert stored == TASK | {"uid": stored["uid"], "createdAt": stored["createdAt"], "factory": stored["factory"]}
    assert stored["factory"]["name"] == "default"


def test_waiting_work_is_done_and_what_is_held_is_left_alone(app):
    assert (app.task.work().uid, app.task.work(), app.heavy.work().result) == ("waiting", None, 3)
    assert (app.outbox.claim().uid, app.outbox.claim()) == ("waiting", None)
    assert app.task.schedule(App.add(a=2), ago(minutes=-90), key="k").uid == "keyed"


def test_what_a_dead_worker_held_is_dealt_with(app):
    workerDied(app.task, "held")
    workerDied(app.outbox, "held")
    app.task.work()

    assert app.task.get("held").status == "failed"
    assert app.outbox.claim({"uid": "held"}).attempts == 2


def test_a_scheduler_is_found_by_its_name_and_emits_no_beat_again(app):
    again = app.scheduler.ensure("nightly", App.add(a=6), app.distribution("constant", dailyFrequency=24))
    assert (again.uid, again.deadline, app.scheduler.count()) == (NIGHTLY, LATER, 1)

    app.scheduler.collection.update_one({}, {"$set": {"deadline": A_BEAT}})
    app.scheduler.work()
    assert app.task.get(ITS_TASK)       # as 3.1 called the task of that beat, so there would be one of them


def test_a_live_worker_of_3_1_keeps_this_version_from_starting(app):
    app.registry.collection.update_one({}, {"$set": {"lastSeen": ago(seconds=1)}})

    with pytest.raises(VersionMismatch, match="d2edccd154f6"):
        app.startWorkers(taskWorkers=1)

    app.registry.collection.update_one({}, {"$set": {"lastSeen": THEN}})
    app.startWorkers(taskWorkers=1)
