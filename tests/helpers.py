"""Helpers the tests share."""

import threading
import time
from datetime import datetime, timedelta

from pymongo.errors import AutoReconnect

from pymonque import utc_now


def waitFor(predicate, timeout: float = 5.0, interval: float = 0.01) -> bool:
    """Poll until `predicate` holds, instead of sleeping a fixed amount."""

    until = time.monotonic() + timeout

    while not predicate():
        if time.monotonic() > until:
            return False

        time.sleep(interval)

    return True


def inThreads(count: int, function):
    """Run a function in that many threads at once, and wait for them."""

    threads = [threading.Thread(target=function) for _ in range(count)]

    for each in threads:
        each.start()

    for each in threads:
        each.join()


def ago(**time) -> datetime:
    """A moment in the past, in whole seconds, since MongoDB keeps no microseconds."""

    return (utc_now() - timedelta(**time)).replace(microsecond=0)


def run(app, call, deadline=None):
    """Schedule a call, work it, and return the task as it is stored."""

    task = app.task.schedule(call, deadline)
    app.task.work()

    return app.task.get(task.uid)


def away(monkeypatch, collection, method: str, times: int):
    """Let the next calls of a method of a collection find no database."""

    original, left = getattr(collection, method), list(range(times))

    def call(*args, **kwargs):
        if left:
            raise AutoReconnect(f"{left.pop()} more to go")

        return original(*args, **kwargs)

    monkeypatch.setattr(collection, method, call)


def workerDied(part, uid: str):
    """Leave a record as a process does that died working on it, its lease run out."""

    part.collection.update_one({"uid": uid}, {"$set": {"status": "running", "claimId": "dead", "leaseUntil": ago(seconds=1)}})
