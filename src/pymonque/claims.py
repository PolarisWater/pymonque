"""Claims: taking a record to work on, holding it while the work runs, and writing how it ended.

A record waits as `pending` until its `leaseUntil`, which is its due time. A claim is one atomic update:
the record becomes `running` under a new `claimId`, and `leaseUntil` the end of a lease, which is renewed
for as long as the work runs. How it ended is written only under that claimId, so whoever lost a claim
writes nothing. The lease of a process that died runs out by itself.

The times are those of the hosts, so their clocks have to agree to well within a lease, as NTP makes them.
"""

import logging
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import Any, ClassVar, Literal

import pymongo
from pydantic import Field
from pymongo import IndexModel, ReturnDocument
from pymongo.errors import ConnectionFailure, WriteConcernError

from .documents import Part, Stored, UtcDatetime, Where, newUid, utc_now


logger = logging.getLogger("pymonque")

# tasks and pile items share these; only a task can be the last three
Status = Literal["pending", "running", "done", "failed", "canceled", "timeout", "outdated", "incompatible"]

WORKER_DIED = "its worker stopped renewing the lease: it died, or lost the database for longer than that"

ERROR_LENGTH = 100_000      # characters kept of an error, from its end


class Record(Stored):
    """Something to be worked on once: a task, or an item on a pile."""

    status:         Status              = "pending"
    createdAt:      UtcDatetime         = Field(default_factory=utc_now)
    claimedAt:      UtcDatetime | None  = None
    finishedAt:     UtcDatetime | None  = None      # set once it has ended, however it did
    leaseUntil:     UtcDatetime | None  = Field(default_factory=utc_now)    # when it may be claimed: once due, or once a lease ran out
    claimId:        str | None          = None      # the claim holding it, or the last one that did
    result:         Any                 = None
    error:          str | None          = None


class Keeper:
    """The thread that keeps what this process holds: its claims, and its place among the live workers. It
    runs while anything is held."""

    def __init__(self, interval: float):
        self.interval = interval
        self.held: dict[str, tuple[threading.Thread, Callable[[], Any]]] = {}       # who holds it, and how to renew it
        self.abandoned: set[threading.Thread] = set()                               # calls that outlived their timeout
        self._changed = threading.Condition()
        self._thread: threading.Thread | None = None

    def hold(self, key: str, renew: Callable[[], Any]):
        with self._changed:
            if threading.current_thread() in self.abandoned:
                return

            if self._thread is None or not self._thread.is_alive():     # it is not in a forked process
                self._thread = threading.Thread(target=self._loop, name="pymonque-keeper", daemon=True)
                self._thread.start()

            self.held[key] = (threading.current_thread(), renew)

    def drop(self, *keys: str):
        with self._changed:
            for key in keys:
                self.held.pop(key, None)

            if not self.held:
                self._changed.notify()

    def abandon(self, thread: threading.Thread) -> int:
        """Keep nothing for a thread any more. Returns how many such threads still run."""

        with self._changed:
            self.abandoned = {each for each in (*self.abandoned, thread) if each.is_alive()}
            self.drop(*[key for key, (holder, _) in self.held.items() if holder is thread])

            return len(self.abandoned)

    def _loop(self):
        while True:
            with self._changed:
                if self.held:
                    self._changed.wait(self.interval)

                if not self.held:
                    self._thread = None
                    return

                held = [renew for _, renew in self.held.values()]

            for renew in held:
                try:
                    with pymongo.timeout(self.interval):    # a connection that hangs must not cost the others their leases
                        renew()
                except Exception as e:
                    logger.warning("a lease was not renewed, trying again in %gs: %r", self.interval, e)


class Queue[R: Record](Part[R]):
    """Records waiting to be claimed, in one collection. As set here each is claimed once, which is what a
    task needs; a pile changes it."""

    _claimable: ClassVar[list[Status]] = ["pending"]
    _spent: Where = {}                          # which records are given up once their lease has run out: all of them
    _counted: ClassVar[Mapping[str, Any]] = {}  # what else a claim does to a record
    _freed: ClassVar[Mapping[str, Any]] = {}    # what else is written when one ends

    def __init__(self, model: type[R], collection: str | None, indexes: Sequence[IndexModel]):
        super().__init__(model, collection, [IndexModel(["status", "leaseUntil"]), *indexes])

    # --- claiming ---

    def _lease(self) -> datetime:
        return utc_now() + timedelta(seconds=self.app.leaseSeconds)

    def _due(self, statuses: list[Status]) -> dict[str, Any]:
        """Which records of these statuses may be claimed. Not what this process holds: that is alive, even if
        the host was suspended and its lease ran out."""

        return {"status": {"$in": statuses}, "leaseUntil": {"$lte": utc_now()}, "claimId": {"$nin": list(self.app._keeper.held)}}

    def _giveUpDead(self):
        """End what a process held that died, unless it may be tried again."""

        died = self.collection.update_many({**self._due(["running"]), **self._spent}, {"$set": self._ending("failed", WORKER_DIED)})

        if died.modified_count:
            logger.error("%s: %d failed: %s", self.name, died.modified_count, WORKER_DIED)

    def _claim(self, where: Where | None = None) -> R | None:
        """Claim the record that has been due longest, or None if none is."""

        while threading.current_thread() not in self.app._keeper.abandoned:
            due = self._due(self._claimable)        # as of before the dead are given up, so it is none of those
            self._giveUpDead()

            raw = self.collection.find_one_and_update(
                {"$and": [due, dict(where or {})]},
                {"$set": {"status": "running", "claimId": newUid(), "claimedAt": utc_now(), "leaseUntil": self._lease()}, **self._counted},
                sort=[("leaseUntil", 1)],
                return_document=ReturnDocument.AFTER,
            )

            if raw is None:
                return None

            try:
                return self._load(raw)
            except Exception as e:      # a validator may raise anything
                # stored by a version whose model was different; left alone, it would be claimed again and again
                record = self.model.model_construct(uid=raw["uid"], status="running", claimId=raw["claimId"])
                self._finish(record, "failed", error=f"it does not fit its model any more: {e}")
                logger.error("%s: %s failed: %s", self.name, record.uid, record.error)

        return None

    @contextmanager
    def _holding(self, record: R) -> Iterator[None]:
        """Renew the lease of a claimed record for as long as the block runs."""

        mine = {"uid": record.uid, "claimId": record.claimId, "status": "running"}
        claimId = str(record.claimId)

        self.app._keeper.hold(claimId, lambda: self.collection.update_one(mine, {"$set": {"leaseUntil": self._lease()}}))

        try:
            yield
        finally:
            self.app._keeper.drop(claimId)

    # --- ending ---

    def _ending(self, status: Status, error: str | None = None) -> dict[str, Any]:
        return {"status": status, "error": error, "finishedAt": utc_now(), "claimId": None, **self._freed}

    def _finish(self, record: R, status: Status, result: Any = None, error: str | None = None, **fields: Any) -> bool:
        """End a claimed record. False if the claim no longer holds it."""

        ending = {**self._ending(status, error and _storable(error)), "result": result, **fields}

        return self._write(record, {**ending, "claimId": record.claimId})

    def _write(self, record: R, fields: dict[str, Any]) -> bool:
        """Set fields on a claimed record, here and in the database, if the claim still holds it. While the
        database is away this waits for it, as long as a lease: the work is done, and would be lost. The
        claimId stays, so that writing again is right when only the reply to a write was lost."""

        if record.status != "running":
            raise ValueError(f"{self.name}: {record.uid} is not held: it was not claimed, or it has ended")

        mine = {"uid": record.uid, "claimId": record.claimId}
        until = time.monotonic() + self.app.leaseSeconds

        for name, value in fields.items():
            setattr(record, name, value)

        while True:
            try:
                written = self.collection.update_one(mine, {"$set": record.model_dump(include=set(fields))})
                break
            except (ConnectionFailure, WriteConcernError) as e:
                if time.monotonic() > until:
                    raise

                logger.warning("%s: %s ended %s, not written yet: %s", self.name, record.uid, record.status, e)
                time.sleep(1)
            except Exception as e:
                if record.result is None:
                    raise

                # the work was done all the same, so only the result is given up
                record.result, record.error = None, _storable(f"its result could not be stored: {e}")
                logger.error("%s: %s: %s", self.name, record.uid, record.error)

        if not written.matched_count:
            logger.warning(
                "%s: %s ended %s after its claim was lost, cancelled or its lease run out, so that was not recorded",
                self.name, record.uid, record.status
            )

        return written.matched_count > 0

    def cancel(self, uid: str) -> bool:
        """Cancel one that nobody is working on. False if somebody is, or it ended, or there is none."""

        return self.cancelMany({"uid": uid}) > 0

    def cancelMany(self, where: Where | None = None) -> int:
        """Cancel every one matching that nobody is working on. Work that is running cannot be stopped."""

        idle = {"$or": [{"status": "pending"}, self._due(["running"])]}

        return self.collection.update_many({"$and": [idle, dict(where or {})]}, {"$set": self._ending("canceled")}).modified_count

    # --- looking ---

    def count(self, where: Where | None = None, status: Status | None = None) -> int:
        return super().count({"$and": [{"status": status}, dict(where or {})]} if status else where)

    def purge(self, status: Status | None = None, *, olderThan: timedelta) -> int:
        """Delete what finished longer ago than that: all of it, or only what ended in the status given."""

        return self.deleteMany({"finishedAt": {"$lt": utc_now() - olderThan}, **({"status": status} if status else {})})


def _storable(error: str) -> str:
    """An error as MongoDB takes it: not megabytes long, and with no lone surrogates."""

    return error[-ERROR_LENGTH:].encode(errors="backslashreplace").decode()
