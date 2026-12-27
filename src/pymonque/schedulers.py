"""Schedulers: calls emitted as tasks again and again, on a rhythm drawn from a distribution."""

import logging
import uuid
from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Literal

from pymongo import IndexModel
from pymongo.errors import DuplicateKeyError

from .calls import CallSpec
from .documents import Part, UtcDatetime, utc_now
from .tasks import Task, TaskFactory


logger = logging.getLogger("pymonque")

NAMESPACE = uuid.UUID("1f0e3d4c-5b6a-4798-8a9b-0c1d2e3f4a5b")

BROKEN_FOR = timedelta(minutes=5)       # until a scheduler that cannot be worked is tried again


def schedulerUid(name: str) -> str:
    return str(uuid.uuid5(NAMESPACE, name))


def beatUid(scheduler: str, deadline: datetime) -> str:
    """The uid of the task emitted for one beat. It is fixed, so however many processes emit the beat, and
    whenever one of them dies, it is one task."""

    return str(uuid.uuid5(NAMESPACE, f"{scheduler}@{deadline.isoformat()}"))


class Scheduler(TaskFactory):
    """A call emitted as a task on a rhythm. Those tasks carry its uid and name as their factory."""

    status:         Literal["enabled", "disabled"] = "enabled"
    work:           CallSpec
    distribution:   CallSpec        # draws the time from one beat to the next
    deadline:       UtcDatetime     # the next beat

    def __repr__(self) -> str:
        return f"Scheduler {self.name}: {self.work!r}"


class schedulers(Part[Scheduler]):
    """Schedulers, which emit into one task engine: the default one, unless you name another.

        scheduler = schedulers(missed="skip")       # instead of the one every app has
        nightly = schedulers(emitsInto="heavy")     # another

    `missed` says what becomes of beats that went by with nobody working: "once" emits one task for all of
    them, due when the first was, "skip" none, "replay" one for each.
    """

    def __init__(
            self,
            collection:     str | None = None,
            *,
            emitsInto:      str = "task",
            missed:         Literal["skip", "once", "replay"] = "once",
            extraIndexes:   Sequence[IndexModel] = ()
        ):

        if missed not in ("skip", "once", "replay"):
            raise ValueError(f"missed is skip, once or replay, not {missed!r}")

        super().__init__(Scheduler, collection, [IndexModel("deadline"), *extraIndexes])
        self.emitsInto = emitsInto
        self.missed = missed

    def _defaultName(self) -> str:
        return "pymonque_scheduler" if self.name == "scheduler" else f"pymonque_scheduler_{self.name}"

    def ensure(self, name: str, work: CallSpec, distribution: CallSpec, enabled: bool | None = None) -> Scheduler:
        """Declare a scheduler by name. Safe at every start: it is created once, its first beat one interval
        from now, and kept in step after that. Only a new distribution starts the rhythm over. Whether it is
        enabled is left as it is in the database, unless you say."""

        scheduler = Scheduler(
            uid=schedulerUid(name), name=name, work=self.app.functions.check(work), distribution=distribution,
            deadline=utc_now() + self.app.distribution.gen(distribution), status="disabled" if enabled is False else "enabled",
        )
        given = scheduler.model_dump(exclude={"uid"})
        always = {"work": given.pop("work")} | ({"status": given.pop("status")} if enabled is not None else {})

        # two steps, each right by itself, so processes starting together may do them in any order
        kept = self._change({"uid": scheduler.uid}, {"$set": always, "$setOnInsert": given}, upsert=True)
        restarted = self._change(
            {"uid": scheduler.uid, "distribution": {"$ne": given["distribution"]}},
            {"$set": {"distribution": given["distribution"], "deadline": given["deadline"]}},
        )

        return restarted or kept or scheduler

    def byName(self, name: str) -> Scheduler | None:
        return self.get(schedulerUid(name))

    def removeNamed(self, name: str) -> bool:
        return self.delete(schedulerUid(name))

    def work(self) -> Scheduler | None:
        """Emit the beat that has been due longest and move its scheduler on. Returns the scheduler as it
        was, or None if none was due.

        Any number of processes may do this at once: a beat is one task whoever emits it, and a deadline is
        moved only from where it was read.
        """

        now = utc_now()
        raw = self.collection.find_one({"deadline": {"$lte": now}}, sort=[("deadline", 1)])

        if raw is None:
            return None

        try:
            scheduler = self._load(raw)
            interval = self.app.distribution.gen(scheduler.distribution)
            following = scheduler.deadline + interval
        except Exception:
            logger.exception("scheduler %s cannot be worked, and is tried again in %s", raw.get("name"), BROKEN_FOR)
            self._moveOn(raw["uid"], raw["deadline"], now + BROKEN_FOR)

            return self.work()      # the next one

        behind = following <= now       # at least one more beat went by unworked

        if scheduler.status == "enabled":
            if behind:
                logger.warning("%r missed at least one beat (missed=%r)", scheduler, self.missed)

            if not behind or self.missed != "skip":
                self._emit(scheduler)

        self._moveOn(scheduler.uid, scheduler.deadline, now + interval if behind and self.missed != "replay" else following)

        return scheduler

    def _moveOn(self, uid: str, deadline: datetime, to: datetime):
        self.collection.update_one({"uid": uid, "deadline": deadline}, {"$set": {"deadline": to}})

    def _emit(self, scheduler: Scheduler):
        try:
            self.app.functions.check(scheduler.work)
        except Exception as e:
            logger.error("%r: this version of the app cannot run it, so its beat was skipped: %r", scheduler, e)
            return

        task = Task(
            uid=beatUid(scheduler.uid, scheduler.deadline), work=scheduler.work, deadline=scheduler.deadline,
            leaseUntil=scheduler.deadline, factory=scheduler,
        )

        try:
            self.app.taskEngines[self.emitsInto].collection.insert_one(task.model_dump())
        except DuplicateKeyError:
            pass        # another process emitted this beat
