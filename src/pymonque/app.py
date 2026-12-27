"""BaseApp: an app declared in one class, and the processes that run it."""

import hashlib
import json
import logging
import os
import random
import signal
import socket
import threading
import time
from collections.abc import Mapping
from datetime import timedelta
from functools import cached_property
from typing import Annotated, Any, ClassVar

import pymongo
from pydantic import Field, TypeAdapter
from pydantic.json_schema import GenerateJsonSchema
from pymongo.database import Database
from pymongo.errors import PyMongoError

from .calls import Functions, declared
from .claims import Keeper
from .distributions import BaseDistributions, Distributions
from .documents import Part, Stored, UtcDatetime, newUid, utc_now
from .piles import pile
from .schedulers import schedulers
from .tasks import TaskFunction, task, tasks


logger = logging.getLogger("pymonque")

HEARTBEAT = 15          # seconds between two signs of life from a process, at most
GONE_AFTER = 60         # seconds without one after which it is not counted as live


class VersionMismatch(Exception):
    """A live process runs another version of the app."""


class Worker(Stored):
    """A process of the app, as it checked in."""

    fingerprint:    str
    host:           str
    pid:            int
    startedAt:      UtcDatetime
    lastSeen:       UtcDatetime
    workers:        dict[str, int] = {}     # threads, by engine
    leftBehind:     int = 0                 # calls that outlived their timeout and still run


class _Shape(GenerateJsonSchema):
    """The JSON schema of what is stored: without defaults, which are code and may print differently in
    every process, and with only the kind of a type that has no schema."""

    def default_schema(self, schema):
        return self.generate_inner(schema["schema"])

    def handle_invalid_for_json_schema(self, schema, error_info):
        return {"python": schema["type"]}


class BaseApp:
    """An app. Subclass it and declare the parts:

        class App(BaseApp):
            groups = collection(Group)
            outbox = pile(Email, maxAttempts=3)

            @task(timeout=60)
            def sync(self, accountId: int): ...

        app = App(db)               # in any process, at any time: it writes nothing but indexes
        app.run(taskWorkers=4)      # in a worker process
    """

    # the functions that schedulers draw their intervals from
    distributions: ClassVar[type[BaseDistributions]] = BaseDistributions

    # how long after a process died the work it held is taken over; a live one renews its leases
    leaseSeconds: ClassVar[float] = 300

    db:             Database[dict[str, Any]]
    functions:      Functions           # the tasks, by name
    distribution:   Distributions
    taskEngines:    dict[str, tasks]
    piles:          dict[str, pile]
    pollInterval:   float
    retireAfter:    int | None
    retired:        bool                # it stopped itself, having too many threads left behind

    registry = Part(Worker, "pymonque_workers")

    @task
    def cleanupFinished(self, days: Annotated[float, Field(ge=0)] = 30) -> dict[str, int]:
        """Delete the tasks and items that finished more than `days` ago, and the processes gone as long.
        Schedule it: until then all of it is kept, as the history of what ran."""

        age = timedelta(days=days)

        return {
            "tasks": sum(engine.purge(olderThan=age) for engine in self.taskEngines.values()),
            "items": sum(each.purge(olderThan=age) for each in self.piles.values()),
            "workers": self.registry.deleteMany({"lastSeen": {"$lt": utc_now() - max(age, timedelta(seconds=GONE_AFTER))}}),
        }

    # after the last @task above, which this hides
    task = tasks()
    scheduler = schedulers()

    def __init_subclass__(cls, **kwargs: Any):
        super().__init_subclass__(**kwargs)

        # these may be replaced by one of their kind, and no other name of BaseApp by a part or a task
        replaceable = {"task": tasks, "scheduler": schedulers, "cleanupFinished": TaskFunction}

        for name, value in {**declared(cls, Part), **declared(cls, TaskFunction)}.items():
            own = name in vars(BaseApp) or name in BaseApp.__annotations__

            if own and value is not vars(BaseApp).get(name) and not isinstance(value, replaceable.get(name, ())):
                raise TypeError(f"{cls.__name__}.{name} would replace a part of BaseApp; give it another name")

            if isinstance(value, schedulers) and not isinstance(getattr(cls, value.emitsInto, None), tasks):
                raise TypeError(f"{cls.__name__}.{name} emits into {value.emitsInto}, which is not a task engine of this app")

    def __init__(self, db: Database, *, pollInterval: float = 1.0, retireAfter: int | None = None):
        """`pollInterval`: seconds an idle worker waits before it looks again. `retireAfter`: how many calls
        may outlive their timeout, and still run, before this process stops itself to be started afresh."""

        cls = type(self)

        self.db = db
        self.pollInterval = pollInterval
        self.retireAfter = retireAfter
        self.retired = False

        functions = declared(cls, TaskFunction)

        self.functions = Functions(
            "task", {name: getattr(self, name) for name in functions}, {name: each.arguments for name, each in functions.items()},
        )
        self.distribution = Distributions(cls.distributions)

        self._keeper = Keeper(min(HEARTBEAT, self.leaseSeconds / 3))
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._uid = newUid()
        self._lastSeen = utc_now()

        self._parts = {name: part._bind(self) for name, part in declared(cls, Part).items()}
        self.taskEngines = {name: part for name, part in self._parts.items() if isinstance(part, tasks)}
        self.piles = {name: part for name, part in self._parts.items() if isinstance(part, pile)}

        for name, part in self._parts.items():
            setattr(self, name, part)

    # --- one version at a time ---

    @cached_property
    def fingerprint(self) -> str:
        """What the processes sharing a database must agree on: the arguments and limits of every task, the
        distributions, and the settings and stored fields of every part. It cannot see what a function does."""

        def shape(of: Any) -> Any:
            schema = (of if isinstance(of, TypeAdapter) else TypeAdapter(of)).json_schema(schema_generator=_Shape)

            # without the descriptions, which docstrings are
            return json.loads(json.dumps(schema), object_hook=lambda each: {
                name: value for name, value in each.items() if name != "description" or isinstance(value, dict)
            })

        surface = [
            *([name, each.timeout, each.skipAfter, shape(each.arguments)] for name, each in declared(type(self), TaskFunction).items()),
            *([name, shape(arguments)] for name, arguments in self.distribution.arguments.items()),
            *(
                # its plain attributes are its settings
                [name, {k: v for k, v in vars(part).items() if isinstance(v, str | int | float)}, shape(part.model)]
                for name, part in self._parts.items()
            ),
        ]

        return hashlib.sha1("\n".join(sorted(json.dumps(each, sort_keys=True) for each in surface)).encode()).hexdigest()[:12]

    @property
    def workerUid(self) -> str:
        """This process, in the registry. A forked one is another."""

        return f"{self._uid}-{os.getpid()}"

    def liveWorkers(self) -> list[dict[str, Any]]:
        """The processes that are checked in, whatever their version."""

        since = utc_now() - timedelta(seconds=GONE_AFTER)

        return list(self.registry.collection.find({"lastSeen": {"$gte": since}}, {"_id": 0}))

    def _refuseOtherVersions(self):
        others = [each for each in self.liveWorkers() if each.get("fingerprint") != self.fingerprint]

        if others:
            where = ", ".join(f"{each.get('host')}:{each.get('pid')} ({each.get('fingerprint')})" for each in others)

            raise VersionMismatch(f"another version of this app is live: {where}; this is {self.fingerprint}. Stop that one first.")

    def checkIn(self, workers: Mapping[str, int] | None = None):
        """Be counted as a live process until checkOut(). Workers do it when they start; a process without
        any may too, so that a worker of another version refuses to start beside it."""

        self._lastSeen = utc_now()

        worker = Worker(
            uid=self.workerUid, fingerprint=self.fingerprint, host=socket.gethostname(), pid=os.getpid(),
            startedAt=self._lastSeen, lastSeen=self._lastSeen, workers=dict(workers or {}),
        )
        self.registry.collection.replace_one({"uid": worker.uid}, worker.model_dump(), upsert=True)
        self._keeper.hold(worker.uid, self._stillHere)

    def _stillHere(self):
        now = utc_now()
        leftBehind = sum(thread.is_alive() for thread in self._keeper.abandoned)
        self.registry.collection.update_one({"uid": self.workerUid}, {"$set": {"lastSeen": now, "leftBehind": leftBehind}})

        # it was suspended or cut off, and another version may have started meanwhile
        if self.running and now - self._lastSeen > timedelta(seconds=GONE_AFTER):
            try:
                self._refuseOtherVersions()
            except VersionMismatch:
                logger.exception("this process was gone for a while, so it stops")
                self.requestStop()

        self._lastSeen = now

    def checkOut(self):
        """Not be counted any more. stopWorkers() does it too."""

        self._keeper.drop(self.workerUid)

        try:
            with pymongo.timeout(5):
                self.registry.delete(self.workerUid)
        except PyMongoError as e:
            logger.warning("this process was not checked out, and counts as live for another %ds: %r", GONE_AFTER, e)

    # --- workers ---

    def run(self, taskWorkers: int | Mapping[str, int] = 0, schedulerWorkers: int = 0, timeout: float | None = None) -> bool:
        """Work until SIGINT or SIGTERM, then finish what is in flight and return. Another signal, a second
        or more later, exits at once. Returns False if `timeout` seconds were not enough to finish; None waits
        however long it takes.

            drained = app.run(taskWorkers=4, schedulerWorkers=1)
            sys.exit(3 if app.retired else 0 if drained else 1)
        """

        if not taskWorkers and not schedulerWorkers:
            raise ValueError("give run() workers to start, such as taskWorkers=4, schedulerWorkers=1")

        signals: list[float] = []

        def onSignal(signum: int, frame: Any):
            signals.append(time.monotonic())

            if signals[-1] > signals[0] + 1:        # not one stop that arrives twice, as systemd and `uv run` make it
                os._exit(128 + signum)

        previous = {each: signal.signal(each, onSignal) for each in (signal.SIGINT, signal.SIGTERM)}

        try:
            self.startWorkers(taskWorkers, schedulerWorkers)

            while self.running and not signals and not self._stop.is_set():
                time.sleep(0.1)

            logger.info("stopping: finishing what is in flight")

            return self.stopWorkers(timeout)
        finally:
            for each, handler in previous.items():
                signal.signal(each, handler)

    def startWorkers(self, taskWorkers: int | Mapping[str, int] = 0, schedulerWorkers: int = 0):
        """Start worker threads: `taskWorkers` on every task engine, or by the name of the engine, and
        `schedulerWorkers` on every schedulers part. Refuses with VersionMismatch while a process of another
        version is live. If it raises, none it started goes on."""

        workers = {name: taskWorkers for name in self.taskEngines} if isinstance(taskWorkers, int) else dict(taskWorkers)
        unknown = workers.keys() - self.taskEngines.keys()

        if unknown:
            raise ValueError(f"there is no task engine {', '.join(sorted(unknown))}")

        workers |= {name: schedulerWorkers for name, part in self._parts.items() if isinstance(part, schedulers)}
        checkedIn, working = self.workerUid in self._keeper.held, len(self._threads)

        try:
            # checked in first, so that of two versions starting at once at least one sees the other
            self.checkIn(workers)
            self._refuseOtherVersions()

            for engine in self.taskEngines.values():
                engine.flagIncompatible()

            for name, count in workers.items():
                for number in range(count):
                    thread = threading.Thread(target=self._work, args=(self._parts[name], self._stop), name=f"pymonque-{name}-{number}", daemon=True)
                    thread.start()
                    self._threads.append(thread)
        except BaseException:
            if not checkedIn or len(self._threads) > working:       # what was there before stays
                self.stopWorkers(timeout=0)

            raise

    def _work(self, engine: tasks | schedulers, stop: threading.Event):
        while not stop.is_set():
            try:
                idle = engine.work() is None
            except BaseException:       # the database is away, or anything else: a worker outlives it
                logger.exception("%s: a worker failed, and goes on", engine.name)
                idle = True

            if idle:
                stop.wait(self.pollInterval * random.uniform(0.9, 1.1))     # so that workers do not poll in step

    @property
    def running(self) -> bool:
        return any(thread.is_alive() for thread in self._threads)

    def requestStop(self):
        """Claim nothing more, until stopWorkers(), which waits; this returns at once."""

        self._stop.set()

    def stopWorkers(self, timeout: float | None = None) -> bool:
        """Claim nothing more, finish what is in flight, and check out. Returns False if `timeout` seconds
        were not enough; the workers then still stop as they finish."""

        self.requestStop()
        until = None if timeout is None else time.monotonic() + timeout

        for thread in self._threads:
            thread.join(None if until is None else max(0, until - time.monotonic()))

        self._threads = [thread for thread in self._threads if thread.is_alive()]
        self._stop = threading.Event()      # workers can be started again, while those that still finish keep the old one
        self.checkOut()

        if self._threads:
            logger.warning("%d worker(s) did not finish in %gs", len(self._threads), timeout)

        return not self._threads

    def _leaveBehind(self, thread: threading.Thread):
        """A call outlived its timeout. With too many of them still running, this process retires."""

        left = self._keeper.abandon(thread)

        if self.retireAfter is not None and left >= self.retireAfter:
            logger.error("%d calls outlived their timeout and still run, so this process retires", left)
            self.retired = True
            self.requestStop()
