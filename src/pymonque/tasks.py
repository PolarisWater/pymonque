"""Tasks: a call due at a time, run at most once by a worker."""

import inspect
import logging
import sys
import threading
import time
import traceback
from collections.abc import Sequence
from concurrent.futures import Future
from contextvars import ContextVar, copy_context
from datetime import datetime
from functools import cached_property
from typing import Any

from pydantic import Field, TypeAdapter
from pymongo import IndexModel

from .calls import CallSpec, argumentsOf
from .claims import Queue, Record, Status
from .documents import Stored, UtcDatetime, utc_now


logger = logging.getLogger("pymonque")


class TaskFunction:
    """A method declared with @task. Reached through the class it builds the call to store; reached through
    an app it is the method itself.

        App.sync(accountId=7)       # the call sync(accountId=7), to schedule
        app.sync(accountId=7)       # runs it now
    """

    def __init__(self, function: Any, timeout: float | None, skipAfter: float | None):
        if timeout is not None and not 0 < timeout <= threading.TIMEOUT_MAX:
            raise ValueError(f"a timeout is a number of seconds above 0, or None, not {timeout!r}")

        code = getattr(function, "__func__", function)

        if inspect.iscoroutinefunction(code) or inspect.isgeneratorfunction(code) or inspect.isasyncgenfunction(code):
            raise TypeError(f"{function.__name__}: calling an async function or a generator does not run it, so it cannot be a task")

        self.function = function        # as it was written: a staticmethod or classmethod is still one
        self.timeout = timeout
        self.skipAfter = skipAfter
        self.name = function.__name__

    def __set_name__(self, owner: type, name: str):
        self.name = name

    def __get__(self, app: Any, cls: type | None = None) -> Any:
        return self if app is None else self.function.__get__(app, cls)

    def __call__(self, **kwargs: Any) -> CallSpec:
        return CallSpec(functionName=self.name, kwargs=kwargs)

    @cached_property
    def arguments(self) -> TypeAdapter[dict[str, Any]]:
        return argumentsOf(self.function.__get__(self, type(self)))     # bound to anything, to take `self` off


def task(function: Any = None, /, *, timeout: float | None = None, skipAfter: float | None = None) -> Any:
    """Declare a method of the app as a task; goes above @staticmethod or @classmethod.

        @task
        def sync(self, accountId: int): ...

        @task(timeout=60, skipAfter=3600)
        @staticmethod
        def ping(): ...

    `timeout`: seconds it may run before it is given up. `skipAfter`: seconds past its deadline after which
    it is not worth running any more. None is no limit.
    """

    if function is None:
        return lambda function: TaskFunction(function, timeout, skipAfter)

    return TaskFunction(function, timeout, skipAfter)


class TaskFactory(Stored):
    """What a task comes from: a scheduler, or "default" if it was scheduled by hand."""

    name: str = "default"


class Task(Record):
    """A call due at a time."""

    work:           CallSpec
    deadline:       UtcDatetime
    factory:        TaskFactory         = Field(default_factory=TaskFactory)
    executionTime:  float | None        = None      # seconds
    key:            str | None          = None      # the key it was scheduled under
    activeKey:      str | None          = None      # the same until it ends: unique, so a key has one task at a time

    def __repr__(self) -> str:
        return f"Task {self.work!r} ({self.uid})"


_current: ContextVar[Task | None] = ContextVar("pymonque_task", default=None)


def current_task() -> Task | None:
    """The task this code is running for, or None outside of one. A thread that a task starts has none."""

    return _current.get()


class GivenUp(Exception):
    """A call outlived its timeout."""


class tasks(Queue[Task]):
    """A task engine: calls due at a time, run by its own worker threads. Any of the app's tasks can be
    scheduled on any engine.

        browser = tasks()                           # another engine beside the default, `task`
        task = tasks(extraIndexes=[IndexModel("work.kwargs.accountId")])

    The second replaces the default engine. It hides the @task decorator, so it goes below the tasks.
    """

    _freed = {"activeKey": None}

    def __init__(self, collection: str | None = None, *, extraIndexes: Sequence[IndexModel] = ()):
        oneByKey = IndexModel("activeKey", unique=True, partialFilterExpression={"activeKey": {"$type": "string"}})
        super().__init__(Task, collection, [oneByKey, *extraIndexes])

    def _defaultName(self) -> str:
        return "pymonque_task" if self.name == "task" else f"pymonque_task_{self.name}"

    def __call__(self, functionName: str, /, **kwargs: Any) -> CallSpec:
        """A checked call of the task of this name."""

        if not isinstance(functionName, str):
            raise TypeError("`task = tasks(...)` hides the @task decorator below it, so declare it after the tasks")

        return self.app.functions(functionName, **kwargs)

    # --- scheduling ---

    def schedule(
            self, work: CallSpec, deadline: datetime | None = None, *, key: str | None = None, factory: TaskFactory | None = None,
        ) -> Task:
        """Queue a call, due at `deadline`, which is UTC unless it has a timezone, or now.

        With a `key` there is one task at a time: while a task of this key waits or runs, that one is
        returned and nothing is queued. If this call is due sooner, the waiting one is moved up to it.

        `factory` is the scheduler it comes from, for a task that queues others on behalf of its own.
        """

        task = Task(
            work=self.app.functions.check(work), deadline=deadline or utc_now(), key=key, activeKey=key,
            factory=factory or TaskFactory(),
        )
        task.leaseUntil = task.deadline

        if key is None:
            self.collection.insert_one(task.model_dump())

            return self._own(task)

        self._giveUpDead()      # one of this key whose worker died does not run any more

        # of processes doing this at the same moment one inserts and the others find it: MongoDB tries those again
        queued = self._change({"activeKey": key}, {"$setOnInsert": task.model_dump(exclude={"activeKey"})}, upsert=True) or task
        sooner = self._change(
            {"uid": queued.uid, "status": "pending", "deadline": {"$gt": task.deadline}},
            {"$set": {"deadline": task.deadline, "leaseUntil": task.deadline}},
        )

        return sooner or queued

    def wait(self, task: Task | str, timeout: float | None = None, interval: float = 0.1) -> Task:
        """Block until a task has ended, whichever process runs it, and return it as it ended. Raises
        TimeoutError after `timeout` seconds."""

        uid = task if isinstance(task, str) else task.uid
        until = None if timeout is None else time.monotonic() + timeout

        while True:
            current = self.get(uid)

            if current is None:
                raise LookupError(f"there is no task {uid}")

            if current.finishedAt:
                return current

            if until is not None and time.monotonic() >= until:
                raise TimeoutError(f"{current!r} is still {current.status} after {timeout}s")

            time.sleep(interval)

    # --- running ---

    def work(self) -> Task | None:
        """Claim the task that has been due longest and see it through. Returns it as it ended, or None if
        none is due."""

        # not the ones this version has no function for: a newer one may be about to start
        task = self._claim({"work.functionName": {"$in": list(self.app.functions.functions)}})

        if task is None:
            return None

        limits: TaskFunction = getattr(type(self.app), task.work.functionName)
        late = (utc_now() - task.deadline).total_seconds()

        with self._holding(task):
            started = time.perf_counter()
            status: Status = "done"
            result = error = None

            try:
                if limits.skipAfter is not None and late > limits.skipAfter:
                    status, error = "outdated", f"{late:.0f}s late, and not worth running after {limits.skipAfter:g}s"
                else:
                    result = self._call(task, limits.timeout)
            except GivenUp as e:
                status, error = "timeout", str(e)
            except KeyboardInterrupt:   # not the task's doing: it is as if the process had died
                raise
            except BaseException:       # sys.exit() or a cancellation too: it must not end the worker
                status, error = "failed", traceback.format_exc()

            self._finish(task, status, result, error, executionTime=time.perf_counter() - started)

        if task.status != "done":
            logger.error("%r ended %s: %s", task, task.status, task.error)

        return task

    def _call(self, task: Task, timeout: float | None) -> Any:
        """Run the call: here, or with a timeout in a thread of its own, which is left behind if it outlives
        it. A thread cannot be stopped, but what it holds is let go, and it gets nothing more."""

        def run() -> Any:
            _current.set(task)

            return self.app.functions.run(task.work)

        if timeout is None:
            return copy_context().run(run)

        outcome: Future[Any] = Future()

        def call():
            try:
                outcome.set_result(run())
            except BaseException as e:
                outcome.set_exception(e)

        thread = threading.Thread(target=call, name=f"pymonque-{task.work.functionName}", daemon=True)
        thread.start()
        thread.join(timeout)

        if outcome.done():
            return outcome.result()

        frame = sys._current_frames().get(thread.ident or 0)
        self.app._leaveBehind(thread)

        raise GivenUp(
            f"not finished after {timeout:g}s, so it was given up and its thread left behind. It was at:\n"
            + "".join(traceback.format_stack(frame) if frame else [])
        )

    def flagIncompatible(self):
        """End the waiting tasks this app has no function for, which would wait for ever. For a process that
        is starting workers, when no other version is live."""

        flagged = self.collection.update_many(
            {"status": "pending", "work.functionName": {"$nin": list(self.app.functions.functions)}},
            {"$set": self._ending("incompatible", "this version of the app has no task of this name")},
        ).modified_count

        if flagged:
            logger.warning("%s: %d waited for a task this app does not have, and are now incompatible", self.name, flagged)
