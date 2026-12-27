# Reference

All of it is imported from `pymonque`. [App](#app) · [Collections](#collections) · [Tasks](#tasks) ·
[Schedulers](#schedulers) · [Piles](#piles) · [Leases](#leases) · [Versions](#one-version-at-a-time) ·
[Cleaning up](#cleaning-up) · [Good to know](#good-to-know) · [Upgrading from 3.1](#upgrading-from-31)

## App

```python
class App(BaseApp):
    leaseSeconds = 900
    groups = collection(Group)
    outbox = pile(Email, maxAttempts=3)
    heavy  = tasks()                        # another task engine

    @task(timeout=60, skipAfter=3600)
    def sync(self, accountId: int): ...

    scheduler = schedulers(missed="skip")   # instead of the default one
```

| On the class | |
|---|---|
| `leaseSeconds = 300` | how long after a process died the work it held is taken over |
| `distributions = BaseDistributions` | [what schedulers draw intervals from](#distributions) |
| `task`, `scheduler` | the default task engine and the schedulers. Replace them with `tasks(…)` and `schedulers(…)`; `task = tasks(…)` hides the decorator, so it goes below the tasks |
| `cleanupFinished` | [a task every app has](#cleaning-up) |

Parts and tasks are inherited, from mixins too. A subclass takes one away by setting its name to
something else.

| `App(db, pollInterval=1.0, retireAfter=None)` | |
|---|---|
| `pollInterval` | seconds an idle worker waits before it looks again |
| `retireAfter` | how many [timed-out calls](#tasks) may still run before the process stops itself |
| `run(taskWorkers=0, schedulerWorkers=0, timeout=None)` | work until SIGINT or SIGTERM, finish what is in flight and return; `False` if `timeout` seconds were not enough. A signal a second or more after the first exits at once |
| `startWorkers(taskWorkers=0, schedulerWorkers=0)` | the same without blocking, and without signals |
| `stopWorkers(timeout=None)` | finish what is in flight and check out; `False` if `timeout` seconds were not enough |
| `requestStop()` | claim nothing more; returns at once |
| `running`, `retired` | |
| `fingerprint`, `liveWorkers()`, `checkIn()`, `checkOut()` | [one version at a time](#one-version-at-a-time) |
| `taskEngines`, `piles` | by name |

`taskWorkers` is a number of threads for every task engine, or a dict: `{"task": 4, "heavy": 1}`.
`schedulerWorkers` is one for every `schedulers()`.

A worker process, for a supervisor to restart:

```python
drained = app.run(taskWorkers=4, schedulerWorkers=1, timeout=30)
sys.exit(3 if app.retired else 0 if drained else 1)
```

## Collections

`collection(Model, collection=None, *, key="uid", extraIndexes=())`, with `Model` a `Document`. Stored in
the collection named after the attribute, or `collection`. The key is unique.

| | |
|---|---|
| `create(**fields)`, `insert(doc)`, `insertMany(docs)` | store new ones |
| `build(**fields)` | one that is not stored yet |
| `save(doc)`, `doc.save()` | store the whole document, whether it was stored or not |
| `update(key, **fields)` | write only these fields, checked together with the rest; the document, or `None` |
| `get(key)`, `findOne(where)`, `find(where, sort, limit)`, `count(where)` | |
| `delete(key)`, `doc.delete()`, `deleteMany(where)` | |
| `.collection` | the pymongo collection |

Tasks, items and schedulers can be read the same way: `app.task.find({"work.functionName": "sync"})`. They
are changed only through the methods below.

An alias is the name in the database, except in the models inside a document: those are stored by field name.
Reading takes either.

## Tasks

`@task`, or `@task(timeout=None, skipAfter=None)`, on a method, `@staticmethod` or `@classmethod`:

| | |
|---|---|
| `timeout` | seconds a call may run. After that the task ends as `timeout` and the worker goes on. The call itself cannot be stopped: it runs on in its thread, gets no more items, and what it holds is let go |
| `skipAfter` | seconds past its deadline after which a task ends as `outdated` instead of running |

Arguments are passed by keyword and checked twice: when the call is scheduled (`LookupError`,
`pydantic.ValidationError`) and when it runs. The function gets the types it declares. An `async` function
is refused; call `asyncio.run()` inside a plain one.

An engine, `tasks(collection=None, *, extraIndexes=())`, runs any of the app's tasks. `heavy = tasks()` is
stored in `pymonque_task_heavy`, the default one in `pymonque_task`.

| | |
|---|---|
| `schedule(call, deadline=None, *, key=None, factory=None)` | due at `deadline`, or now. `factory` is the scheduler it comes from, for a task that queues others on behalf of its own |
| `wait(task, timeout=None, interval=0.1)` | until it has ended, in whatever process; `TimeoutError` |
| `cancel(uid)`, `cancelMany(where)` | those that nobody is working on |
| `count(where, status=None)`, `purge(status=None, *, olderThan)` | |
| `task(name, **kwargs)` | a checked call by name: `app.task("sync", accountId=7)` |
| `work()` | run the task that has been due longest; what a worker does |

**A key has one task at a time.** While a task of that key waits or runs, `schedule()` returns that one,
moved up if the new call is due sooner. Once it has ended the key is free.

| `Task` | |
|---|---|
| `uid`, `work`, `deadline`, `key`, `createdAt`, `claimedAt`, `finishedAt`, `executionTime` (seconds) | |
| `status` | `pending`, `running`, then one of `done`, `failed`, `timeout`, `outdated`, `canceled`, `incompatible` (this version has no such task) |
| `result`, `error` | what it returned; why it ended otherwise. A result MongoDB cannot store is dropped: the task is still `done`, and `error` says so |
| `factory.name`, `factory.uid` | the scheduler it came from; the name is `default` if there is none |

`current_task()` is the `Task` that the code runs for, or `None` outside of one. A thread that a task starts
has none.

## Schedulers

```python
app.scheduler.ensure("clean logs", App.cleanLogs(days=30), app.distribution("normal", dailyFrequency=4, stdFraction=0.2))
```

| | |
|---|---|
| `ensure(name, call, distribution, enabled=None)` | create it, its first beat one interval from now, or bring it up to date. Only another distribution starts the rhythm over. `enabled` is left as stored unless you say |
| `byName(name)`, `removeNamed(name)` | a scheduler stays until it is removed |
| `work()` | emit the beat that has been due longest |

Declared with `schedulers(collection=None, *, emitsInto="task", missed="once", extraIndexes=())`, of which an
app may have several. `nightly = schedulers(emitsInto="heavy")` is stored in `pymonque_scheduler_nightly`, and
its beats become tasks of the engine `heavy`.

`missed` says what becomes of beats that went by with nobody working: `"once"` emits one task for all of them,
due when the first was, `"skip"` none, `"replay"` each.

To bring a beat forward, set its `deadline` through `.collection`.

### Distributions

`constant`, `normal(stdFraction)`, `lognormal(sigma)` and `exponential`, each with `dailyFrequency`, the beats
a day on average. Your own:

```python
class Rhythms(BaseDistributions):
    @staticmethod
    def every(minutes: float) -> timedelta:
        return timedelta(minutes=minutes)

class App(BaseApp):
    distributions = Rhythms
```

## Piles

`pile(Model=None, collection=None, *, maxAttempts=1, extraIndexes=())`: items carrying a `Model`, or any dict,
in `pymonque_pile_<name>`.

| | |
|---|---|
| `add(data)`, `add(**fields)`, `addMany(datas)` | |
| `update(uid, data)` | replace the data of an item |
| `work(where=None)` | a block holding the item that has waited longest, or `None` |
| `claim(where=None)` | the same without a block. Its lease is not renewed: end it in time |
| `cancel`, `cancelMany`, `count`, `purge` | as for tasks |

| In the block | |
|---|---|
| `item.data`, `item.uid`, `item.attempts` | |
| `item.done(result=None)` | worked. The end of the block means the same |
| `item.fail(error=None)` | cannot be worked; not claimed again. An exception means the same, and goes on |
| `item.release(delay=0)` | not worked: back to its place, or after `delay` seconds. The try is given back |

These record the outcome and return, so the block goes on: `return` after them. They give `False` if the
claim was lost, and then nothing is written.

A claim uses up a try. An item whose process died is claimed again while it has tries left, and has `failed`
after that. The default is one try, since nobody knows how far the first one got.

## Leases

`leaseUntil` says when a record may be claimed: once due, or once its holder's lease ran out. The lease is
renewed every third of `leaseSeconds`, or 15 s, for as long as the work runs.

- The hosts' clocks have to agree to well within a lease. Any host with NTP does.
- A process cut off or suspended for longer than a lease loses its work to the others, while it may still be
  doing it. An item can then be worked twice: give `item.uid` to the system you write to, to tell.
- A task whose worker died stays `running` until a worker claims from that engine, or `schedule()` its key.
- While the database is away, a worker holds on to how its work ended for up to a lease.

## One version at a time

`startWorkers()` and `run()` raise `VersionMismatch` while a process with another `fingerprint` is live. It
covers the arguments and limits of every task, the distributions, and the settings and models of every part,
but not what a function does.

- A process counts as live until it checks out, or for a minute if it died. `liveWorkers()` lists them, with
  `host`, `pid`, `fingerprint`, `startedAt`, `lastSeen`, `workers` (threads by engine) and `leftBehind` (timed-out
  calls that still run).
- Workers check in by themselves. A process without any, such as a web server that schedules calls, may
  `checkIn()` too, so that workers of another version do not start beside it.
- Starting workers ends the waiting tasks that this version does not have as `incompatible`.

## Cleaning up

What finished stays, as the history of what ran, until you schedule its removal:

```python
app.scheduler.ensure("cleanup", App.cleanupFinished(days=30), app.distribution("constant", dailyFrequency=1))
```

## Good to know

- Times are naive UTC in milliseconds, as MongoDB keeps them. One without a timezone counts as UTC, so
  schedule with `utc_now() + …`, not `datetime.now() + …`. A field typed `UtcDatetime` converts what it gets.
- Tasks, items and schedulers may carry fields of yours, written through `.collection`. They are left alone.
- `skipAfter` counts from the deadline, which for a task emitted under `missed="once"` is the first beat missed.
- A scheduler that beats faster than `pollInterval` misses beats.
- Ctrl+C in a script that works by hand is as if it had died: what it held waits for its lease to run out.
- Everything blocks. In an async server, call it through a thread pool.
- A task must not fork, which `multiprocessing` does by default up to Python 3.13: a `Pool` then hangs. Use
  `multiprocessing.get_context("forkserver")`.
- Errors are logged to the logger `pymonque`.

## Upgrading from 3.1

The stored documents stay valid. Stop the 3.1 workers, then start those of 4.0; they refuse to run side by side.

| 3.1 | 4.0 |
|---|---|
| `taskLeaseSeconds`, `pileLeaseSeconds`, `schedulerLeaseSeconds`, `leaseSeconds=` on a part | `leaseSeconds` on the class |
| `taskTimeout`, `taskSkipAfter`, `pileMaxAttempts`, `schedulerMissed` on the class, now **ignored** | on each `@task`, `pile()`, `schedulers()` |
| `App(taskPollInterval=, schedulerPollInterval=)`, `pollInterval=` on a part | `App(pollInterval=)` |
| `App(enforceVersion=, heartbeatInterval=, workerStaleAfter=, backlogWarnAfter=, backlogInterval=)` | gone |
| `emitsInto=heavy`, `schedulerWorkers={…}` | `emitsInto="heavy"`; a number, for every `schedulers()` |
| `Task` and `Scheduler` subclasses, `runWork()`, `taskFields()`, `bind()` | gone: pass what the call needs as arguments, find it by `work.kwargs.…`, and [move what is stored](#fields-of-task-and-scheduler-subclasses) |
| a task bound to its own uid | `current_task().uid` |
| `pile.done(item)`, `pile.fail(item)`, `pile.release(item)` | `item.done()`, `item.fail()`, `item.release()` |
| `w.done()`, `w.fail()`, `w.release()` leave the block | they return: add a `return` |
| `w.confirm()`, `renewLease()`, ending an item by its uid | gone |
| `pile.build(data=…)` | `Item[Model](data=…)` |
| `release(delay=timedelta)`, `executionTime` as a `timedelta` | seconds |
| `purge(age)`, `statuses=` | `purge(status=None, olderThan=timedelta)` |
| `registry.live()`, `.register()`, `.beat()`, `.deregister()` | `liveWorkers()`, `checkIn()`, `checkOut()` |
| `taskWorkers`, `schedulerWorkers`, `abandonedThreads` in the registry, `_report()` | `workers`, `leftBehind`; gone |
| `scheduler.add()`, `upsert()`, `update()`; `scheduleFromDistribution()` | `ensure()`; `schedule(call, utc_now() + app.distribution.gen(…))` |
| `save()`, `update()` on tasks, items and schedulers | gone, but for `pile.update(uid, data)` |
| `exists()`, `counts()`, `reload()`, `backlog()`, `app.taskWorkers()`, `abandoned()`, `init()`, `syncClock()` | gone: `count(where)`, `get(key)` |
| changing a document's key and saving it | `update(key, …)` |
| a timeout raised `TaskStopped` inside the call | the call runs on in its thread |
| a result MongoDB cannot store failed the task | the task is `done`, without the result |
| `TaskNotFound`, `DistributionNotFound` | `LookupError` |
| `TaskValidationError`, `DistributionValidationError` | `pydantic.ValidationError`; `ValueError` for an interval that is not above 0 |
| `UnboundDocument` | `RuntimeError` |
| `upgradeFrom2()` | upgrade to 3.1 first |

To go back to 3.1, stop the 4.0 workers and give the schedulers back the field they are claimed by, in each of
their collections: `db.pymonque_scheduler.updateMany({}, [{$set: {leaseUntil: "$deadline"}}])`.

### Fields of `Task` and `Scheduler` subclasses

They are in the stored tasks and schedulers, beside the call. Before the first worker of 4.0 starts, copy them
into it, in every collection that has them:

```python
app.task.collection.update_many(
    {"accountId": {"$ne": None}, "work.kwargs.accountId": None}, [{"$set": {"work.kwargs.accountId": "$accountId"}}],
)
```
