# Design notes

Why things are as they are, what is decided but not built, what is on hold, and what is deliberate. The notes
on 3.x, longer and mostly about code that is gone: `git show 78cb9c2:docs/design-notes.md`.

## 4.0: the same ideas in a third of the code

A review of 3.1.0 found a dozen bugs, most of them where one feature met another. Instead of fixing each, the
library was written again, as small as it could be without giving up its ideas (4,350 lines became 1,600).

**Unchanged:** one class declares the app. A task is a call stored as data, checked when it is stored and when
it runs, and run at most once. Schedulers are declared by name, on random intervals, and each beat is one
task. Piles have leases and tries. Any process may construct the app. One version works at a time. The
documents of 3.1 stay valid, but for fields that `Task` and `Scheduler` subclasses added.

**Slightly changed:**

- *A part is its own declaration.* `outbox = pile(Email)` is a settings object on the class, and each app works
  with a copy bound to its database. A type checker therefore knows that `app.outbox.claim().data` is an `Email`.
- *Tasks, items and schedulers are records to read.* They change only through what is done with them. That is
  what a set of kept fields, guarded writes and uid verdicts protected in 3.1.
- *`item.done()`, `fail()` and `release()` return* instead of leaving the block by an exception, which needed a
  private `BaseException`, nesting rules and a caveat. The price is a `return` after them.
- *A call that outlives its timeout runs on.* Raising an exception inside its thread stopped only pure Python,
  could hit the wrong code, and took more code than the timeout. `retireAfter` is the answer to calls that hang.
- *`emitsInto` is the name of an engine,* not its declaration, so that it can be said in a mixin too.
- *One `leaseSeconds`,* for the app. Leases are renewed, so their length only says how soon a death is noticed.
- *A result that cannot be stored* does not fail the task: the work was done.

**Removed:** `Task` and `Scheduler` subclasses with `runWork()` and `taskFields()` (arguments can be queried and
indexed: `work.kwargs.accountId`); defaults for the whole app (each task and pile says its own); backlog
warnings; the server's clock (hosts have NTP, and leases are long); `confirm()`; `init()`; most exceptions
(`LookupError`, `ValueError` and pydantic's say the same); the upgrade from 2.0.

**Kept for one app** that cannot do without them:

- several `schedulers()`, each with its own engine;
- `current_task()`: all it records names the task that did it. In 3.1 a `Task` subclass bound the uid into the call;
- `schedule(factory=)`: its tasks queue others for the scheduler they came from;
- `leftBehind` in the registry: its console shows workers that are about to retire.

### Decisions inside it

- **The claim stays on a record that has ended,** and only a takeover or a cancel clears it. A write whose reply
  was lost can then be repeated, and still counts.
- **A process never gives up what it holds itself.** After a suspend its workers may look before its leases are
  renewed.
- **The dead are given up by whoever claims next,** in one update before the claim, not by a sweep of its own.
- **Ctrl+C is a crash, anything else that is raised is a failure,** for tasks and items alike. Otherwise a loop
  that works by hand could not be interrupted. Closing a generator that holds an item is a crash too.
- **A second signal within a second is the same stop.** systemd signals every process of a unit, and `uv run`
  passes its own on, so one stop arrives twice.
- **A process that was gone for over a minute looks for another version again,** and stops if there is one.
- **The fingerprint is made of JSON schemas,** without defaults, which may print differently in every process,
  and without descriptions, so that a docstring is no new version.
- **A task scheduled by hand has the factory `default`,** as in 3.1, so that a 3.1 worker can still run what a
  4.0 process queued while an upgrade is under way.
- **Indexes are created one by one.** mongomock's `create_indexes` ignores a partial filter, and apps test with
  mongomock.
- **Tasks, items, schedulers and the registry are written by majority and read from the primary,** whatever the
  database is set to: a claim that only a primary knows of is lost if it fails over. Your documents follow your
  settings.
- **Cleaning up is a task, not a TTL index,** so the age is decided in code, for every kind in one place.

### Python

Stays at 3.13, which every app using the library runs on; tested on 3.14 and 3.15 too. Nothing in either
would remove code here: threads still cannot be stopped, and deferred annotations, lazy imports, `sentinel` and
`frozendict` save no line. `uuid7` and `InterpreterPoolExecutor` were looked at: uids need no order, and a call
needs its app, which an interpreter of its own cannot share.

### Known, and left alone

- Two `update()`s at the same moment, each valid by itself, can together store a document its validators refuse.
- `stopWorkers()` checks out even if its timeout ran out, since the process is about to exit.
- The fingerprint differs between processes for an enum whose values are sets, and between `python app.py` and
  `import app` if one part holds two models of the same name.
- The registry shows the worker counts of the last `startWorkers()` only.
- A process that was suspended while another ran `cleanupFinished(days=0)` is not in the registry any more.
- What a task forks inherits the claims and the signal handlers of the worker process: it renews its parent's leases,
  and a `multiprocessing.Pool` hangs, as in 3.1. Python advises against forking a process that has threads, and no
  longer does by default from 3.14, so this is only documented.

## Decided, not built yet

### Pinning a task to an engine

Any engine runs any task, so only discipline keeps a task out of processes not equipped for it; one app has a
table of which engine each task goes to. A task may name its engine:

    heavy = tasks()

    @task(timeout=600, runsOn=heavy)    # or "heavy", for a task declared in a mixin
    def render(self, jobId: int): ...

- **On the task, not as a list on the engine:** one line then keeps it out of every engine but its own.
- `schedule()` refuses it elsewhere, and `ensure()` too, rather than failing at every beat. It becomes part of
  the names an engine claims, and of the fingerprint.
- Tasks left in the wrong collection by an older version are logged, not ended: they are valid work.
- Not covered: processes of different abilities on one engine. `taskWorkers={"heavy": 0}` is the answer; a
  `requires=` per task would make the claim differ per process, which the fingerprint exists to forbid.

### Pools: things borrowed and returned

A pile holds work that is used up. A pool holds a fixed set of things that a worker borrows and gives back:
proxies, accounts, API keys, devices.

    proxies = pool(Proxy, key="host")

    with app.proxies.hold() as proxy:       # None if none is free
        ...
        proxy.release(delay=30)             # back, but not for 30 s
        proxy.disable("401 from it")        # out, until enabled again

- **The same claim, another ending.** The end of the block and an exception both return it, an exception being
  recorded as `lastError`; a lease that ran out returns it too. No tries. The one idle longest goes first.
- Statuses `free`, `held`, `disabled`. `sync(…)` upserts by key from configuration, and disables what is gone
  from it instead of deleting it. `hold(where=…)` for a subset, `hold(wait=…)` to wait for one.
- **Disabled ones are tested again by a task of yours,** on a scheduler:
  `self.proxies.recheck(lambda proxy: ping(proxy.host), disabledFor=3600)`. Only those that a holder disabled;
  never one that a person or `sync()` did.
- In the fingerprint; not in `cleanupFinished()`, having no history.

## On hold

- **Calendar times:** "every day at 03:00", with a time zone, computed from the last beat. Distributions are
  intervals, and drift. Wants designing, not bolting on.
- **Hooks for monitoring,** when a task or item ends. Logging is the interface for now.
- **Async.** Everything blocks. Not planned.
- **Waiting on an item; how long an item was held.**
- **Asked for by apps that work around them:** a build number beside the fingerprint, so that a new worker can
  retire an old one; `pile(keepFinished=True)`, to be spared by `cleanupFinished`; `pile.reopen(uid, data)`, to
  work an ended item again; `find(skip=)`, for paged lists.

## Deliberate

- **Tasks are never retried.** One either works or fails; one that must succeed retries in its own code. Items
  have tries because the process holding one can die before saying how it went.
- **`fail()` is final, `release()` gives the try back:** a try is a run whose outcome nobody knows.
- **Schedulers have no limits,** only `missed`. Emitting is one read and two writes.
- **A key is taken while its task has not ended,** and no longer. "Once, ever" would last only until the cleanup.
- **Limits belong to a task, tries to a pile,** not to a call or an item: they describe the work.
- **Plain collections are in the fingerprint,** so changing one of their models is a new version too.
