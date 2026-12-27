# pymonque

Typed documents, calls to run later, recurring calls and work piles on MongoDB, declared in one class.
No broker and no coordinator: the documents are the queue, and any number of processes share the database.

```bash
uv add https://github.com/PolarisWater/pymonque.git
```

Python ≥ 3.13, pydantic ≥ 2.13, pymongo ≥ 4.17.

## Example

```python
# app.py
from pydantic import BaseModel
from pymonque import BaseApp, Document, collection, pile, task

class Email(BaseModel):
    to:      str
    subject: str

class Group(Document):
    name:  str
    color: str = "#FFFFFF"

class App(BaseApp):
    groups = collection(Group)              # documents of yours
    outbox = pile(Email, maxAttempts=3)     # items to be worked on

    @task(timeout=600)
    def cleanLogs(self, days: int): ...

    @task
    def sendNext(self):
        with self.outbox.work() as item:
            if item is None:
                return                      # nothing is waiting
            if rateLimited():
                item.release(delay=60)      # put it back
                return
            send(item.data.to, item.data.subject)
        # the end of the block: done; an error: failed
```

```python
# main.py
from pymongo import MongoClient
from app import App

app = App(MongoClient()["my_app"])          # in any process: it writes nothing but indexes

group = app.groups.create(name="beta")
group.color = "#FF0000"
group.save()

app.outbox.add(to="user@example.com", subject="Welcome")
app.task.schedule(App.cleanLogs(days=30))   # once, now
app.scheduler.ensure(                       # every day, however often this line runs
    "clean logs", App.cleanLogs(days=30), app.distribution("constant", dailyFrequency=1),
)

app.run(taskWorkers=4, schedulerWorkers=1)  # a worker process, until Ctrl+C
```

## The ideas

- **A call is data.** `App.cleanLogs(days=30)` is a call to store, `app.cleanLogs(days=30)` runs it. It is
  checked against the signature when it is scheduled, and again when it runs.
- **A task runs at most once.** If it raises, or its worker dies, it has `failed` and is not run again:
  it may have done half its work.
- **Work that has to happen goes on a pile.** An item whose worker died is claimed again while it has
  tries left.
- **A claim is a lease,** renewed while the work runs. That of a dead process runs out by itself, and
  whoever lost a claim writes nothing.
- **A beat of a scheduler is one task,** however many processes work the schedulers. Its intervals are
  drawn from a distribution, so they can be random.
- **One version at a time.** Workers refuse to start beside a live process whose tasks, models or
  settings differ. Stop the old ones first.

[Reference](docs/reference.md) · [Upgrading from 3.1](docs/reference.md#upgrading-from-31) ·
[Design notes](docs/design-notes.md)

## Tests

```bash
uv run pytest                   # in memory, with mongomock
scripts/test-mongo.sh           # against a real MongoDB, in Docker
uv run --with mypy pytest       # with the check of what a type checker sees
```
