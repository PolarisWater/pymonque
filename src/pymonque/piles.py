"""Piles: items that must be worked even if a process dies holding one."""

import traceback
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import timedelta
from typing import Any

from pymongo import IndexModel

from .claims import Queue, Record
from .documents import Where, utc_now


class Item[P](Record):
    """Something to be worked on, waiting on a pile."""

    data:       P
    attempts:   int = 0         # claims so far; a release gives its one back

    def done(self, result: Any = None) -> bool:
        """It was worked. False if the claim no longer holds it, and then nothing is written; the same goes
        for fail() and release()."""

        return self._part._finish(self, "done", result)

    def fail(self, error: str | None = None) -> bool:
        """It cannot be worked. It is not claimed again."""

        return self._part._finish(self, "failed", error=error)

    def release(self, delay: float = 0) -> bool:
        """It was not worked: put it back where it was, or to be claimed after `delay` seconds. Its try is
        given back."""

        return self._part._write(self, {
            "status": "pending",
            "claimedAt": None,
            "leaseUntil": utc_now() + timedelta(seconds=delay) if delay else self.createdAt,
            "attempts": self.attempts - 1,
        })


class pile[P = dict[str, Any]](Queue[Item[P]]):
    """Items waiting to be worked, each claimed by one worker at a time.

        outbox = pile(Email, maxAttempts=3)     # items carry an Email
        scraps = pile()                         # or any dict

    A claim uses up a try. If the process dies, the lease runs out and the item is claimed again while it
    has tries left. By default there is one, since nobody knows how far the first one got.
    """

    _claimable = ["pending", "running"]         # running, that is, with a lease that ran out
    _counted = {"$inc": {"attempts": 1}}

    def __init__(
            self,
            model:          type[P] | None = None,
            collection:     str | None = None,
            *,
            maxAttempts:    int = 1,
            extraIndexes:   Sequence[IndexModel] = ()
        ):

        if maxAttempts < 1:
            raise ValueError(f"an item needs at least one try, not {maxAttempts!r}")

        super().__init__(Item[model or dict[str, Any]], collection, extraIndexes)       # type: ignore
        self.maxAttempts = maxAttempts
        self._spent = {"attempts": {"$gte": maxAttempts}}

    def _defaultName(self) -> str:
        return f"pymonque_pile_{self.name}"

    # --- filling it ---

    def add(self, data: P | Mapping[str, Any] | None = None, **fields: Any) -> Item[P]:
        """Add an item, its data given as a model, a dict, or keyword arguments."""

        if data is not None and fields:
            raise TypeError("give the data of an item or its fields, not both")

        item = self._load({"data": fields if data is None else data})
        self.collection.insert_one(item.model_dump())

        return item

    def addMany(self, data: Iterable[P | Mapping[str, Any]]) -> list[Item[P]]:
        items = [self._load({"data": each}) for each in data]

        if items:
            self.collection.insert_many([item.model_dump() for item in items])

        return items

    def update(self, uid: str, data: P | Mapping[str, Any]) -> Item[P] | None:
        """Replace the data of an item. None if there is no such item."""

        return self._change({"uid": uid}, {"$set": self._load({"data": data}).model_dump(include={"data"})})

    # --- working on it ---

    def claim(self, where: Where | None = None) -> Item[P] | None:
        """Take the item that has waited longest, or None. Its lease is not renewed: finish it before that
        runs out, or use work()."""

        return self._claim(where)

    @contextmanager
    def work(self, where: Where | None = None) -> Iterator[Item[P] | None]:
        """Claim an item and hold it for as long as the block runs. None if there is none.

            with app.outbox.work() as item:
                if item is None:
                    return
                if rateLimited():
                    item.release(delay=60)
                    return
                send(item.data)

        At the end of the block the item is done, unless you said otherwise; if it raises, the item has
        failed, and the error goes on. Ctrl+C, or closing a generator that the block is in, is as if the
        process had died.
        """

        item = self._claim(where)

        if item is None:
            yield None
            return

        with self._holding(item):
            try:
                yield item
            except (KeyboardInterrupt, GeneratorExit):
                raise
            except BaseException:
                if item.status == "running":
                    item.fail(traceback.format_exc())

                raise

            if item.status == "running":
                item.done()
