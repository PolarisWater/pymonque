"""Documents: typed models stored in MongoDB, and the parts of an app that store them."""

import copy
import uuid
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Annotated, Any, Self

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, PrivateAttr
from pymongo import IndexModel, ReadPreference, ReturnDocument, WriteConcern
from pymongo.collection import Collection

if TYPE_CHECKING:
    from .app import BaseApp


type Where = Mapping[str, Any]      # a MongoDB filter


def newUid() -> str:
    return str(uuid.uuid4())


def _asStored(moment: datetime) -> datetime:
    """A moment as MongoDB hands it back: naive UTC, in milliseconds. One that is naive already is UTC."""

    utc = moment.astimezone(UTC).replace(tzinfo=None) if moment.tzinfo else moment

    return utc.replace(microsecond=utc.microsecond // 1000 * 1000)


def utc_now() -> datetime:
    return _asStored(datetime.now(UTC))


UtcDatetime = Annotated[datetime, AfterValidator(_asStored)]


class Stored(BaseModel):
    """What every stored model has: a uid, its aliases as the names in the database, and the part of the
    app it came from."""

    model_config = ConfigDict(serialize_by_alias=True, validate_by_name=True, validate_by_alias=True)

    uid: str = Field(default_factory=newUid)

    _part: Any = PrivateAttr(default=None)


class Document(Stored):
    """A model of your own, stored in a collection. One that is stored can save and delete itself."""

    def _stored(self) -> "collection[Self]":
        if self._part is None:
            raise RuntimeError(f"this {type(self).__name__} is in no collection yet; insert() it first")

        return self._part

    def save(self) -> Self:
        return self._stored().save(self)

    def delete(self) -> bool:
        part = self._stored()

        return part.delete(getattr(self, part.key))


class Part[M: Stored]:
    """One part of an app: a MongoDB collection and the model of what is in it.

    Declared as an attribute of the app class, it only holds its settings; each app works with a copy
    bound to its database.
    """

    key: str = "uid"            # the field documents are stored under
    name: str = ""              # the attribute it was declared as

    # a claim that only the primary knows of is lost if it fails over, and two workers then hold the same work
    _options: Mapping[str, Any] = {"write_concern": WriteConcern("majority"), "read_preference": ReadPreference.PRIMARY}

    app: "BaseApp"              # these two once bound
    collection: Collection[dict[str, Any]]

    def __init__(self, model: type[M], collection: str | None = None, indexes: Sequence[IndexModel] = ()):
        self.model = model
        self.collectionName = collection
        self.indexes = indexes

    def __set_name__(self, owner: type, name: str):
        self.name = name

    def __deepcopy__(self, memo: Any) -> Self:
        return self             # a deep copy of a document must not copy the database it came from

    def _defaultName(self) -> str:
        return self.name

    def _bind(self, app: "BaseApp") -> Self:
        bound = copy.copy(self)
        bound.app = app
        bound.collection = app.db[self.collectionName or self._defaultName()].with_options(**self._options)

        for index in (IndexModel(self._storedAs(self.key), unique=True), *self.indexes):
            options = dict(index.document)
            bound.collection.create_index(list(options.pop("key").items()), **options)

        return bound

    def _storedAs(self, name: str) -> str:
        """The name a field has in the database, which an alias changes."""

        field = self.model.model_fields.get(name)

        return field.serialization_alias or name if field else name

    def _load(self, raw: Mapping[str, Any]) -> M:
        document = {name: value for name, value in raw.items() if name != "_id"}

        return self._own(self.model.model_validate(document, by_alias=True, by_name=True))

    def _own(self, document: M) -> M:
        document._part = self

        return document

    def _change(self, where: Where, change: Mapping[str, Any], upsert: bool = False) -> M | None:
        """Change one document in one step, and return it as it is after that."""

        raw = self.collection.find_one_and_update(where, change, upsert=upsert, return_document=ReturnDocument.AFTER)

        return self._load(raw) if raw else None

    def get(self, key: Any) -> M | None:
        return self.findOne({self._storedAs(self.key): key})

    def findOne(self, where: Where | None = None) -> M | None:
        raw = self.collection.find_one(dict(where or {}))

        return self._load(raw) if raw else None

    def find(self, where: Where | None = None, sort: Sequence[tuple[str, int]] | None = None, limit: int | None = None) -> list[M]:
        found = self.collection.find(dict(where or {}), sort=list(sort) if sort else None, limit=limit or 0)

        return [self._load(raw) for raw in found]

    def count(self, where: Where | None = None) -> int:
        return self.collection.count_documents(dict(where or {}))

    def delete(self, key: Any) -> bool:
        return self.deleteMany({self._storedAs(self.key): key}) > 0

    def deleteMany(self, where: Where) -> int:
        return self.collection.delete_many(dict(where)).deleted_count


class collection[M: Document](Part[M]):
    """A typed collection of your own documents.

        groups   = collection(Group)                        # the "groups" collection
        accounts = collection(Account, key="accountId")     # stored under a field of your own
        legacy   = collection(Group, "old_groups")          # a collection of another name
    """

    _options = {}       # yours are read and written the way your database is set up

    def __init__(self, model: type[M], collection: str | None = None, *, key: str = "uid", extraIndexes: Sequence[IndexModel] = ()):
        if key not in model.model_fields:
            raise ValueError(f"{model.__name__} has no field {key} to be stored under")

        super().__init__(model, collection, extraIndexes)
        self.key = key

    def build(self, **fields: Any) -> M:
        """A document that is not stored until it is saved."""

        return self._own(self.model(**fields))

    def create(self, **fields: Any) -> M:
        return self.insert(self.model(**fields))

    def insert(self, document: M) -> M:
        self.collection.insert_one(document.model_dump())

        return self._own(document)

    def insertMany(self, documents: Iterable[M]) -> list[M]:
        documents = list(documents)

        if documents:
            self.collection.insert_many([document.model_dump() for document in documents])

        return [self._own(document) for document in documents]

    def save(self, document: M) -> M:
        """Store the whole document as it is, over the one stored under its key if there is one. To change
        the key itself, update() it."""

        self.collection.replace_one({self._storedAs(self.key): getattr(document, self.key)}, document.model_dump(), upsert=True)

        return self._own(document)

    def update(self, key: Any, /, **fields: Any) -> M | None:
        """Change fields of a stored document and return it, or None if there is none. The document is
        checked as a whole with the new values, and only those are written."""

        where = {self._storedAs(self.key): key}
        given = {self._storedAs(name): value for name, value in fields.items()}
        raw = self.collection.find_one(where)

        if raw is None or not given:
            return self._load(raw) if raw else None

        checked = self._load({**raw, **given}).model_dump()
        unknown = given.keys() - checked.keys()

        if unknown:
            raise TypeError(f"{self.model.__name__} has no field {', '.join(sorted(unknown))}")

        return self._change(where, {"$set": {name: checked[name] for name in given}})
