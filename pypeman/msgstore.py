"""Message store interface specification and shipped implementations.

Every instantiated channel (:class:`pypeman.BaseChannel`) may be
associated a message store :class:`MessageStore`.

A message store provides the ability to store and restore
a :class:`pypeman.Message` as well as a store-related meta (distinct
from the message's meta). Once a message is stored, it can be referred
to through a specific id (also distinct from the message's UUID).

Stores should not be created directly; the factory pattern should be
used instead. In a pypeman project is usually a unique message store
factory. The following ones are provided, differing only by there
backing storage:
    * :class:`NullMessageStoreFactory`,
    * :class:`MemoryMessageStoreFactory`,
    * :class:`FileMessageStoreFactory`,
    * :class:`DatabaseMessageStoreFactory`.

At channel level, a store is associated at creation by handing it the
factory. Every new message passing through the channel's
:meth:`BaseChannel.handle` method will be stored (ie. some time before
calling any node's :meth:`BaseNode.process`).

The message store is also involved in the :attr:`BaseNode.store_meta`
mechanism (store declared meta of passing-by messages after processing).

A channel associated with a message store will enable replaying
a message through :meth:`BaseChannel.replay`. The
:class:`pypeman.plugins.remoteadmin.RemoteAdminPlugin` plugin provides
a more hands-on access to it on a running pypeman project.

Messages do not stay for ever when the factory is given a purge policy
(see :class:`MessageStoreFactory`): :meth:`MessageStore.purge` deletes
the old ones, and may keep a few of their store-related meta in the
journal of the store (:class:`StoreJournal`). The `purge` command,
:class:`pypeman.plugins.purge.PurgePlugin`, does it for a whole project.
What the journal kept is still found by :meth:`MessageStore.search`,
when asked to (`journal`).
"""

from __future__ import annotations

import asyncio
import gzip
import json
import logging
import os
import re
import shutil
import time
from abc import ABC
from abc import abstractmethod
from copy import deepcopy
from datetime import date
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from pathlib import PurePath
from sqlite3 import IntegrityError
from sqlite3 import OperationalError
from typing import Any
from typing import Callable
from typing import Literal
from typing import TypedDict

import aiosqlite
from dateutil import parser as dateutilparser
from dateutil.relativedelta import relativedelta

from pypeman.exceptions import MessagePurged
from pypeman.exceptions import PypemanConfigError
from pypeman.message import DATE_FORMAT as MESSAGE_DATE_FORMAT
from pypeman.message import Message


logger = logging.getLogger(__name__)


class MessageStoreFactory(ABC):
    """A :class:`MessageStoreFactory` instance can generate related
    :class:`MessageStore` instances for a specific `store_id`. The
    later in turn is needed to store :class:`Message`s.

    Note for implementing classes: the constructor is expected to do
    precisely nothing, that is no new dir/file on fs or table in db...

    The factory also holds the purge policy of its stores, which
    :meth:`MessageStore.purge` follows. A policy is a dict with any of:
        * `keep_messages`: how long a message stays in the store;
            a store without it is never purged;
        * `journal_keys`: names of the store-related meta that the
            journal of the store keeps, as stored, of a purged message;
        * `journal_presence_keys`: names of the ones the journal only
            tells the presence of, never the value (it goes over
            `journal_keys` for a name that is in both);
        * `keep_journal`: how long a line stays in the journal;
            without it the journal is never expired.
    Both durations are a :class:`datetime.timedelta` or a
    :class:`dateutil.relativedelta.relativedelta`, and are not
    negative. A store is journaled when its policy has any journal key.

    :param journal_path: (optional) Directory of the journals, see
        :class:`StoreJournal`. Journal keys cannot go without it.
    :param purge: (optional) Policy of every store.
    :param purge_by_store: (optional) Policy of specific stores, by
        `store_id`; the keys such a policy does not have are taken
        from `purge`.
    :raise PypemanConfigError: A policy that cannot be followed.

    :abstract:
    """

    PURGE_POLICY_KEYS = ("keep_messages", "keep_journal", "journal_keys", "journal_presence_keys")

    def __init__(
        self,
        *,
        journal_path: str | PurePath | None = None,
        purge: dict[str, Any] | None = None,
        purge_by_store: dict[str, dict[str, Any]] | None = None,
    ):
        self._stores: dict[str, MessageStore] = {}
        # sanity check
        if journal_path is not None and not isinstance(journal_path, (str, PurePath)):
            raise PypemanConfigError("journal_path must be a path")  # pragma: no cover
        self.journal_path = None if journal_path is None else Path(journal_path)
        self._purge = dict(purge or {})
        self._purge_by_store = {
            store_id: dict(policy) for store_id, policy in (purge_by_store or {}).items()
        }

        # a typo fails here, at startup, and not when the purge runs
        self._check_purge_policy("purge", self._purge)
        for store_id in self._purge_by_store:
            self._check_purge_policy(f"purge_by_store[{store_id!r}]", self.purge_policy(store_id))

    def _check_purge_policy(self, name: str, policy: dict[str, Any]):
        """Refuse a purge policy that :meth:`MessageStore.purge` could
        not follow.

        :param name: What the error calls the policy.
        :param policy: Policy of a store, see :meth:`purge_policy`.
        :raise PypemanConfigError: Telling what is wrong.
        """
        for key in policy:
            if key not in self.PURGE_POLICY_KEYS:
                known = ", ".join(self.PURGE_POLICY_KEYS)
                raise PypemanConfigError(f"{name}: unknown purge policy key {key!r} (known: {known})")

        for key in ("keep_messages", "keep_journal"):
            if key not in policy:
                continue
            value = policy[key]
            if not isinstance(value, (timedelta, relativedelta)):
                raise PypemanConfigError(
                    f"{name}: {key} must be a timedelta or a relativedelta, not {value!r}"
                )
            # the singular arguments of a relativedelta set a field of the date where the plural
            # ones shift it: `now - relativedelta(day=60)` is the end of this month, not 60 days ago
            fields = ("year", "month", "day", "weekday", "hour", "minute", "second", "microsecond")
            if isinstance(value, relativedelta) and any(getattr(value, it) is not None for it in fields):
                raise PypemanConfigError(
                    f"{name}: {key} must be a duration, as relativedelta(days=60); {value!r} sets a date"
                )
            # one that goes forward makes everything too old, what is yet to come included
            now = datetime.now()
            if now < now - value:
                raise PypemanConfigError(f"{name}: {key} must not be negative, {value!r} is")

        for key in ("journal_keys", "journal_presence_keys"):
            if key not in policy:
                continue
            value = policy[key]
            # (a lone str would be taken for the names of its letters)
            is_list = isinstance(value, (list, tuple, set, frozenset))
            if not is_list or not all(isinstance(it, str) for it in value):
                raise PypemanConfigError(f"{name}: {key} must be a list of meta names, not {value!r}")

        if self.journal_path is None and (policy.get("journal_keys") or policy.get("journal_presence_keys")):
            raise PypemanConfigError(f"{name}: journal keys need a journal_path")

    @abstractmethod
    def _new_store(self, store_id: str) -> MessageStore:
        """(implementation) Create a new store refered to as `store_id`.

        Note for implementing classes: this function doesn't perform
        any heavy work (not async), instead the returned store's
        :meth:`MessageStore.start` does.

        :param store_id: Identifier of the corresponding message store.
        :return: New :class:`MessageStore` instance.
        """

    @abstractmethod
    async def _delete_store(self, store: MessageStore):
        """(implementation) Wipe out the store.

        Note to implementing classes: the store might not have been
        started :meth:`MessageStore.start`, and there is no logic
        calling :meth:`delete` on all the stored messages.

        :param store: Store instanciated by this very class.
        """

    def get_store(self, store_id: str) -> MessageStore:
        """Return a store corresponding to the given `store_id`.

        :param store_id: Identifier of the corresponding message store.
        :return: New or existing :class:`MessageStore` instance.
        """
        existing = self._stores.get(store_id)
        if existing:
            return existing
        store = self._stores[store_id] = self._new_store(store_id)
        # private usage in friend class
        store._purge_policy = self.purge_policy(store_id)
        if self.journal_path is not None:
            store.journal = StoreJournal(self.journal_path / store_id)
        return store

    def list_store(self) -> list[str]:
        """List of instanciated stores' `store_id`.

        Remark: this only lists stores instanciated _during this run_
        of the pypeman project; if other stores where once created but
        are not currently used, they will not appear. For these see
        :meth:`list_stores_on_disk`.

        :return: List.
        """
        return list(self._stores.keys())

    @abstractmethod
    async def list_stores_on_disk(self) -> list[str]:
        """List the `store_id` of every store the backing storage
        holds: the ones created by any run of the pypeman project, be
        they instanciated during this run or not.

        Note for implementing classes: nothing is created, the backing
        storage itself may not exist yet.

        :return: Sorted list.
        """

    def purge_policy(self, store_id: str) -> dict[str, Any]:
        """Purge policy of a store: the one given for it, completed
        with the default one (see the class for what it is made of).

        :param store_id: Identifier of the store, instanciated or not.
        :return: Policy dict; empty when there is nothing to follow.
        """
        return {**self._purge, **self._purge_by_store.get(store_id, {})}

    async def list_orphan_journals(self) -> list[str]:
        """List the `store_id` of the journals that nothing accounts
        for anymore: no store in the backing storage, no policy given
        for it in `purge_by_store`.

        No purge gets to such a journal, so it is never expired: how
        long it had to be kept is not known. It is up to the caller to
        report these.

        :return: Sorted list.
        """
        if self.journal_path is None or not self.journal_path.is_dir():
            return []
        stores = await self.list_stores_on_disk()
        return sorted(
            child.name
            for child in self.journal_path.iterdir()
            if child.is_dir() and child.name not in stores and child.name not in self._purge_by_store
        )

    async def delete_orphan_journals(self, store_ids: list[str], dry_run: bool) -> dict[str, list[str]]:
        """Delete, among the journals that :meth:`list_orphan_journals`
        gives, the ones that are named. No other journal is touched,
        whatever is named.

        !CAUTION! this cannot be undone.

        :param store_ids: The `store_id` of the journals to delete.
        :param dry_run: When true nothing is deleted.
        :return: The journals deleted (or that would be), by
            `store_id`, each with its months as
            :meth:`StoreJournal.delete` gives them.
        """
        return {
            store_id: StoreJournal(self.journal_path / store_id).delete(dry_run)
            for store_id in await self.list_orphan_journals()
            if store_id in store_ids
        }

    async def delete_store(self, store_id: str):
        """Delete the whole store and everything associated with it,
        its journal aside (see :meth:`StoreJournal.delete`).

        Meant for testing, and for the `purge` command when it is told
        to delete the stores that no channel uses.
        !CAUTION! this cannot be undone.

        This is a method on the factory and not on the store for book
        keeping reasons.

        :raise KeyError: When the `store_id` does not exist.
        """
        existing = self._stores.pop(store_id)
        logger.debug("deleting store %s (%r))", store_id, existing)
        await self._delete_store(existing)
        # private usage in friend class
        existing._cached_total = 0

    async def _delete_everything(self):
        """Used in testing; meant to be overridden traditionally ie with
        an `await super()._delete_everything()`. Each factory must
        cleanly remove everything ensuring that a new store factory
        created with the exact same argument (regardless of interpreter
        restart) will be exactly from scratch. You surely don't need to
        use this method.
        """
        for store_id in self.list_store():
            store = self.get_store(store_id)
            if store._active:
                await store.stop()
            await self.delete_store(store_id)


class MessageStore(ABC):
    """A :class:`MessageStore` keep an history of processed messages.

    Stored messages are associated a unique `id`. The storage mechanism
    is implementation defined but enables retrieving the object
    :class:`Message` as it was stored.

    `id`s *must* be considered opaque types. They are guaranteed to be
    :class:`str` for ease of manipulation, but content *should not*
    be interpreted.

    Alongside each message is a store-related meta dict. (It is not
    related to the message's actual meta dict.)

    It provides the following main methods:
        * :meth:`start`
        * :meth:`store`
        * :meth:`delete`
        * :meth:`total`
        * :meth:`get`
        * :meth:`search`
        * :meth:`purge`

    A valid deriving class must at least provide implementation for:
        * :meth:`_store`
        * :meth:`_delete`
        * :meth:`_total`
        * :meth:`_get_message`
        * :meth:`_get_storemeta`
        * :meth:`_set_storemeta`
        * :meth:`_span_select`
        * :meth:`_span_days`
        * :meth:`_id_timestamp`

    It may also override:
        * :meth:`_start` -- default is no-op
        * :meth:`_stop` -- default is no-op
        * :meth:`_clean_day` -- default is no-op
        * :meth:`_clean_before` -- default is no-op
        * :meth:`_day_select` -- default is :meth:`_span_select`
        * :meth:`get_many` -- default might be inefficient

    :abstract:
    """

    class StoredEntry_(TypedDict):
        """Data format used when retrieving messages."""

        id: str  # store-dependant id, different from message.uuid
        meta: dict[str, Any]  # store-related meta, different from message.meta
        # TODO: ideally this `Any` would be replaced with `list[str]` with explicit checks at access points
        message: Message
        state: Message.State_  # TODO: remove in favor of _['meta']['state']
        purged: bool  # whether only the journal line of the message is left (see `journal` of :meth:`search`)

    class PurgeReport_(TypedDict):
        """What :meth:`purge` did (with `dry_run`: what it would do)."""

        before: date | None  # first day that is kept; None when nothing tells to purge the store
        purged: dict[date, int]  # the days purged, each with the number of messages deleted
        journaled: bool  # whether the purged messages have a line in the journal
        journal_expired: list[str]  # the months the journal lost, as '<year>/<month>'
        journal_deleted: list[str] | None  # the months of the journal that `force` deleted; None without that
        errors: list[str]  # what went wrong: a message that was kept, a store that was not purged

    def __init__(self):
        self._active = False
        # both come from the factory (so a store built without one is never purged)
        self._purge_policy: dict[str, Any] = {}
        # where `purge` keeps what the policy tells of the messages it deletes;
        # None when the factory has no `journal_path`
        self.journal: StoreJournal | None = None

    def __str__(self):
        """Short store identity for logs; subclasses add what they are backed by."""
        return "<%s>" % type(self).__name__

    async def _start(self):
        """(implementation) Called at startup to initialize the store.

        This method is not marked as abstract and thus not required.
        """

    async def _stop(self):
        """(implementation) Called at teardown to finalize the store.

        This method is not marked as abstract and thus not required.
        """

    async def _clean_day(self, day: date):
        """(implementation) Called by :meth:`purge` once every message
        of a day is deleted, to drop what the store may still hold for
        that day.

        This method is not marked as abstract and thus not required.

        :param day: A day :meth:`_span_days` gave.
        """

    async def _clean_before(self, before: date):
        """(implementation) Called by :meth:`purge` once the messages
        are deleted, to drop what the store may still hold for the
        days before `before` that have no message: the ones
        :meth:`_clean_day` was never called for (a purge that died,
        messages deleted one by one).

        This method is not marked as abstract and thus not required.

        :param before: First day that is kept.
        """

    @abstractmethod
    async def _store(self, msg: Message, ini_meta: dict[str, Any]) -> str:
        """(implementation) Store a message.

        Implementation must ensure that all operations with an id
        obtained this way are valid until a matching :meth:`_delete`.

        An exact same message (same uuid) should not be stored twice;
        the implementation may raise an error if it detects such.

        :param msg: Message to be stored.
        :param ini_meta: Store-related initial meta.
        :return: Store-dependant id.
        :raise ValueError: When a double-store (same uuid) is detected.
        """

    @abstractmethod
    async def _delete(self, id: str):
        """(implementation) Delete a stored message.

        After this operation, the id must be considered invalid.
        The implementation is free to reuse ids.

        :param id: Store-dependant id.
        :raise LookupError: When the id does not name a stored message.
        """

    @abstractmethod
    async def _total(self) -> int:
        """(implementation) Compute, without caching, the number of
        messages stored at this time.

        :return: Total Stored message count.
        """

    @abstractmethod
    async def _get_message(self, id: str) -> Message:
        """(implementation) Retrieve a stored message.

        :param id: Store-dependant id.
        :return: Message as it was stored.
        :raise LookupError: When the id does not name a stored message.
        """

    @abstractmethod
    async def _get_storemeta(self, id: str) -> dict[str, Any]:
        """(implementation) Retrieve the store-related meta.

        Note to implementing classes: this operation is considered
        cheaper than :meth:`_get_message`.

        :param id: Store-dependant id.
        :return: Store-related meta dict.
        :raise LookupError: When the id does not name a stored message.
        """

    @abstractmethod
    async def _set_storemeta(self, id: str, meta: dict[str, Any]):
        """(implementation) Replace the store-related meta.

        :param id: Store-dependant id.
        :return: Message as it was stored.
        :raise LookupError: When the id does not name a stored message.
        """

    @abstractmethod
    async def _span_select(self, start_dt: datetime | None, end_dt: datetime | None) -> list[str]:
        """(implementation) Gather the ids for messages that fall
        within the given time frame.

        These must be sorted by (increasing) timestamps.

        Note for implementing classes: `start_dt < end_dt` is
        verified, as well as `self.total() != 0`. However either or
        both datetimes given may be completely out of the range of
        stored entries.

        :param start_dt: (optional) Inclusive lower bound, or None.
        :param end_dt: (optional) Exclusive upper bound, or None.
        """

    @abstractmethod
    async def _span_days(self, start_dt: datetime | None, end_dt: datetime | None) -> list[date]:
        """(implementation) Gather the days of the messages that fall
        within the given time frame. The day of a message is the date
        of its timestamp.

        These must be sorted (increasing), each one given once.

        :meth:`search` walks these days, asking :meth:`_day_select`
        for one day at a time (midnight to midnight) until it has
        enough. So a day given here that has no message within the
        time frame is harmless, while the messages of a day left out
        are never found.

        Note for implementing classes: `start_dt < end_dt` is
        verified, as well as `self.total() != 0`. This operation is
        considered cheaper than :meth:`_span_select`.

        :param start_dt: (optional) Inclusive lower bound, or None.
        :param end_dt: (optional) Exclusive upper bound, or None.
        """

    async def _day_select(self, day: date, start_dt: datetime | None, end_dt: datetime | None) -> list[str]:
        """(implementation) Gather the ids for the messages of one day
        that fall within the given time frame, sorted as with
        :meth:`_span_select`.

        :meth:`search` and :meth:`purge` walk the days that
        :meth:`_span_days` gave with it. The time frame they give
        holds nothing of another day: it goes from the midnight the
        day begins with to the next one, or from/to the bound that
        :meth:`_span_days` was given when the day is the first/last
        one (the bound is handed over as it was, None included).

        This method is not marked as abstract and thus not required:
        with such a time frame, :meth:`_span_select` gives the same.
        It is for a store whose :meth:`_span_select` first checks the
        time frame against what it knows of its messages: here the
        day was already told to have some.

        :param day: A day :meth:`_span_days` gave.
        :param start_dt: (optional) Inclusive lower bound, or None.
        :param end_dt: (optional) Exclusive upper bound, or None.
        """
        return await self._span_select(start_dt, end_dt)

    @abstractmethod
    async def _id_timestamp(self, id: str) -> datetime:
        """(implementation) Retrieve the timestamp of a message from
        its id.

        Note to implementing classes: when the id itself holds the
        timestamp, there is no need to check that a message is stored
        under it.

        :param id: Store-dependant id.
        :return: Timestamp of the message.
        :raise LookupError: When the timestamp cannot be told: the id
            does not hold it and does not name a stored message.
        """

    async def start(self):
        """Called at startup to initialize the store."""
        await self._start()
        self._active = True
        self._cached_total = await self._total()
        logger.debug("store started successfully %s: %s message(s)", self, self._cached_total)

    async def stop(self):
        """Called at teardown to finalize the store."""
        await self._stop()
        self._active = False
        logger.debug("store stopped %s", self)

    async def store(self, msg: Message) -> str:
        """Store a message in the store.

        Its state is right away initialized to :obj:`Message.PENDING`.

        An exact same message (same uuid) should not be stored twice.

        :param msg: Message to store.
        :return: Id for this specific message.
        :raise ValueError: When a double-store (same uuid) is detected.
        """
        id = await self._store(msg, {"state": Message.PENDING})
        self._cached_total += 1
        return id

    async def delete(self, id: str):
        """Delete a message in the store corresponding to the given id.

        Useful for tests and (maybe in the future) for cleanup.
        !CAUTION! this cannot be undone.

        :param id: Store-dependant id.
        :return: Same as :meth:`get`. This will be removed.
        :raise LookupError: When the id does not name a stored message.
        """
        # TODO: don't, unnecessary
        entry = await self.get(id)
        logger.debug("deleting message %s %r", id, self)
        await self._delete(id)
        self._cached_total -= 1
        return entry

    # TODO: this is not async anymore, marking it non-async shows it is a cheap operation
    async def total(self) -> int:
        """Number of messages stored at this time.

        Marked async but will no longer be at some point.

        :return: Total Stored message count.
        """
        return self._cached_total

    async def get(self, id: str) -> StoredEntry_:
        """Retrieve a store entry.

        :param id: Store-dependant id.
        :return: Message store entry, with the message as it was
            stored and a store-related meta dict.
        :raise LookupError: When the id does not name a stored message.
            It is a :class:`pypeman.exceptions.MessagePurged` when the
            message was purged, if the journal has its line and the ids
            of the store hold the timestamp.
        """
        try:
            meta = await self._get_storemeta(id)
            message = await self._get_message(id)
        except LookupError:
            await self._raise_if_purged(id)
            raise
        return {
            "id": id,
            "meta": meta,
            "message": message,
            "state": meta["state"],  # TODO: phase out/remove
            "purged": False,
        }

    async def _raise_if_purged(self, id: str):
        """(internal) Called once an id was found to name no stored
        message: when the journal of the store has a line for that id,
        raise the error that tells the message was purged.

        This is only told by a store whose ids hold the timestamp (see
        :meth:`_id_timestamp`): the line is then in the file of a known
        day. For the other stores, every file of the journal would have
        to be read.

        :param id: Store-dependant id.
        :raise MessagePurged: When the message was purged.
        """
        if self.journal is None:
            return
        try:
            day = (await self._id_timestamp(id)).date()
        except LookupError:
            return
        if any(line["id"] == id for line in self.journal.read_day(day)):
            raise MessagePurged(f"message {id!r} was purged: only its journal line is left")

    async def get_many(self, ids: list[str]) -> list[StoredEntry_]:
        """Retrieve multiple store entries at once.

        Order is preserved.

        This method does not expect being used to retrieve a single
        entry; see :meth:`get` instead.

        Some implementation may override this method to be more
        efficient than repeatedly calling :meth:`get` in a loop.
        (Which is more or less what this default implementation does.)

        Note for implementing classes: `1 < len(ids)` is verified, as
        well as `self.total() != 0`.

        :param ids: Sequence of store-dependant id.
        :return: The sequence of store entries.
        :raise LookupError: When an id does not name a stored message.
        """
        return await asyncio.gather(*map(self.get, ids))

    async def get_message_metas(
        self,
        start_dt: datetime | None = None,
        end_dt: datetime | None = None,
    ) -> list[dict[str, Any]]:
        """Store-related metas of the messages within the given time frame.

        Much cheaper than :meth:`search` when only metas are needed: the
        messages themselves are never deserialized.

        A message whose store meta is missing or unreadable (a lost or
        crash-truncated sidecar file) is skipped with a warning: one bad
        entry must not make the whole span unqueryable.

        :param start_dt: (optional) Inclusive lower bound, or None.
        :param end_dt: (optional) Exclusive upper bound, or None.
        :return: Meta dicts, sorted by increasing message timestamp.
        :raise ValueError: When the bounds form an empty or backward span.
        """
        if start_dt is not None and end_dt is not None and not start_dt < end_dt:
            raise ValueError("start_dt must be strictly before end_dt")
        if 0 == await self.total():
            return []
        metas = []
        for id in await self._span_select(start_dt, end_dt):
            try:
                metas.append(await self._get_storemeta(id))
            except (LookupError, ValueError) as exc:
                logger.warning("skipping unreadable store meta of %r: %s", id, exc)
        return metas

    async def add_message_meta_infos(self, id: str, meta_info_name: str, info: Any):
        """Add a store-related meta info to a message.

        :param id: Store-dependant id.
        :param meta_info_name: Name of the meta info to create/update.
        :param info: Info value.
        :raise LookupError: When the id does not name a stored message.
        """
        await self.update_message_meta_infos(id, {meta_info_name: info})

    async def update_message_meta_infos(self, id: str, infos: dict[str, Any]):
        """Add several store-related meta infos to a message at once.

        Cheaper than repeated :meth:`add_message_meta_infos` calls: the
        stored meta dict is read and written back only once.

        :param id: Store-dependant id.
        :param infos: Meta infos to create/update.
        :raise LookupError: When the id does not name a stored message.
        """
        meta = await self._get_storemeta(id)
        meta.update(infos)
        await self._set_storemeta(id, meta)

    async def get_message_meta_infos(self, id: str, meta_info_name: str | None = None) -> Any | None:
        """Get a store-related meta info for a message.

        :param id: Store-dependant id.
        :param meta_info_name: (optional) Name of the meta info to
            retrieve. If `None`, the whole dict is returned.
        :raise LookupError: When the id does not name a stored message.
        """
        meta = await self._get_storemeta(id)
        return meta if meta_info_name is None else meta.get(meta_info_name)

    async def get_message_state(self, id: str) -> Message.State_:
        """Get a message's state. Shorthand for
        :meth:`get_message_meta_infos` with `"state"`

        :param id: Store-dependant id.
        :raise LookupError: When the id does not name a stored message.
        """
        return await self.get_message_meta_infos(id, "state")

    async def change_message_state(self, id: str, new_state: Message.State_):
        """Change a message's state. Shorthand for
        :meth:`add_message_meta_infos` with `"state"`

        :param id: Store-dependant id.
        :param new_state: ye.
        :raise LookupError: When the id does not name a stored message.
        """
        await self.add_message_meta_infos(id, "state", new_state)

    async def add_sub_message_state(self, id: str, sub_id: str, state: str):
        """
        Add a state to the meta 'submessages_state_history" of a message
        submessages_state_history meta is a list of dicts of this form:
        {
            "sub_id": <sub_id>,
            "state": <state>,
            "timestamp": <time.time()>
        }

        :param id: Message specific store id.
        :param sub_id: The sub message's id (could be the same as the id).
        :param state: Target state.
        """
        try:
            submessages_state_history = await self.get_message_meta_infos(id, "submessages_state_history")
            if submessages_state_history is None:
                submessages_state_history = []
        except KeyError:
            submessages_state_history = []
        submessages_state_history.append(
            {
                "sub_id": sub_id,
                "state": state,
                "timestamp": time.time(),
            }
        )
        await self.add_message_meta_infos(id, "submessages_state_history", submessages_state_history)

    async def set_state_to_worst_sub_state(self, id: str):
        """
        Change the `id` message state to the worst state stored in submessages_state_history

        :param id: Message specific store id.
        """
        try:
            submessages_state_history = await self.get_message_meta_infos(id, "submessages_state_history")
        except LookupError:
            submessages_state_history = []
        if not submessages_state_history:
            raise IndexError("No sub message state stored, cannot choose the worst")
        worst_state = submessages_state_history[0]["state"]
        for submsg_info in submessages_state_history:
            state = submsg_info["state"]
            if Message.STATES_PRIORITY.index(worst_state) < Message.STATES_PRIORITY.index(state):
                worst_state = state
        await self.change_message_state(id, worst_state)

    async def get_preview_str(self, id: str) -> Message:
        """A deprecated weirdness which absolutely does not return str.

        Retrieve a message by id, then craft a fake message with
        for payload the first 1000 characters of a textual
        representation of the actual message's payload.

        TODO: remove it, or rework it; it should return a str.

        :param id: Store-dependant id.
        :raise LookupError: When the id does not name a stored message.
        :return: go figure.
        """
        msg = await self.get_msg_content(id)
        try:
            msg.payload = str(msg.payload)[:1000]
        # rational for the pragma: this code was ported over 1:1 from ol' msgstore;
        # in python no object throws on `str()` unless done intentionally in `__str__`,
        # which nobody does or should even think about doing (keep in mind that
        # `__repr__` could too.. so does literally anything actually)
        except Exception:  # pragma: no cover
            msg.payload = repr(msg.payload)[:1000]
        return msg

    async def get_msg_content(self, id: str) -> Message:
        """Deprecated shorthand for :meth:`get` + `result['message']`.

        TODO: remove it.

        :param id: Store-dependant id.
        :raise LookupError: When the id does not name a stored message
            (as :meth:`get`, it tells when the message was purged).
        :return: go figure.
        """
        try:
            return await self._get_message(id)
        except LookupError:
            await self._raise_if_purged(id)
            raise

    async def get_payload_str(self, id: str) -> str:
        """Shorthand to get a representation of the message's payload.

        Essentially equivalent to using :func:`str` with the
        `['message'].payload` obtained with :meth:`get`.

        :param id: Store-dependant id.
        :raise LookupError: When the id does not name a stored message.
        :return: Textual representation of the payload.
        """
        return str((await self._get_message(id)).payload)

    async def is_regex_in_msg(self, id: str, rtext: str | re.Pattern[str]):
        """Shorthand pattern check `rtext` in :meth:`get_payload_str`.

        :param id: Store-dependant id.
        :param rtext: String or regular expression.
        :return: True if it matches False otherwise.
        """
        return re.search(rtext, await self.get_payload_str(id)) is not None

    async def is_txt_in_msg(self, id: str, text: str):
        """Shorthand to check if `text` is in :meth:`get_payload_str`.

        :param id: Store-dependant id.
        :param text: String or regular expression.
        :return: True if it matches False otherwise.
        """
        return text in await self.get_payload_str(id)

    async def search(
        self,
        count: int = 10,
        start_id: str | None = None,
        order_by: Literal["timestamp", "state", "-timestamp", "-state"] | str = "timestamp",
        group_by: Literal["state"] | str | None = None,
        start_dt: datetime | str | None = None,
        end_dt: datetime | str | None = None,
        text: str | None = None,
        rtext: str | None = None,
        meta: dict[str, str] | None = None,
        journal: bool = False,
    ) -> list[StoredEntry_] | dict[str, list[StoredEntry_]]:
        """Fetch a list of message entries according to specification.

        :param count: Number of entries to return. This is a maximum:
            result might consist of fewer matches. `count` only applies
            time-wise, that is it will result in the `count` first (or
            last if `order_by` is reversed) messages (within the time
            span `start_dt`..`end_dt`).
        :param start_id: (optional): If set, start search from this id
            (excluded from result).

        :param order_by: Sort results by a key. If the key starts with
            '-' the ordering is reversed. Default: 'timestamp', allowed
            values: ['timestamp', 'state', 'meta_<name>'].
        :param group_by: Group the results by a key. Instead of a list,
            the result will be a dict that maps from the various values
            found for the key to a list of matching entries. Value like
            'meta_<name>' may be used to group by meta.

        :param start_dt: (optional) Limit to messages since this time.
        :param end_dt: (optional) Limit to messages until this time.
        :param text: (optional) Text to search in message content.
        :param rtext: (optional) Pattern to search in message content.
        :param meta: (optional): Meta search options (see full doc).

            Message meta are always stored as a list of strings when
            going through `BaseNode.store_meta`. (If an in-store entry
            is not a list, it will be handled as if a list of a single
            item.) If any value from the inspected list of meta
            correspond to the query, the message is selected.

            In the key/value pairs of the `meta` argument to `search`,
            keys are processed as follow:

            * `exact_<name>`: only match with exact value;

            * `text_<name>`: string to search in meta value;
            * `rtext_<name>`: string regex to search in meta value;

            * `start_<name>` / `end_<name>`: filter a range, values are
                interpreted and compared as numbers when possible;

            Reminder: when called through web API, ie from `list_msgs`
            in pypeman/plugins/remoteadmin/methods.py, these keys, in the
            request params, are prefixed with "meta_" (eg.
            "meta_state" "meta_rtext_url") but here they no longer are.

        :param journal: When true, the messages that :meth:`purge`
            deleted are searched too, as far as the journal of the
            store has a line for them (see :class:`StoreJournal`).
            Such a message is given under the id it had, with its
            state and what the journal kept of its meta, and is the
            only kind of entry that is `purged`. Its `message` is a
            stand-in: an empty message that has the timestamp of the
            purged one and nothing else of it (no payload, another
            uuid). It is counted, ordered, grouped
            and filtered on its meta as a stored one, `start_id` may
            name it, and neither `text` nor `rtext` match it.
            A message that is (still, or again) stored is given as
            stored, whatever the journal has of it.

        :return: List of fitting message entries or, if `group_by` is
            given, dict of group to list of fitting message entries.
        """
        logger.debug("searching %r for %s messages, start at %s", self, count, start_id)

        # (a store that has no journal has nothing more to give)
        journal = journal and self.journal is not None

        # early dum check (as per contract, don't call _span_select in this case)
        store_is_empty = 0 == await self.total()
        if store_is_empty and not journal:
            return [] if group_by is None else {}

        # TODO: phase out the 'str' option, this should be caller responsibility
        if isinstance(start_dt, str):
            start_dt = dateutilparser.isoparse(start_dt)
        if isinstance(end_dt, str):
            end_dt = dateutilparser.isoparse(end_dt)

        if start_dt and end_dt:
            if start_dt > end_dt:
                raise ValueError("backward time span given")
            if start_dt == end_dt:
                raise ValueError("empty time span given")

        # only one of the two is non-none at once
        order_by_payload: str | None = None
        order_by_meta: str | None = None
        reverse = "-" == order_by[0]
        if reverse:
            order_by = order_by[1:]
        if order_by.startswith("meta_"):
            order_by_meta = order_by[5:]
        else:
            if order_by not in {"timestamp", "state"}:
                raise ValueError(f"invalid order_by {order_by!r}")
            order_by_payload = order_by

        # only one of the two may be non-none at once
        group_by_payload: str | None = None
        group_by_meta: str | None = None
        if group_by:
            if group_by.startswith("meta_"):
                group_by_meta = group_by[5:]
            else:
                if group_by not in {"state"}:
                    raise ValueError(f"invalid group_by {group_by!r}")
                group_by_payload = group_by

        # note that it compiles any rtext and already raises if invalid
        payload_filt = _MsgFilt(order_by_payload, group_by_payload, text, rtext)
        meta_filt = _MetaFilt(order_by_meta, group_by_meta, meta)

        # the days to walk; what a day holds is only asked for when the walk gets to it
        # (as per contract, no span selection on an empty store)
        store_days = [] if store_is_empty else await self._span_days(start_dt, end_dt)
        span_days = store_days
        journal_days: list[date] = []
        # the bounds of the span, written as the timestamp of a journal line
        journal_start: str | None = None
        journal_end: str | None = None
        if journal:
            # the journal tells the time as the messages do, naive and local: a bound
            # that has a time zone (the database store takes them) is brought to it
            journal_start_dt = start_dt
            if start_dt is not None and start_dt.tzinfo is not None:
                journal_start_dt = start_dt.astimezone().replace(tzinfo=None)
            journal_end_dt = end_dt
            if end_dt is not None and end_dt.tzinfo is not None:
                journal_end_dt = end_dt.astimezone().replace(tzinfo=None)

            journal_days = self.journal.days(journal_start_dt, journal_end_dt)
            span_days = sorted({*store_days, *journal_days})
            if journal_start_dt is not None:
                journal_start = journal_start_dt.strftime(MESSAGE_DATE_FORMAT)
            if journal_end_dt is not None:
                journal_end = journal_end_dt.strftime(MESSAGE_DATE_FORMAT)

        days = span_days[::-1] if reverse else span_days
        start_day: date | None = None
        if start_id:
            try:
                start_day = (await self._id_timestamp(start_id)).date()
            except LookupError:
                # no message is stored under that id, and the id itself does not tell its day:
                # it may be a purged message, whose day is the one of the journal file it is in
                for day in journal_days:
                    if any(line["id"] == start_id for line in self.journal.read_day(day)):
                        start_day = day
                        break
                if start_day is None:
                    raise ValueError(f"start_id {start_id!r} does not name a stored message")
            if start_day not in days:
                raise ValueError(f"start_id {start_id!r} does not name a message of the time span")
            # the walk begins with the day of `start_id`
            days = days[days.index(start_day):]

        days_in_store = set(store_days)
        filtered: list[MessageStore.StoredEntry_] = []

        needed = count
        for day in days:
            # fulfilled; the day of `start_id` is still looked into: a `start_id` that is not in must raise
            if not needed and day != start_day:
                break

            # the ids of this day: the bounds of the span only cut its first and its last day
            # (they are handed over as given and never compared to a day: the
            # database store takes time zone aware bounds, a day has no time zone)
            # The store is only asked about the days it gave: one that is only in the journal has none.
            day_ids: list[str] = []
            if day in days_in_store:
                day_start = datetime(day.year, day.month, day.day)
                day_ids = await self._day_select(
                    day,
                    start_dt if day == store_days[0] else day_start,
                    end_dt if day == store_days[-1] else day_start + timedelta(days=1),
                )

            # the journal lines of this day, by id, cut by the same bounds
            # (timestamps are written in a way that makes them compare as the times they tell)
            # The journal is looked at now, whoever gave the day, and after the store: a purge that
            # runs beside may have moved the day since the days were listed, file written first.
            day_lines: dict[str, StoreJournal.Line_] = {}
            if journal:
                day_stored_ids = set(day_ids)
                for line in self.journal.read_day(day):
                    if journal_start is not None and line["timestamp"] < journal_start:
                        continue
                    if journal_end is not None and journal_end <= line["timestamp"]:
                        continue
                    # a message that is still in the store (the purge died before
                    # deleting it), or in it again, is given as the store has it
                    if line["id"] not in day_stored_ids:
                        day_lines[line["id"]] = line
            if day_lines:
                # the ids of this day from both, in time order
                timestamps = {id: line["timestamp"] for id, line in day_lines.items()}
                for id in day_ids:
                    timestamps[id] = (await self._id_timestamp(id)).strftime(MESSAGE_DATE_FORMAT)
                # (the sort is stable: of two that have the same timestamp, the stored one comes first)
                day_ids = sorted([*day_ids, *day_lines], key=lambda id: timestamps[id])

            if reverse:
                day_ids.reverse()
            if day == start_day:
                if start_id not in day_ids:
                    raise ValueError(f"start_id {start_id!r} does not name a message of the time span")
                # +1: excluding start id
                cut = day_ids.index(start_id) + 1
                day_ids = day_ids[cut:]
            if day_lines and not payload_filt.nofilt:
                # a purged message has no payload for `text` or `rtext` to be found in
                day_ids = [id for id in day_ids if id not in day_lines]

            day_len = len(day_ids)
            scan_head = 0
            # continuously grab however-many messages needed, filter and append
            # until fulfilled (0 == needed) or exhausted (scan_head >= day_len)
            while needed and scan_head < day_len:
                available = day_len - scan_head
                grab = min(needed, available)

                scan_ahead = scan_head + grab
                chunk_ids = day_ids[scan_head:scan_ahead]
                stored_ids = [id for id in chunk_ids if id not in day_lines]
                stored_entries: list[MessageStore.StoredEntry_] = []
                if 1 == len(stored_ids):  # as per `get_many`'s contract
                    stored_entries = [await self.get(stored_ids[0])]
                elif stored_ids:
                    stored_entries = await self.get_many(stored_ids)
                entries = dict(zip(stored_ids, stored_entries))
                chunk = [
                    entries[id] if id in entries else self._journal_entry(day_lines[id]) for id in chunk_ids
                ]
                filtered.extend(it for it in chunk if payload_filt.filter(it) and meta_filt.filter(it))

                needed = count - len(filtered)
                scan_head = scan_ahead

        # a word to (whoever) when :param:`order_by` is by timestamp,
        # ie `order_by_payload == "timestamp"`, `filtered` will always
        # be already sorted...
        order = meta_filt.order if order_by_meta else payload_filt.order
        filtered.sort(key=order, reverse=reverse)
        if not group_by:
            logger.debug("found %d message(s)", len(filtered))
            return filtered

        group = meta_filt.group if group_by_meta else payload_filt.group
        grouped: dict[str, list[MessageStore.StoredEntry_]] = {}
        for it in filtered:
            # at this point filtered is also sorted, so each individual group will be too
            grouped.setdefault(group(it), []).append(it)
        logger.debug("found %d message(s), in %d group(s)", len(filtered), len(grouped))
        return grouped

    @staticmethod
    def _journal_entry(line: StoreJournal.Line_) -> StoredEntry_:
        """(internal) Make the entry that :meth:`search` gives for
        a purged message out of its journal line.

        :param line: Line of the journal of the store.
        :return: Entry with a stand-in for the message.
        """
        # of the message nothing is left but its timestamp (not even its uuid: an id is opaque)
        message = Message()
        message.timestamp = datetime.strptime(line["timestamp"], MESSAGE_DATE_FORMAT)
        return {
            "id": line["id"],
            "meta": {"state": line["state"], **line["meta"]},
            "message": message,
            "state": line["state"],
            "purged": True,
        }

    async def purge(
        self, now: datetime | None = None, dry_run: bool = False, force: bool = False
    ) -> PurgeReport_:
        """Delete the messages that are older than the `keep_messages`
        of the store's purge policy (see :class:`MessageStoreFactory`),
        whatever their state.

        Days go as a whole: the ones before the day of
        `now - keep_messages`.

        In a journaled store, a line for each message of a day is
        written to the journal (see :class:`StoreJournal`) before the
        messages of that day are deleted; no message is deserialized
        for it. A message whose store-related meta cannot be read has
        no line to give: it is kept and reported. Then the journal
        loses the months that ended before the day of
        `now - keep_journal`.

        A store whose journal folder exists, while its purge policy
        names no journal key (any more), is not purged, and this is
        reported as an error. Purging it would delete messages without
        writing them to the journal: a policy that lost its journal
        keys by mistake would leave a hole in the journal that nobody
        sees. To stop journaling a store on purpose, purge it with
        `force`: its journal is deleted as a whole, then the store is
        purged as any store that is not journaled. `force` changes
        nothing for another store: one that is journaled, one that has
        no journal.

        !CAUTION! this cannot be undone.

        :param now: (optional) Stand-in for the current time.
        :param dry_run: When true nothing is written nor deleted; the
            report is the one of the purge that did not happen.
        :param force: When true, the journal that the policy does not
            feed (any more) is deleted, and the store is purged.
        :return: What was done.
        """
        policy = self._purge_policy
        journal_keys = sorted(policy.get("journal_keys", ()))
        presence_keys = sorted(policy.get("journal_presence_keys", ()))
        report: MessageStore.PurgeReport_ = {
            "before": None,
            "purged": {},
            "journaled": bool(journal_keys or presence_keys),
            "journal_expired": [],
            "journal_deleted": None,
            "errors": [],
        }
        now = now or datetime.now()

        unfed_journal = not report["journaled"] and self.journal is not None and self.journal.path.exists()
        if unfed_journal and not force:
            report["errors"].append(
                f"not purged: it has a journal ({self.journal.path}) but no journal key in its purge policy"
            )
            return report
        if unfed_journal:
            logger.warning("deleting the journal of %r, dry run: %s", self, dry_run)
            report["journal_deleted"] = self.journal.delete(dry_run)
        if "keep_messages" not in policy:
            return report
        report["before"] = (now - policy["keep_messages"]).date()
        logger.debug("purging %r of its messages before %s, dry run: %s", self, report["before"], dry_run)

        # (as per contract, no span selection on an empty store)
        if 0 != await self.total():
            before_dt = datetime(report["before"].year, report["before"].month, report["before"].day)
            for day in await self._span_days(None, before_dt):
                day_start = datetime(day.year, day.month, day.day)
                ids = await self._day_select(day, day_start, day_start + timedelta(days=1))
                day_len = len(ids)

                if report["journaled"]:
                    lines: list[StoreJournal.Line_] = []
                    for id in ids:
                        # only what is cheap to get: the message itself is never read
                        try:
                            meta = await self._get_storemeta(id)
                            # (what the file store makes of a meta file that a crash left empty)
                            if not meta.get("state"):
                                raise ValueError("no state in it")
                        except (LookupError, ValueError) as exc:
                            report["errors"].append(
                                f"message {id} kept: its store meta cannot be read ({exc!r})"
                            )
                            continue
                        journal_meta = {key: meta[key] for key in journal_keys if key in meta}
                        for key in presence_keys:
                            info = meta.get(key, [])
                            values: list[Any] = info if isinstance(info, list) else [info]
                            present = any(value not in ("", None) for value in values)
                            journal_meta[key] = ["1"] if present else [""]
                        timestamp = await self._id_timestamp(id)
                        lines.append(
                            {
                                "id": id,
                                "timestamp": timestamp.strftime(MESSAGE_DATE_FORMAT),
                                "state": meta["state"],
                                "meta": journal_meta,
                            }
                        )
                    # from here on, only the messages that have their line are deleted
                    ids = [line["id"] for line in lines]

                    if lines and not dry_run:
                        # the day may have a file already: a purge that died after writing it left
                        # messages behind, which are here again. Each id has one line, the new one.
                        by_id = {line["id"]: line for line in self.journal.read_day(day) + lines}
                        self.journal.write_day(
                            day,
                            sorted(by_id.values(), key=lambda line: (line["timestamp"], line["id"])),
                        )

                if not dry_run:
                    for id in ids:
                        await self._delete(id)
                        self._cached_total -= 1
                    # with a message kept, the day is left as it is
                    if len(ids) == day_len:
                        await self._clean_day(day)
                report["purged"][day] = len(ids)
                logger.debug("purged %d message(s) of %s out of %d", len(ids), day, day_len)

        if not dry_run:
            await self._clean_before(report["before"])

        if report["journaled"] and "keep_journal" in policy:
            report["journal_expired"] = self.journal.expire((now - policy["keep_journal"]).date(), dry_run)
        return report


class StoreJournal:
    """What is kept of the messages that :meth:`MessageStore.purge`
    deleted from one store.

    The journal of a store is a directory, away from the store, with
    one file per day that had messages purged:
    `<path>/<year>/<month>/<day>.jsonl.gz`. A file is a gzip-ed text of
    one JSON object per line, one line per message, sorted by
    timestamp; see :class:`Line_`.

    Other tools read these files: the layout and the lines are a
    public format, described in `docs/purge.rst`.

    Everything here is plain (blocking) file work.
    """

    class Line_(TypedDict):
        """Data format of a line."""

        id: str  # the id the message had in its store
        timestamp: str  # as `Message.timestamp_str`
        state: Message.State_  # the state the message was in
        meta: dict[str, Any]  # the store-related meta, cut down to what the purge policy names

    _DAY_FILE = re.compile(r"(?P<year>[0-9]{4})/(?P<month>[0-9]{2})/(?P<day>[0-9]{2})\.jsonl\.gz")

    def __init__(self, path: Path):
        self.path = path
        # reminder: don't touch file system here!

    def day_file(self, day: date) -> Path:
        """Build the path of the file where the lines of a day are/would be.

        :param day: Day of the timestamp of the messages.
        :return: File path.
        """
        return self.path / f"{day.year:04}" / f"{day.month:02}" / f"{day.day:02}.jsonl.gz"

    def days(self, start_dt: datetime | None, end_dt: datetime | None) -> list[date]:
        """Gather the days that have a file and fall within the given
        time frame (same one as for :meth:`MessageStore._span_days`).

        :param start_dt: (optional) Inclusive lower bound, or None.
        :param end_dt: (optional) Exclusive upper bound, or None.
        :return: Sorted list, empty when there is no journal at all.
        """
        start_date = date.min if start_dt is None else start_dt.date()
        # `end_dt` is excluded: when it is a midnight, the day it begins is not of the span
        end_date = date.max if end_dt is None else (end_dt - timedelta.resolution).date()

        days: list[date] = []
        for file in self.path.glob("*/*/*"):
            res = StoreJournal._DAY_FILE.fullmatch(file.relative_to(self.path).as_posix())
            if not res:
                continue
            day = date(int(res["year"]), int(res["month"]), int(res["day"]))
            if start_date <= day <= end_date:
                days.append(day)
        return sorted(days)

    def read_day(self, day: date) -> list[Line_]:
        """Retrieve the lines of a day.

        :param day: Day of the timestamp of the messages.
        :return: The lines as they are in the file, none without a file.
        """
        file = self.day_file(day)
        if not file.exists():
            return []
        with gzip.open(file, "rt", encoding="utf-8") as f:
            return [json.loads(line) for line in f]

    def write_day(self, day: date, lines: list[Line_]):
        """Write the file of a day, in place of the one there may be.

        The file is written aside then renamed, so that whoever reads
        it gets a whole file, the former one or this one. It is on
        disk, under its name, when this returns.

        :param day: Day of the timestamp of the messages.
        :param lines: Every line of the day, sorted.
        """
        file = self.day_file(day)
        # the directories that are to be created, from the one of the file up
        new_dirs: list[Path] = []
        parent = file.parent
        while not parent.exists():
            new_dirs.append(parent)
            parent = parent.parent
        file.parent.mkdir(parents=True, exist_ok=True)

        # (a name of its own: another purge may be writing the file of the same day)
        tmp_file = file.with_name(f"{file.name}.{os.getpid()}.tmp")
        with tmp_file.open("wb") as raw:
            with gzip.open(raw, "wt", encoding="utf-8") as f:
                for line in lines:
                    f.write(json.dumps(line) + "\n")
            # on disk before it takes its name: the messages it tells of are deleted right after
            raw.flush()
            os.fsync(raw.fileno())
        os.replace(tmp_file, file)

        # a name is on disk once its directory is: the one of the file,
        # and the one of each directory that was created
        for directory in (file.parent, *(new_dir.parent for new_dir in new_dirs)):
            fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)

    def expire(self, before: date, dry_run: bool) -> list[str]:
        """Delete the months that ended before a day, then the years
        left empty.

        The age of a month is the one its path tells, whenever its
        files were written.

        :param before: First day that is kept: a month goes when its
            last day is before it.
        :param dry_run: When true nothing is deleted.
        :return: The months deleted (or that would be), as
            `'<year>/<month>'`, sorted.
        """
        expired: list[str] = []
        for month_dir in sorted(self.path.glob("[0-9][0-9][0-9][0-9]/[0-9][0-9]")):
            year_dir = month_dir.parent
            # its last day is before `before` when the month after it has begun by then
            next_month = date(int(year_dir.name), int(month_dir.name), 1) + relativedelta(months=1)
            if before < next_month:
                continue
            expired.append(f"{year_dir.name}/{month_dir.name}")
            if dry_run:
                continue
            shutil.rmtree(month_dir)
            if next(year_dir.iterdir(), None) is None:
                year_dir.rmdir()
        return expired

    def delete(self, dry_run: bool) -> list[str]:
        """Delete the journal as a whole, its directory included.

        !CAUTION! this cannot be undone.

        :param dry_run: When true nothing is deleted.
        :return: The months deleted (or that would be), as
            :meth:`expire` gives them.
        """
        # (every month ended before the last day there is)
        months = self.expire(date.max, dry_run)
        if not dry_run:
            shutil.rmtree(self.path)
        return months


class _MsgFilt:
    """(internal) see :meth:`MessageStore.sort`

    used to filter/order/group entries by there message's payload
    """

    def __init__(
        self,
        order_by: Literal["timestamp", "state"] | None,
        group_by: Literal["state"] | None,
        text: str | None,
        rtext: str | None,
    ):
        # `self.order()` (resp. `self.group()`) are never called
        # if `order_by` (resp. `group_by`) is None
        self.order_by = order_by
        self.group_by = group_by
        self.text = text
        self.regex = re.compile(rtext) if rtext else None
        # no filter, will always return True
        self.nofilt = not self.text and not self.regex

    def filter(self, entry: MessageStore.StoredEntry_) -> bool:
        ":return: true if the entry is to be kept in the result"
        if self.nofilt:
            return True
        astr = str(entry["message"].payload)
        if self.text and self.text not in astr:
            return False
        if self.regex and self.regex.search(astr) is None:
            return False
        return True

    def order(self, entry: MessageStore.StoredEntry_) -> Any:
        """:return: SupportsRichComparison (see usage)"""
        if "timestamp" == self.order_by:
            return entry["message"].timestamp
        if "state" == self.order_by:
            return entry["meta"]["state"]
        raise RuntimeError("unreachable")  # pragma: no cover

    def group(self, entry: MessageStore.StoredEntry_) -> str:
        ":return: group name for entry"
        if "state" == self.group_by:
            return entry["meta"]["state"]
        raise RuntimeError("unreachable")  # pragma: no cover


class _MetaFilt:
    """(internal) see :meth:`MessageStore.sort`

    used to filter/order/group entries by there store-related meta

    remark: in constructor params, `order_by` and `group_by` are
    without the leading 'meta_'
    """

    @staticmethod
    def _isfloat(s: str):
        """used with start_/end_"""
        try:
            float(s)
            return True
        except ValueError:
            return False

    class _FILTERS:
        @staticmethod
        def exact(value: str) -> Callable[[str], bool]:
            return lambda info: info == value

        @staticmethod
        def text(text: str) -> Callable[[str], bool]:
            return lambda info: text in info

        @staticmethod
        def rtext(rtext: str) -> Callable[[str], bool]:
            regex = re.compile(rtext)
            return lambda info: bool(regex.search(info))

        @staticmethod
        def start(start: str) -> Callable[[str], bool]:
            fstart = float(start)
            return lambda info: _MetaFilt._isfloat(info) and float(info) >= fstart

        @staticmethod
        def end(end: str) -> Callable[[str], bool]:
            fend = float(end)
            return lambda info: _MetaFilt._isfloat(info) and float(info) <= fend

    def __init__(self, order_by: str | None, group_by: str | None, meta: dict[str, str] | None):
        # `self.order()` (resp. `self.group()`) are never called
        # if `order_by` (resp. `group_by`) is None
        # `str()` is for typing reason so that it's a non-none str when used
        self.order_by = str(order_by)
        self.group_by = str(group_by)
        # each key is a `meta_info_name`, and each value is a list of filter functions
        self.filters: dict[str, list[Callable[[str], bool]]] = {}
        if meta:
            for key, value in meta.items():
                filt_name, _, meta_name = key.partition("_")
                filt = getattr(_MetaFilt._FILTERS, filt_name)
                self.filters.setdefault(meta_name, []).append(filt(value))

    def filter(self, entry: MessageStore.StoredEntry_) -> bool:
        """:return: true if the entry is to be kept in the result

        every filter on meta must match, but on any info of the meta
        """
        meta = entry["meta"]
        # note that no filter will return True as expected
        for name, filts in self.filters.items():
            m = meta.get(name, [])
            info: list[Any] = m if isinstance(m, list) else [m]
            for filt in filts:  # .                        for each filter for this meta info,
                if not any(filt(str(i)) for i in info):  # if none of the values matche
                    return False  # .                      then stop here
            # the lines above are roughly equivalent to:
            # ( filts[0](info[0]) OR filts[0](info[1]) OR .. ) AND ( filts[1](info[0]) OR .. ) AND ..
        return True

    def order(self, entry: MessageStore.StoredEntry_) -> Any:
        """:return: :class:`str` of the meta

        uses the first value if the meta is a list
        for an empty list will use an empty string
        same if this meta is not present
        """
        m = entry["meta"].get(self.order_by, [])
        info: list[Any] = m if isinstance(m, list) else [m]
        return str(info[0]) if info else ""

    def group(self, entry: MessageStore.StoredEntry_) -> str:
        """:return: group name for entry

        uses the first value if the meta is a list
        for an empty list will use an empty string
        same if this meta is not present

        TODO(potential evolution): if deemed interesting,
            messages could be present in multiple groups
        """
        m = entry["meta"].get(self.group_by, [])
        info: list[Any] = m if isinstance(m, list) else [m]
        return str(info[0]) if info else ""


class NullMessageStoreFactory(MessageStoreFactory):  # pragma: no cover
    """A no-op message store.

    Always successful, nothing is stored. I don't know what that
    implies, it's scary, but it's needed.

    That is: storage/update/delete operations are always successful,
    however retrieve operations do not return anything relevant.
    Mostly, retrieved messages will be :obj:`NotImplemented`.
    """

    def _new_store(self, store_id: str) -> MessageStore:
        return NullMessageStore()

    async def _delete_store(self, store: MessageStore):
        pass

    async def list_stores_on_disk(self) -> list[str]:
        return []


class NullMessageStore(MessageStore):  # pragma: no cover
    # made it a singleton for now, we could instead choose to have
    # a 'logger: logger | None' constructor parameter
    _instance: NullMessageStore | None = None

    def __new__(cls):
        if not cls._instance:
            cls._instance = super().__new__(cls)
        return cls._instance

    async def _store(self, msg: Message, ini_meta: dict[str, Any]) -> str:
        """broken invariant: does not return :class:`str` because
        (at least at time of writing) a None check is used in
        :meth:`BaseChannel.handle` and it fails at least 1 test..."""
        return None

    async def _delete(self, id: str):
        pass

    async def _total(self) -> int:
        return 0

    async def _get_message(self, id: str) -> Message:
        """broken invariant: does not return :class:`Message`"""
        return NotImplemented

    async def _get_storemeta(self, id: str) -> dict[str, Any]:
        return {}

    async def _set_storemeta(self, id: str, meta: dict[str, Any]):
        pass

    async def _span_select(self, start_dt: datetime | None, end_dt: datetime | None) -> list[str]:
        return []

    async def _span_days(self, start_dt: datetime | None, end_dt: datetime | None) -> list[date]:
        return []

    async def _id_timestamp(self, id: str) -> datetime:
        """broken invariant: does not return :class:`datetime`"""
        return NotImplemented


class MemoryMessageStoreFactory(MessageStoreFactory):
    """An in-memory message store.

    All messages are lost at pypeman stop.
    """

    def _new_store(self, store_id: str) -> MessageStore:
        return MemoryMessageStore(store_id)

    async def _delete_store(self, store: MessageStore):
        assert isinstance(store, MemoryMessageStore)  # type narrowing
        # private usage in friend class
        store._sorted.clear()
        store._mapped.clear()

    async def list_stores_on_disk(self) -> list[str]:
        # nothing outlives the run: the stores it instanciated are all there is
        return sorted(self.list_store())


class MemoryMessageStore(MessageStore):
    class MemoryStoredEntry_(TypedDict):
        meta: dict[str, Any]
        message: dict[str, Any]  # for now messages are still `to_dict`-ified, this may change
        timestamp: datetime

    def __init__(self, store_id: str):
        super().__init__()
        self._store_id = store_id
        # this is a list so that it can be sort-inserted by timestamp
        self._sorted: list[MemoryMessageStore.MemoryStoredEntry_] = []
        # accompanying mapping for direct accesses by id
        self._mapped: dict[str, MemoryMessageStore.MemoryStoredEntry_] = {}
        # 2 references are stored to the same entry for 2 different usage

    def __str__(self):
        return "<%s %s>" % (type(self).__name__, self._store_id)

    async def _store(self, msg: Message, ini_meta: dict[str, Any]) -> str:
        if msg.uuid in self._mapped:
            raise ValueError(f"message {msg} is being stored again in {self}")

        entry: MemoryMessageStore.MemoryStoredEntry_ = {
            "meta": ini_meta,
            "message": msg.to_dict(),
            "timestamp": msg.timestamp,
        }

        # sort-insert with assumption that the new message is more likely to go at the end
        for k in range(len(self._sorted), 0, -1):
            if self._sorted[k - 1]["timestamp"] <= msg.timestamp:
                self._sorted.insert(k, entry)
                break
        else:
            self._sorted.insert(0, entry)

        self._mapped[msg.uuid] = entry
        return msg.uuid

    async def _delete(self, id: str):
        msg = self._mapped.pop(id)
        self._sorted.remove(msg)

    async def _total(self) -> int:
        return len(self._sorted)

    async def _get_message(self, id: str) -> Message:
        return Message.from_dict(self._mapped[id]["message"])

    async def _get_storemeta(self, id: str) -> dict[str, Any]:
        return deepcopy(self._mapped[id]["meta"])

    async def _set_storemeta(self, id: str, meta: dict[str, Any]):
        self._mapped[id]["meta"] = meta

    async def _span_select(self, start_dt: datetime | None, end_dt: datetime | None) -> list[str]:
        # test degenerate cases first
        if start_dt and self._sorted[-1]["timestamp"] < start_dt:
            return []
        if end_dt and end_dt <= self._sorted[0]["timestamp"]:
            return []

        start, end = 0, len(self._sorted)

        if start_dt is not None:
            for start, entry in enumerate(self._sorted):
                if start_dt <= entry["timestamp"]:
                    break  # start found
            # no `else`: degenerate cases test ensure it's found

        if end_dt is not None:
            for end in range(start + 1, len(self._sorted)):
                if end_dt <= self._sorted[end]["timestamp"]:
                    break  # end found
            else:
                end = len(self._sorted)

        return [msg["message"]["uuid"] for msg in self._sorted[start:end]]

    async def _span_days(self, start_dt: datetime | None, end_dt: datetime | None) -> list[date]:
        # everything is at hand: nothing cheaper than the selection itself
        ids = await self._span_select(start_dt, end_dt)
        return sorted({self._mapped[id]["timestamp"].date() for id in ids})

    async def _id_timestamp(self, id: str) -> datetime:
        return self._mapped[id]["timestamp"]


class FileMessageStoreFactory(MessageStoreFactory):
    """A filesystem-based message store.

    Messages are stored in file pairs under
    `<base_path>/<store_id>/<year>/<month>/<day>/`:
        * `<timestamp>_<uuid>.meta`  the store-related meta;
        * `<timestamp>_<uuid>`       the actual message.

    The `<timestamp>` part is as :obj:`FileMessageStore.DATE_FORMAT`.
    """

    # TODO: see if both the parameter and the property names can be harmonized/privatized
    def __init__(
        self,
        path: str | PurePath,
        *,
        journal_path: str | PurePath | None = None,
        purge: dict[str, Any] | None = None,
        purge_by_store: dict[str, dict[str, Any]] | None = None,
    ):
        super().__init__(journal_path=journal_path, purge=purge, purge_by_store=purge_by_store)
        # sanity check
        if not isinstance(path, (str, PurePath)):
            raise PypemanConfigError("file message store requires a path")  # pragma: no cover
        self.base_path = PurePath(path)

        # every folder of `base_path` is a store, every folder of `journal_path` a journal:
        # none of the two may hold the other (compared as written, without following any link)
        if self.journal_path is not None:
            store_dir = Path(os.path.abspath(self.base_path))
            journal_dir = Path(os.path.abspath(self.journal_path))
            if journal_dir.is_relative_to(store_dir) or store_dir.is_relative_to(journal_dir):
                raise PypemanConfigError(
                    f"journal_path {self.journal_path} and the store path {self.base_path}"
                    + " must not be one inside the other"
                )

    def _new_store(self, store_id: str) -> MessageStore:
        # there **must not** be any of these char in `store_id`
        # (matches the set of illegal DOS/Windows path characters)
        if set(r'<>:"/\|?*') & set(store_id):
            raise ValueError(f"store id {store_id!r} contains annoying characters")
        return FileMessageStore(self.base_path, store_id)

    async def _delete_store(self, store: MessageStore):
        assert isinstance(store, FileMessageStore)  # type narrowing
        # private usage in friend class
        store._latest = datetime.min
        store._earliest = datetime.max

        def rmrf(path: Path):
            "helper for older pathlib without :meth:`Path.walk`"
            for child in path.iterdir():
                if not child.is_symlink() and child.is_dir():
                    rmrf(child)
                else:
                    child.unlink()
            path.rmdir()

        if store.base_path.exists():
            rmrf(store.base_path)
        else:
            logger.warning("deleting file message store that was not started: %r", self.base_path)

    async def list_stores_on_disk(self) -> list[str]:
        path = Path(self.base_path)
        if not path.is_dir():
            return []
        return sorted(child.name for child in path.iterdir() if child.is_dir())

    async def _delete_everything(self):
        await super()._delete_everything()
        path = Path(self.base_path)
        # exists and is empty, remove the dir
        if path.exists() and next(path.iterdir(), None) is None:
            path.rmdir()


class FileMessageStore(MessageStore):
    """

    Ids are of the form `'{date}_{time}_{uuid}'`. Again, message store
    ids are **implementation details** and **must not be inspected**
    other than for debugging/logging/.. purposes!
    """

    DATE_FORMAT = "%Y%m%d_%H%M%S%f"  # 21 guaranteed length (8+1+12)
    _PARSE_ID = re.compile(
        """
        ^
            (?P<year>[0-9]{4})
            (?P<month>[0-9]{2})
            (?P<day>[0-9]{2})
        _
            (?P<hour>[0-9]{2})
            (?P<minute>[0-9]{2})
            ( # an older format didn't have sec/usec
                (?P<second>[0-9]{2})
                (?P<microsecond>[0-9]{6})
            )?
        _
            (?P<uid>[0-9a-zA-Z]*)
        $
        """,
        re.VERBOSE,
    )

    # TODO: reporting an older todo about making more things async:
    #   see https://github.com/python/asyncio/wiki/ThirdParty#filesystem
    #   as well as the refered https://github.com/Tinche/aiofiles/
    #   as of now, even tho everything is marked async, none is-
    #   (lastely this likely doesnt matter, I'll try to benchmark both
    #   somewhat to prove otherwise.. I do belive it would speed up
    #   `get_many` quite a bit but not so sure)

    def __init__(self, path: PurePath, store_id: str):
        super().__init__()
        # TODO: see if property name and parameter names can be changed/harmonized/privatized
        self.base_path = Path(path, store_id)
        # reminder: don't touch file system here! wait for `start`

    def __str__(self):
        return "<%s %s>" % (type(self).__name__, self.base_path)

    async def _start(self):
        self.base_path.mkdir(parents=True, exist_ok=True)

        every = sorted(
            file.name
            for file in self.base_path.glob("*/*/*/*")  # <y>/<m>/<d>/<file>
            if file.is_file() and FileMessageStore._PARSE_ID.match(file.name) is not None
        )
        if not every:
            self._earliest = datetime.max
            self._latest = datetime.min

        else:
            self._earliest = await self._id_timestamp(every[0])
            self._latest = await self._id_timestamp(every[-1])

    def _dt2dir(self, dt: datetime | date) -> Path:
        """Build the dir path where messages for day `dt` are/would be.

        For use with an already assembled id prefer :meth:`_id2file`.
        This method is implementation detail.

        :param dt: Date.
        :return: Directory path.
        """
        return self.base_path / f"{dt.year:04}" / f"{dt.month:02}" / f"{dt.day:02}"

    def _id2file(self, id: str) -> Path:
        """For a vaild `id`, build the corresponding file path.

        For use with a plain dt/timestamp prefer :meth:`_dt2dir`.
        This method is implementation detail.

        :param id: `'{date}_{time}_{uuid}'`.
        :return: Suffix-less file path.
        :raise LookupError: Cannot parse `id`.
        """
        res = FileMessageStore._PARSE_ID.match(id)
        if not res:
            raise LookupError(f"unknown id format {id!r}")
        gd = res.groupdict()
        return self.base_path / gd["year"] / gd["month"] / gd["day"] / id

    async def _store(self, msg: Message, ini_meta: dict[str, Any]) -> str:
        id = f"{msg.timestamp.strftime(FileMessageStore.DATE_FORMAT)}_{msg.uuid}"
        # at time of writing :class:`Message` isn't correctly typed (*at all)
        # these two lines are to enforce correct type (the aliase can be removed when updated)
        timestamp: ... = msg.timestamp
        timestamp: datetime
        msg_path = self._dt2dir(timestamp) / id

        if msg_path.exists():
            raise ValueError(f"message {msg} is being stored again in {self}")

        msg_path.parent.mkdir(parents=True, exist_ok=True)
        with msg_path.open("w") as f:
            f.write(msg.to_json())
        with msg_path.with_suffix(".meta").open("w") as f:
            json.dump(ini_meta, f)

        if timestamp < self._earliest:
            self._earliest = timestamp
        if self._latest < timestamp:
            self._latest = timestamp

        return id

    async def _delete(self, id: str):
        msg_path = self._id2file(id)
        msg_path.unlink(missing_ok=True)
        msg_path.with_suffix(".meta").unlink(missing_ok=True)

    async def _clean_day(self, day: date):
        day_dir = self._dt2dir(day)
        # (what is left in there is no message: a meta that lost its message file...)
        shutil.rmtree(day_dir)
        # then the month, then the year, as long as they are left empty
        for parent in day_dir.parents[:2]:
            if next(parent.iterdir(), None) is not None:
                break
            parent.rmdir()

    async def _clean_before(self, before: date):
        first_kept = (before.year, before.month, before.day)

        # the days that hold no message (a meta that lost its message file is none):
        # `_span_days` does not go back to them, they are older than the first message
        for day_dir in self.base_path.glob("[0-9][0-9][0-9][0-9]/[0-9][0-9]/[0-9][0-9]"):
            year, month, day = (int(part) for part in day_dir.parts[-3:])
            if not day_dir.is_dir() or first_kept <= (year, month, day):
                continue
            if any(FileMessageStore._PARSE_ID.match(file.name) for file in day_dir.iterdir()):
                continue
            shutil.rmtree(day_dir)

        # then the months and the years that are empty, whatever emptied them. One that
        # begins on a day that is kept is left alone: a message may be about to be stored in it.
        for month_dir in self.base_path.glob("[0-9][0-9][0-9][0-9]/[0-9][0-9]"):
            year, month = (int(part) for part in month_dir.parts[-2:])
            if not month_dir.is_dir() or first_kept <= (year, month, 1):
                continue
            if next(month_dir.iterdir(), None) is None:
                month_dir.rmdir()
        for year_dir in self.base_path.glob("[0-9][0-9][0-9][0-9]"):
            if not year_dir.is_dir() or first_kept <= (int(year_dir.name), 1, 1):
                continue
            if next(year_dir.iterdir(), None) is None:
                year_dir.rmdir()

    async def _total(self) -> int:
        if not self.base_path.exists():
            return 0
        return sum(
            file.is_file() and FileMessageStore._PARSE_ID.match(file.name) is not None
            for file in self.base_path.glob("*/*/*/*")  # <y>/<m>/<d>/<file>
        )

    async def _get_message(self, id: str) -> Message:
        msg_path = self._id2file(id)
        if not msg_path.exists():
            raise LookupError(f"no message stored under {id!r}")
        with msg_path.open("r") as f:
            return Message.from_json(f.read())

    async def _get_storemeta(self, id: str) -> dict[str, Any]:
        meta_path = self._id2file(id).with_suffix(".meta")
        if not meta_path.exists():
            raise LookupError(f"no meta stored under {id!r}")
        with meta_path.open("r") as f:
            content = f.read().strip()
        # (uuuuuuugh) still handle oldass format
        return json.loads(content) if "{" == content[:1] else {"state": content}

    async def _set_storemeta(self, id: str, meta: dict[str, Any]):
        with self._id2file(id).with_suffix(".meta").open("w") as f:
            json.dump(meta, f)

    async def _span_select(self, start_dt: datetime | None, end_dt: datetime | None) -> list[str]:
        ids: list[str] = []
        for day in await self._span_days(start_dt, end_dt):
            # (the whole time frame will do: only the dir of the day is listed)
            ids.extend(await self._day_select(day, start_dt, end_dt))
        return ids

    async def _day_select(self, day: date, start_dt: datetime | None, end_dt: datetime | None) -> list[str]:
        # no degenerate case here: a day that has a dir is listed, be it out of what
        # `_earliest` and `_latest` tell (they do not know of what another process stores)

        # (same stand-ins for a missing bound as in `_span_days`)
        start_dt = start_dt or self._earliest
        end_dt = end_dt or self._latest + timedelta(hours=1)  # as to include the last day

        try:
            names = sorted(file.name for file in self._dt2dir(day).iterdir())
        # the dir is gone since `_span_days` saw it: a purge runs beside
        except FileNotFoundError:
            return []

        ids: list[str] = []
        for name in names:
            # check it's a well-formed id
            res = FileMessageStore._PARSE_ID.match(name)
            if not res:
                continue
            # check its dt is within span
            ymd_hmsf = res.group("year", "month", "day", "hour", "minute", "second", "microsecond")
            if start_dt <= datetime(*(int(t or 0) for t in ymd_hmsf)) < end_dt:
                ids.append(name)

        return ids

    async def _span_days(self, start_dt: datetime | None, end_dt: datetime | None) -> list[date]:
        # test degenerate cases first
        if start_dt and self._latest < start_dt:
            return []
        if end_dt and end_dt <= self._earliest:
            return []

        # (same stand-ins for a missing bound as in `_day_select`)
        start_dt = start_dt or self._earliest
        end_dt = end_dt or self._latest + timedelta(hours=1)  # as to include the last day

        start_date = start_dt.date()
        # `end_dt` is excluded: when it is a midnight, the day it begins is not of the span
        end_date = (end_dt - timedelta.resolution).date()
        one_day = timedelta(days=1)

        # the days that have a dir; what a dir holds is not looked at
        days: list[date] = []
        current_date = start_date
        while current_date <= end_date:
            if self._dt2dir(current_date).is_dir():
                days.append(current_date)
            current_date += one_day

        return days

    async def _id_timestamp(self, id: str) -> datetime:
        res = FileMessageStore._PARSE_ID.match(id)
        if not res:
            raise LookupError(f"unknown id format {id!r}")
        ymd_hmsf = res.group("year", "month", "day", "hour", "minute", "second", "microsecond")
        return datetime(*(int(t or 0) for t in ymd_hmsf))


# TODO: this is specific to the FileMessageStore, remove the top-level alias
DATE_FORMAT = FileMessageStore.DATE_FORMAT


class DatabaseMessageStoreFactory(MessageStoreFactory):
    """A database-backed message store.

    There is a single actual database file (if it is a file) and each
    new store is tables within it.

    The schema is an implementation detail and you must assume it will
    change. See :meth:`_start` for detail anyway.
    """

    def __init__(
        self,
        path: str | Path,
        *,
        journal_path: str | PurePath | None = None,
        purge: dict[str, Any] | None = None,
        purge_by_store: dict[str, dict[str, Any]] | None = None,
    ):
        super().__init__(journal_path=journal_path, purge=purge, purge_by_store=purge_by_store)
        # sanity check (Path inherit from PurePath)
        if not isinstance(path, (str, PurePath)):
            raise PypemanConfigError("database message store requires a path")  # pragma: no cover
        self._path = Path(path)  # XXX: maybe it shouldnt be 'Path', cause it could be other than a file
        # set of the active (between _start and _stop) stores: when it's empty, `self._conn` doesn't exist;
        # this is essentially a reference counter for the connection
        self._active_stores: set[str] = set()
        # aiosqlite works by offloading the connection to its own thread and sending
        # commands via a queue; this lock is necessary to ensure two groups of writing
        # operations are not mingled (eg saving a message uses 2~3 writing operations)
        # and that a stop is not sent during a such group
        self._conn_write_lock = asyncio.Lock()

    def _new_store(self, store_id: str) -> MessageStore:
        # there **must not** be any of these char in `store_id`
        # (picked as to avoid all and any escaping need - ie quoting is enough but we're being extra-careful)
        if set("\"':?\\[]`") & set(store_id):
            raise ValueError(f"store id {store_id!r} contains annoying characters")
        # see notes in constructor for the parameters
        return DatabaseMessageStore(self, store_id)

    async def _store_started(self, store_id: str):
        """Called by MessageStore when starting.

        When this is the first store, a connection is established.
        """
        if not self._active_stores:
            self._conn = await aiosqlite.connect(self._path)
        self._active_stores.add(store_id)

    async def _store_stopped(self, store_id: str):
        """Called by MessageStore when stopping.

        If this was the last known store, the connection is closed.
        """
        self._active_stores.remove(store_id)
        if not self._active_stores:
            # ensure no group of writing operations is in-flight
            async with self._conn_write_lock:
                await self._conn.close()
            del self._conn

    def write_lock(self):
        """Delegate method. Not private because used in MessageStore."""
        return self._conn_write_lock

    async def execute(self, sql: str, parameters: tuple[Any, ...]):
        """Delegate method. Not private because used in MessageStore."""
        return await self._conn.execute(sql, parameters)

    async def executescript(self, sql_script: str):
        """Delegate method. Not private because used in MessageStore."""
        return await self._conn.executescript(sql_script)

    async def executemany(self, sql: str, parameters: list[tuple[Any, ...]]):
        """Delegate method. Not private because used in MessageStore."""
        return await self._conn.executemany(sql, parameters)

    async def execute_fetchall(self, sql: str, parameters: tuple[Any, ...]):
        """Delegate method. Not private because used in MessageStore."""
        return await self._conn.execute_fetchall(sql, parameters)

    async def commit(self):
        """Delegate method. Not private because used in MessageStore."""
        return await self._conn.commit()

    async def _delete_store(self, store: MessageStore):
        assert isinstance(store, DatabaseMessageStore)  # type narrowing
        # private usage in friend class
        store_id = store._store_id
        # why this:
        # stopping a messages store removes it from _active_stores, and if this was the last one
        # the connection is closed; now it is reasonable to imagine that the store is stopped
        # before asking for deletion...
        # if this happend to be the situation we are in, a temporary connection is established
        conn = getattr(self, "_conn", None) or await aiosqlite.connect(self._path)
        try:
            await conn.executescript(
                f"""
 DROP TABLE "{store_id}.entries_ctx";
 DROP TABLE "{store_id}.stored_entries";
 """,
            )
        except OperationalError as e:
            # this is upsetting, but it is how it is;
            # we must accept deleting a store that wasn't even started yet
            if "no such table" not in str(e):
                # there should be no reason any other OperationalError happens,
                # but just in case we re-raise it
                raise  # pragma: no cover
        finally:
            if not hasattr(self, "_conn"):
                await conn.close()

    async def list_stores_on_disk(self) -> list[str]:
        # (connecting would create the database)
        if not hasattr(self, "_conn") and not self._path.exists():
            return []
        # same as in `_delete_store`: a temporary connection when no store is active
        conn = getattr(self, "_conn", None) or await aiosqlite.connect(self._path)
        try:
            tables = await conn.execute_fetchall("SELECT name FROM sqlite_master WHERE type = 'table'")
        finally:
            if not hasattr(self, "_conn"):
                await conn.close()
        return sorted(
            name.removesuffix(".stored_entries") for name, in tables if name.endswith(".stored_entries")
        )

    async def _delete_everything(self):
        await super()._delete_everything()
        if self._path.exists():
            self._path.unlink()


class DatabaseMessageStore(MessageStore):
    def __init__(self, factory_handle: DatabaseMessageStoreFactory, store_id: str):
        super().__init__()
        # the factory acts as a proxy to the connection (then to the database)
        self._db = factory_handle
        self._store_id = store_id

    def __str__(self):
        return "<%s %s %s>" % (type(self).__name__, self._db._path, self._store_id)

    async def _start(self):
        # notify that we are starting; after that only is the connection ensured to exist
        await self._db._store_started(self._store_id)

        await self._db.executescript(
            f"""
 CREATE TABLE IF NOT EXISTS "{self._store_id}.stored_entries" (
     id                   TEXT PRIMARY KEY                                    NOT NULL,
     timestamp            REAL                                                NOT NULL,
     meta                 TEXT                                                NOT NULL,
     -- ^ json, tho we know it should be dict[str, list[str] | str], anything better we can do? thinkin no..
     store_id             TEXT, -- XXX
     store_chan_name      TEXT, -- XXX
     message_payload      TEXT                                                NOT NULL, -- json
     message_meta         TEXT                                                NOT NULL) -- json
 STRICT, WITHOUT ROWID;
 CREATE TABLE IF NOT EXISTS "{self._store_id}.entries_ctx" (
     name                 TEXT                                                NOT NULL,
     payload              TEXT                                                NOT NULL, -- json
     meta                 TEXT                                                NOT NULL, -- json
     ctx_of               TEXT                                                NOT NULL,
     FOREIGN KEY(ctx_of)  REFERENCES "{self._store_id}.stored_entries"(id),
     PRIMARY KEY(ctx_of, name))
 STRICT, WITHOUT ROWID;
 """,
        )

    async def _stop(self):
        # notify that we are stopping and will not be using the connection anymore
        await self._db._store_stopped(self._store_id)

    async def _store(self, msg: Message, ini_meta: dict[str, Any]) -> str:
        try:
            async with self._db.write_lock():
                await self._db.execute(
                    f'INSERT INTO "{self._store_id}.stored_entries" VALUES (?, ?, ?, ?, ?, ?, ?)',
                    (
                        msg.uuid,
                        msg.timestamp.timestamp(),
                        json.dumps(ini_meta),
                        msg.store_id,
                        msg.store_chan_name,
                        json.dumps(msg.payload),
                        json.dumps(msg.meta),
                    ),
                )
                await self._db.executemany(
                    f'INSERT INTO "{self._store_id}.entries_ctx" VALUES (?, ?, ?, ?)',
                    [
                        (name, json.dumps(thingy["payload"]), json.dumps(thingy["meta"]), msg.uuid)
                        for name, thingy in msg.ctx.items()
                    ],
                )
                await self._db.commit()

        except IntegrityError as e:
            raise ValueError(*e.args)
        return msg.uuid

    async def _delete(self, id: str):
        # no error when `id` didn't exist..
        async with self._db.write_lock():
            await self._db.execute(f'DELETE FROM "{self._store_id}.entries_ctx" WHERE ? = ctx_of', (id,))
            await self._db.execute(f'DELETE FROM "{self._store_id}.stored_entries" WHERE ? = id', (id,))
            # (without it, a deletion that no later write commits is lost when the connection closes)
            await self._db.commit()

    async def _total(self) -> int:
        res = await self._db.execute_fetchall(f'SELECT count(*) FROM "{self._store_id}.stored_entries"', ())
        return res[0][0]

    async def _get_message(self, id: str) -> Message:
        ctx_bits = await self._db.execute_fetchall(
            f'SELECT name, payload, meta FROM "{self._store_id}.entries_ctx" WHERE ? = ctx_of',
            (id,),
        )

        msg_bits = await self._db.execute_fetchall(
            f"""
 SELECT timestamp, store_id, store_chan_name, message_payload, message_meta
 FROM "{self._store_id}.stored_entries" WHERE ? = id
 """,
            (id,),
        )

        if not msg_bits:
            raise LookupError(f"no message stored under {id!r}")
        timestamp, store_id, store_chan_name, message_payload, message_meta = msg_bits[0]

        msg = Message()
        msg.timestamp = datetime.fromtimestamp(timestamp)
        msg.uuid = id
        msg.payload = json.loads(message_payload)
        msg.meta = json.loads(message_meta)
        msg.store_id = store_id
        msg.store_chan_name = store_chan_name
        msg.ctx = {
            name: {"payload": json.loads(payload), "meta": json.loads(meta)}
            for name, payload, meta in ctx_bits
        }
        return msg

    async def _get_storemeta(self, id: str) -> dict[str, Any]:
        res = await self._db.execute_fetchall(
            f'SELECT meta FROM "{self._store_id}.stored_entries" WHERE ? = id',
            (id,),
        )
        if not res:
            raise LookupError(f"no message stored under {id!r}")
        return json.loads(res[0][0])

    async def _set_storemeta(self, id: str, meta: dict[str, Any]):
        async with self._db.write_lock():
            res = await self._db.execute_fetchall(
                f'UPDATE "{self._store_id}.stored_entries" SET meta = ? WHERE ? = id RETURNING id',
                (json.dumps(meta), id),
            )
            # raise is before commit: nothing happened if the RETURNING claused didn't return anything
            if not res:
                raise LookupError(f"no message stored under {id!r}")
            await self._db.commit()

    async def _span_select(self, start_dt: datetime | None, end_dt: datetime | None) -> list[str]:
        # (same time frame as in `_span_days`)
        ids = await self._db.execute_fetchall(
            f"""
 SELECT id FROM "{self._store_id}.stored_entries"
 WHERE ? <= timestamp AND timestamp < ?
 ORDER BY timestamp
 """,
            (
                0 if start_dt is None else start_dt.timestamp(),
                # hopefully pypeman burns before 2286!
                10**10 if end_dt is None else end_dt.timestamp(),
            ),
        )
        return [id for id, in ids]

    async def _span_days(self, start_dt: datetime | None, end_dt: datetime | None) -> list[date]:
        # (same time frame as in `_span_select`)
        timestamps = await self._db.execute_fetchall(
            f"""
 SELECT timestamp FROM "{self._store_id}.stored_entries"
 WHERE ? <= timestamp AND timestamp < ?
 """,
            (
                0 if start_dt is None else start_dt.timestamp(),
                10**10 if end_dt is None else end_dt.timestamp(),
            ),
        )
        return sorted({datetime.fromtimestamp(timestamp).date() for timestamp, in timestamps})

    async def _id_timestamp(self, id: str) -> datetime:
        res = await self._db.execute_fetchall(
            f'SELECT timestamp FROM "{self._store_id}.stored_entries" WHERE ? = id',
            (id,),
        )
        if not res:
            raise LookupError(f"no message stored under {id!r}")
        return datetime.fromtimestamp(res[0][0])

    # overrides base method with a more efficient approach (way fewer queries)
    async def get_many(self, ids: list[str]):
        by_id: dict[str, MessageStore.StoredEntry_] = {}

        many_msg_bits = await self._db.execute_fetchall(
            f"""
 SELECT id, timestamp, meta, store_id, store_chan_name, message_payload, message_meta
 FROM "{self._store_id}.stored_entries" WHERE id in ({','.join('?' for _ in ids)})
 """,
            tuple(ids),
        )

        missing = set(ids).difference(p[0] for p in many_msg_bits)
        if missing:
            raise LookupError(f"no message stored under these: {missing!r}")

        for id, timestamp, meta, store_id, store_chan_name, message_payload, message_meta in many_msg_bits:
            store_meta = json.loads(meta)
            msg = Message()
            msg.timestamp = datetime.fromtimestamp(timestamp)
            msg.uuid = id
            msg.payload = json.loads(message_payload)
            msg.meta = json.loads(message_meta)
            msg.store_id = store_id
            msg.store_chan_name = store_chan_name
            msg.ctx = {}
            by_id[id] = {
                "id": id,
                "meta": store_meta,
                "message": msg,
                "state": store_meta["state"],  # TODO: phase out/remove
                "purged": False,
            }

        many_ctx_bits = await self._db.execute_fetchall(
            f"""
 SELECT name, payload, meta, ctx_of
 FROM "{self._store_id}.entries_ctx" WHERE ctx_of in ({','.join('?' for _ in ids)})
 """,
            tuple(ids),
        )

        for name, payload, meta, ctx_of in many_ctx_bits:
            by_id[ctx_of]["message"].ctx[name] = {"payload": json.loads(payload), "meta": json.loads(meta)}

        # restore ordering (SELECT may not, so you cant just .append to a list..)
        return [by_id[id] for id in ids]
