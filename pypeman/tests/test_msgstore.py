
import gzip
import json
import os
import shutil
from contextlib import ExitStack
from datetime import date
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from pathlib import Path
from re import error as ReError
from tempfile import TemporaryDirectory
from tempfile import NamedTemporaryFile
from typing import Any
from typing import Literal

import pytest
from dateutil.relativedelta import relativedelta

from pypeman import msgstore
from pypeman.exceptions import MessagePurged
from pypeman.exceptions import PypemanConfigError
from pypeman.message import Message
from pypeman.msgstore import MessageStore
from pypeman.msgstore import MessageStoreFactory

_NEEDS_TMPFILE = object()
_NEEDS_TMPDIR = object()

TESTED_STORE_FACTORIES = [
    # can't be tested generically, breaks too many invariants
    # (msgstore.NullMessageStoreFactory, ()),
    (msgstore.MemoryMessageStoreFactory, ()),
    (msgstore.FileMessageStoreFactory, (_NEEDS_TMPDIR,)),
    (msgstore.DatabaseMessageStoreFactory, (_NEEDS_TMPFILE,)),
]

TESTED_PERSISTENT_STORE_FACTORIES = [
    (msgstore.FileMessageStoreFactory, (_NEEDS_TMPDIR,)),
    (msgstore.DatabaseMessageStoreFactory, (_NEEDS_TMPFILE,)),
]


@pytest.fixture(scope="function", params=TESTED_STORE_FACTORIES, ids=lambda p: p[0])
async def factory(request: pytest.FixtureRequest):
    "Fixture that, when used in a test function, will test every store."
    current: tuple[type[MessageStoreFactory], tuple[object, ...]] = request.param
    cls, args = current

    exst = ExitStack()
    args = tuple(
        (
            # no `delete_on_close=False` until 3.12 makes this p much usless
            # TODO: swap it for this when that
            exst.enter_context(NamedTemporaryFile(delete=False)).name
            if a is _NEEDS_TMPFILE
            else (exst.enter_context(TemporaryDirectory()) if a is _NEEDS_TMPDIR else a)
        )
        for a in args
    )

    # this makes it possible to re-create a factory with the same arguments from within the test
    # (keyword arguments come on top of them: this is how a test gives a purge policy)
    def re(**kwargs: Any):
        nonlocal factory
        factory = cls(*args, **kwargs)
        setattr(factory, "_re_init_new_tg__testtest", re)
        return factory

    factory = cls(*args)
    setattr(factory, "_re_init_new_tg__testtest", re)
    with exst:
        yield factory
        await factory._delete_everything()


async def test_store_identity(factory: MessageStoreFactory):
    store_a = factory.get_store("a")
    store_b = factory.get_store("b")
    assert store_a is not store_b
    store_a_again = factory.get_store("a")
    assert store_a is store_a_again


async def test_store_retrieve(factory: MessageStoreFactory):
    """For a restored message, it ensures the following:
    * timestamp is a datetime and equal to original
    * uuid is a str and equal to original
    * payload
    * meta is a POPO (ie. json-compatible) dict
    * ctx is a plain dict of dicts with `'payload'` `'meta'`
    """
    store = factory.get_store("a")
    await store.start()

    msg = Message(
        payload="thingymabob",
        meta={
            "": "empty named meta",
            "meta that is a list": [1, 2, 3],
            "true": False,
            "queneni": None,
        },
    )
    msg.add_context("submsg", Message(payload="sulidae", meta={"boo": "by"}))
    id = await store.store(msg)
    assert type(id) is str

    entry = await store.get(id)
    assert entry["id"] == id

    remsg = entry["message"]
    assert remsg.timestamp == msg.timestamp
    assert remsg.uuid == msg.uuid
    assert remsg.payload == msg.payload
    assert remsg.meta == msg.meta
    assert remsg.ctx == msg.ctx


async def test_store_delete(factory: MessageStoreFactory):
    "Using an `id` after a call to :meth:`MessageStore.delete` fails."
    store = factory.get_store("a")
    await store.start()

    id = await store.store(Message())
    _ = await store.get(id)  # store successful, message exists
    await store.delete(id)

    # do it with both implementation methods directly because we want
    # to make sure both work (one might always shadow the other if eg the
    # meta is always used first in implementation of says `.get`)
    rose = None
    try:
        _ = await store._get_storemeta(id)
    except BaseException as exc:
        rose = exc
    assert isinstance(rose, LookupError), rose
    try:
        _ = await store._get_message(id)
    except BaseException as exc:
        rose = exc
    assert isinstance(rose, LookupError), rose


async def test_get_invalid(factory: MessageStoreFactory):
    "Using a wrong `id` fails."
    store = factory.get_store("a")
    await store.start()

    id = await store.store(Message())

    rose = None
    try:
        _ = await store._get_storemeta("nop!" + id)
    except BaseException as exc:
        rose = exc
    assert isinstance(rose, LookupError), rose
    try:
        _ = await store._get_message("nop!" + id)
    except BaseException as exc:
        rose = exc
    assert isinstance(rose, LookupError), rose


async def test_store_state_management(factory: MessageStoreFactory):
    "Updates to the state."
    store = factory.get_store("a")
    await store.start()

    id = await store.store(Message())
    assert await store.get_message_state(id) == Message.PENDING

    await store.change_message_state(id, Message.PROCESSING)
    assert await store.get_message_state(id) == Message.PROCESSING

    await store.change_message_state(id, Message.PROCESSED)
    assert await store.get_message_state(id) == Message.PROCESSED


async def test_update_message_meta_infos(factory: MessageStoreFactory):
    "Bulk meta write: one call for several keys, other keys survive."
    store = factory.get_store("a")
    await store.start()

    id = await store.store(Message())
    await store.update_message_meta_infos(id, {"process_time": 0.25, "input_size": 42})

    meta = await store.get_message_meta_infos(id)
    assert meta["process_time"] == 0.25
    assert meta["input_size"] == 42
    assert meta["state"] == Message.PENDING


async def test_double_store_message(factory: MessageStoreFactory):
    "By double store I mean twice the same, (same uuid)."
    store = factory.get_store("a")
    await store.start()

    msg = Message()
    _ = await store.store(msg)

    rose = None
    try:
        _ = await store.store(msg)
    except BaseException as exc:
        rose = exc
    assert isinstance(rose, ValueError), rose


@pytest.mark.parametrize("factory", TESTED_PERSISTENT_STORE_FACTORIES, indirect=True, ids=lambda p: p[0])
async def test_store_persistence(factory: MessageStoreFactory):
    "Store, shutdown, reboot, expect messages to still be there."
    store = factory.get_store("a")
    await store.start()

    MSGS = [Message(payload=k, meta={"k": k}) for k in range(3)]
    META = "ABCD"
    # let's also make sure context and there meta are saved
    for msg in MSGS:
        for letter in META:
            msg.add_context(letter, Message(payload=letter, meta={"l": letter}))

    ids = [await store.store(msg) for msg in MSGS]

    # pypeman shutdown (only thing that matter is to re-new 'factory' with same params)
    await store.stop()
    del store

    # re-create a factory with the exact same arguments
    factory = getattr(factory, "_re_init_new_tg__testtest")()
    store = factory.get_store("a")
    await store.start()

    assert await store.total() == len(MSGS)
    for k, entry in enumerate(await store.get_many(ids)):
        msg = entry["message"]
        assert msg.payload == k
        assert msg.meta["k"] == k

        assert len(msg.ctx) == len(META)
        for letter in META:
            assert msg.ctx[letter]["payload"] == letter
            assert msg.ctx[letter]["meta"]["l"] == letter


@pytest.mark.parametrize("factory", TESTED_PERSISTENT_STORE_FACTORIES, indirect=True, ids=lambda p: p[0])
async def test_delete_persistence(factory: MessageStoreFactory):
    "Delete, shutdown, reboot: what was deleted is gone for good."
    store = factory.get_store("a")
    await store.start()

    ids = [await store.store(Message(payload=k)) for k in range(3)]
    await store.delete(ids[1])

    # pypeman shutdown (only thing that matter is to re-new 'factory' with same params)
    await store.stop()
    del store

    # re-create a factory with the exact same arguments
    factory = getattr(factory, "_re_init_new_tg__testtest")()
    store = factory.get_store("a")
    await store.start()

    assert await store.total() == 2
    with pytest.raises(LookupError):
        await store.get(ids[1])
    assert [entry["message"].payload for entry in await store.get_many([ids[0], ids[2]])] == [0, 2]


async def test_get_aliases_fake_coverage():
    """Things that might not be needed anymore but are kept for now:
    * get_preview_str
    * get_msg_content
    * get_payload_str
    * is_regex_in_msg
    * is_txt_in_msg
    """
    # same reasoning as for `search` tests; any store does it
    store = msgstore.MemoryMessageStoreFactory().get_store("a")
    await store.start()

    id = await store.store(Message(payload={"banana": ["good"]}))

    assert (await store.get_preview_str(id)).payload == str({"banana": ["good"]})
    assert (await store.get_msg_content(id)).payload == {"banana": ["good"]}
    assert await store.get_payload_str(id) == str({"banana": ["good"]})

    assert await store.is_regex_in_msg(id, "b[an]+")
    assert not await store.is_regex_in_msg(id, "0")
    rose = None
    try:
        assert await store.is_regex_in_msg(id, ":)")
    except BaseException as exc:
        rose = exc
    assert isinstance(rose, ReError), rose

    assert await store.is_txt_in_msg(id, "oo")
    assert not await store.is_txt_in_msg(id, "xx")


async def test_span_select_many(factory: MessageStoreFactory):
    """Test span selection:
        * :meth:`MessageStore._span_select`
        * :meth:`MessageStore.get_many`

    As part of testing the search, stores must be able to provide
    all the ids of message within a given time span. `get_many`
    might be overriden so it is tested alongside.

    Reminders:
        we guarentee to `_span_select` implementations that:
            * `start_dt < end_dt`;
            * `self.total() != 0`.
        we guarentee to `get_many` reimplementations that:
            * `1 < len(ids)`;
            * `self.total() != 0`.
    """
    store = factory.get_store("a")
    await store.start()

    # make a bunch of messages with sorted timestamps and non-sorted payloads
    msgs = [Message(payload=char) for char in "123546798"]
    msg = msgs[0]
    first_dt = last_dt = msg.timestamp
    for msg in msgs[1:]:
        last_dt += timedelta(1)
        msg.timestamp = last_dt
    del msg

    # store these but not in timestamp order (notice char in list above)
    not_ts_sorted_msgs = sorted(msgs, key=lambda msg: msg.payload)
    not_ts_sorted_ids = [await store.store(msg) for msg in not_ts_sorted_msgs]
    # re-sort the ids by corresponding message timestamp
    ids = [
        id
        for id, msg in sorted(
            zip(not_ts_sorted_ids, not_ts_sorted_msgs),
            key=lambda pair: pair[1].timestamp,
        )
    ]
    # now `msgs` and `ids` are in correspondence; this whole bit above is to test
    # the store even when messages may not have been stored in timestamp order

    async def tester(start_dt: datetime | None, end_dt: datetime | None, expect: slice):
        "a tester walks into a bar- runs into a bar- crawls into a bar-"
        sel = await store._span_select(start_dt, end_dt)
        # this tests for both correct ids and correct ordering
        assert sel == ids[expect]
        # if enough elements, also test `get_many`
        if 1 < len(sel):
            many = await store.get_many(sel)
            # (explicit loop, not with :func:`all` for better reporting)
            for expected, actual in zip(msgs[expect], many):
                # (only match the payload, rest is not this test's responsibility)
                assert actual["message"].payload == expected.payload

    # span largely wide enough to select everything
    await tester(first_dt - timedelta(5), last_dt + timedelta(5), slice(9))
    # span outside before / outside after
    await tester(first_dt - timedelta(10), first_dt - timedelta(1), slice(0))
    await tester(last_dt + timedelta(1), last_dt + timedelta(10), slice(0))
    # span with start/end only (hshift excludes the first/last 2)
    await tester(first_dt + timedelta(1.5), None, slice(2, 9))
    await tester(None, last_dt - timedelta(1.5), slice(-2))
    # span with neither start nor end (should be everything)
    await tester(None, None, slice(9))
    # result should be start inclusive and end exclusive
    await tester(msgs[2].timestamp, msgs[4].timestamp, slice(2, 4))


async def test_get_message_metas(factory: MessageStoreFactory):
    """Meta-only span query :meth:`MessageStore.get_message_metas`:
    metas come back in timestamp order without deserializing messages.
    """
    store = factory.get_store("a")
    await store.start()

    # empty store short-circuits (contract: _span_select not called)
    assert await store.get_message_metas() == []

    msgs = [Message(payload=char) for char in "abc"]
    first_dt = msgs[0].timestamp
    for shift, msg in enumerate(msgs[1:], start=1):
        msg.timestamp = first_dt + timedelta(shift)
    ids = [await store.store(msg) for msg in msgs]
    await store.add_message_meta_infos(ids[1], "state", Message.ERROR)
    await store.add_message_meta_infos(ids[1], "process_time", 0.25)

    metas = await store.get_message_metas()
    assert len(metas) == 3
    assert [m["state"] for m in metas] == [Message.PENDING, Message.ERROR, Message.PENDING]
    assert metas[1]["process_time"] == 0.25

    # half-open and closed bounds (start inclusive, end exclusive)
    assert len(await store.get_message_metas(start_dt=msgs[1].timestamp)) == 2
    assert len(await store.get_message_metas(end_dt=msgs[1].timestamp)) == 1
    assert len(await store.get_message_metas(msgs[0].timestamp, msgs[2].timestamp)) == 2

    # empty or backward span is refused
    with pytest.raises(ValueError):
        await store.get_message_metas(msgs[1].timestamp, msgs[0].timestamp)
    with pytest.raises(ValueError):
        await store.get_message_metas(first_dt, first_dt)


# for every search tests: the tested function is in base :class:`MessageStore`
# which is abstract; :meth:`search` is not to be overriden, so we can pick any
# (lightweight and easily cleaned) concrete implementing class


async def test_search_dum_checks():
    "Collection of not that bright tests for search."
    store = msgstore.MemoryMessageStoreFactory().get_store("a")
    await store.start()

    # empty store
    assert await store.search() == [], "search without group_by should be a list"
    assert await store.search(group_by="state") == {}, "search with group_by should be a dict"

    await store.store(Message(payload=0))

    # still supported for now (this test is not contractual)
    await store.search(start_dt="2002-12")
    await store.search(end_dt="2002-123 17:42")

    # broken time spans
    try:
        await store.search(start_dt=datetime(5555, 1, 1), end_dt=datetime(5555, 1, 1))
    except BaseException:
        pass
    else:
        raise AssertionError("search should have not accepted parameters (same dt)")
    try:
        await store.search(start_dt=datetime(8888, 1, 1), end_dt=datetime(2222, 1, 1))
    except BaseException:
        pass
    else:
        raise AssertionError("search should have not accepted parameters (backward)")


async def test_search_hashtag_nofilter():
    "Searches with no params are expected to return everything."
    store = msgstore.MemoryMessageStoreFactory().get_store("a")
    await store.start()

    list_ids = [await store.store(Message(payload=char)) for char in "123546798"]
    ids = set(list_ids)
    # sanity check that shouldn't be necessary; but this invarient is crucial for the rest of the test
    assert len(ids) == 9, "sanity check oops; cannot test"
    # change a few messages' state
    await store.change_message_state(list_ids[3], Message.REJECTED)
    await store.change_message_state(list_ids[7], Message.ERROR)

    found = await store.search()
    assert isinstance(found, list), "search without group_by should be a list"
    assert {entry["id"] for entry in found} == ids, found

    # (remark: this is not a comprehensive `group_by` test! this test is
    # only concerned with the fact that every message stored is returned;
    # this is why we are fine with not caring about the actual groups)
    found = await store.search(group_by="state")
    assert isinstance(found, dict), "search with group_by should be a dict"
    assert {entry["id"] for group in found.values() for entry in group} == ids, found


async def test_search_count_and_start_id():
    "Tests `count` and `start_id`."
    store = msgstore.MemoryMessageStoreFactory().get_store("a")
    await store.start()

    # make a bunch of messages with increasing timestamps (because we'll be ordering by timestamp)
    msgs = [Message(payload=char) for char in "123546798"]
    msg = msgs[0]
    last_dt = msg.timestamp
    for msg in msgs[1:]:
        last_dt += timedelta(1)
        msg.timestamp = last_dt
    del msg
    ids = [await store.store(msg) for msg in msgs]

    async def tester(
        count: int,
        start_id: str | None,
        direction: Literal["+", "-"],  # easier to read at call site than True/False
        expect_or_except: slice | type[BaseException],
    ):
        "a tester walks into a bar- runs into a bar- crawls into a bar-"
        try:
            found = await store.search(
                count=count,
                start_id=start_id,
                order_by="-timestamp" if "-" == direction else "timestamp",
            )

        except BaseException as rose:
            if isinstance(expect_or_except, slice):
                raise  # were not expecting an exception
            assert isinstance(rose, expect_or_except), expect_or_except
            return

        assert isinstance(expect_or_except, slice)
        assert isinstance(found, list)  # (at this point, this is mostly for type hints)
        expect = ids[expect_or_except]
        if "-" == direction:
            expect.reverse()
        assert [entry["id"] for entry in found] == expect, found

    # big enough of a count should get all of them
    await tester(42, None, "+", slice(9))
    # count of zero
    await tester(0, None, "+", slice(0))
    # smaller count should return begining (resp. ending) if non reversed (resp. reversed)
    await tester(4, None, "+", slice(4))  # .    [----     ]
    await tester(4, None, "-", slice(5, 9))  # . [     ----]
    # same idea but starting at a message
    await tester(3, ids[3], "+", slice(4, 7))  # [    |--- ]
    await tester(3, ids[4], "-", slice(1, 4))  # [ ---|    ]
    # same again but with less results than count
    await tester(3, ids[6], "+", slice(7, 9))  # [      |--]
    await tester(3, ids[2], "-", slice(0, 2))  # [--|      ]
    # 'out of range' start_id should throw
    # (we use a made-up id which for this function acts the same as an existing but out of range id)
    await tester(3, "$#!@", "+", ValueError)  # |[         ]


async def test_search_count_with_filter():
    "Tests `count` when a filter drops entries: the scan goes on until `count` entries match."
    store = msgstore.MemoryMessageStoreFactory().get_store("a")
    await store.start()

    # increasing timestamps (because we'll be ordering by timestamp); only the "o" ones match
    msgs = [Message(payload=char) for char in "-oo-oo-oo"]
    last_dt = msgs[0].timestamp
    for msg in msgs[1:]:
        last_dt += timedelta(1)
        msg.timestamp = last_dt
    ids = [await store.store(msg) for msg in msgs]

    async def found_ids(**search_kwargs: Any):
        found = await store.search(text="o", **search_kwargs)
        assert isinstance(found, list)  # (mostly for type hints)
        return [entry["id"] for entry in found]

    # the first entry of the span does not match
    assert await found_ids(count=1) == [ids[1]]
    # one entry is still missing after the first read
    assert await found_ids(count=3) == [ids[1], ids[2], ids[4]]
    assert await found_ids(count=3, start_id=ids[2]) == [ids[4], ids[5], ids[7]]
    # same, reversed: the first entry of the span matches and must not come back twice
    assert await found_ids(count=3, order_by="-timestamp") == [ids[8], ids[7], ids[5]]


async def test_search_filter_order_group():
    "Test all of filtering/ordering/grouping"
    store = msgstore.MemoryMessageStoreFactory().get_store("a")
    await store.start()

    bunch: list[tuple[datetime, Any, dict[str, Any]]] = [
        (
            datetime(2000, 1, 1),
            "ayo",
            {"state": Message.PROCESSED, "one": "one", "two": ["ononn", "uouii"], "num": ["42"]},
        ),
        (
            datetime(2000, 1, 2),
            0,
            {"state": Message.ERROR, "one": ["not", "today", "!"], "two": ["okiuki", "-"], "num": ["15"]},
        ),
        (
            datetime(2000, 2, 1),
            True,
            {"state": Message.ERROR, "one": ["yesterday", "?", "one"], "num": ["12", "72"]},
        ),
        (
            datetime(2001, 1, 2),
            {9: 3 / 4},
            {"state": Message.REJECTED, "one": [], "num": ["notnum.. sad"]},
        ),
        (
            datetime(2001, 2, 1),
            ["payload", "is", "a", "list"],
            {"state": Message.PENDING, "one": [], "two": "ononn", "num": 37},
        ),
    ]
    # with other tests covering for edge cases, this one can be way less ceremonious
    ids: list[str] = []
    for timestamp, payload, meta in bunch:
        msg = Message(payload=payload)
        msg.timestamp = timestamp
        ids.append(await store._store(msg, meta))
    store._cached_total = len(ids)

    async def tester_filter(text: str | None, rtext: str | None, meta: dict[str, str], expect: set[int]):
        "a-"
        found = await store.search(text=text, rtext=rtext, meta=meta)
        assert isinstance(found, list)  # (at this point, this is mostly for type hints)
        assert {it["id"] for it in found} == {ids[k] for k in expect}, found

    async def tester_order(order_by: str, expect: list[int]):
        "tester-"
        found = await store.search(order_by=order_by)
        assert isinstance(found, list)  # (at this point, this is mostly for type hints)
        assert [it["id"] for it in found] == [ids[k] for k in expect], found

    async def tester_group(group_by: str, expect: dict[str, set[int]]):
        "walks-"
        found = await store.search(group_by=group_by)
        assert isinstance(found, dict)  # (at this point, this is mostly for type hints)
        ex = {g: {ids[k] for k in s} for g, s in expect.items()}
        assert {g: {it["id"] for it in l} for g, l in found.items()} == ex, found

    await tester_filter("ay", None, {}, {0, 4})
    await tester_filter(None, "\\d", {}, {1, 3})
    await tester_filter(None, None, {"exact_one": "one"}, {0, 2})
    await tester_filter(None, None, {"text_one": "day"}, {1, 2})
    await tester_filter(None, None, {"rtext_two": "(.).{2}\\1"}, {0, 1, 4})
    # this start/end range is inclusive (idk y i did that...)
    await tester_filter(None, None, {"start_num": "17"}, {0, 2, 4})
    await tester_filter(None, None, {"end_num": "17"}, {1, 2})
    # multiple filters combine with logical 'and'
    await tester_filter(",", None, {"exact_one": "one"}, set())
    await tester_filter(None, None, {"text_one": "day", "start_num": "22"}, {2}),
    # filter on multiple meta values (a list) is an implicit logical 'or';
    # specifying a range via start+end, with the message having ['12', '72']:
    # * what you might be expecting:
    #     12  [40   60]  72   -> not in
    # * what it's actually doing:
    #     12  [40   60   72   -> yes above
    #     12   40   60]  72   -> yes below
    #                           `> yes in
    await tester_filter(None, None, {"start_num": "40", "end_num": "60"}, {0, 2}),

    await tester_order("timestamp", [0, 1, 2, 3, 4])
    # not that these are not sorted by severity but alphabetically
    # (then by timestamp because stable sort)
    await tester_order("state", [1, 2, 4, 0, 3])
    await tester_order("meta_one", [3, 4, 1, 0, 2])
    await tester_order("-meta_one", [2, 0, 1, 4, 3])

    await tester_group(
        "state",
        {
            Message.ERROR: {1, 2},
            Message.PENDING: {4},
            Message.PROCESSED: {0},
            Message.REJECTED: {3},
        },
    )
    await tester_group(
        "meta_two",
        {
            "": {2, 3},
            "ononn": {0, 4},
            "okiuki": {1},
        },
    )


# the search tests below are about days, which each store class handles
# its own way: they run on every one of them


async def _store_days(store: MessageStore, days: list[str]) -> list[str]:
    """Store one message per character (its payload), one string of
    `days` per day; an empty string leaves its day without any message.

    :return: The ids, in time order.
    """
    ids: list[str] = []
    for day, payloads in enumerate(days):
        for hour, payload in enumerate(payloads):
            msg = Message(payload=payload)
            # (the days run over the end of a month)
            msg.timestamp = datetime(2001, 2, 26, 8) + timedelta(days=day, hours=hour)
            ids.append(await store.store(msg))
    return ids


async def _search_ids(store: MessageStore, **search_kwargs: Any) -> list[str]:
    ":return: The ids of what a search without `group_by` finds, in order."
    found = await store.search(**search_kwargs)
    assert isinstance(found, list)  # (mostly for type hints)
    return [entry["id"] for entry in found]


async def test_search_pages_across_days(factory: MessageStoreFactory):
    "Paging with `count` and `start_id` goes through every day, in both directions."
    store = factory.get_store("a")
    await store.start()

    # 14 messages, none on the 4th day
    ids = await _store_days(store, ["abc", "de", "fghij", "", "k", "lmn"])

    async def pages(count: int, order_by: str) -> list[list[str]]:
        "the pages of a caller that goes on until one comes back short"
        got: list[list[str]] = []
        start_id = None
        # (no more pages than messages: a search that does not move on fails the test, it does not hang it)
        for _ in ids:
            page = await _search_ids(store, count=count, start_id=start_id, order_by=order_by)
            got.append(page)
            if len(page) < count:
                break
            start_id = page[-1]
        return got

    # pages end inside a day (4), with a day (5: the first one) or with the store (7)
    assert await pages(4, "timestamp") == [ids[0:4], ids[4:8], ids[8:12], ids[12:14]]
    assert await pages(5, "timestamp") == [ids[0:5], ids[5:10], ids[10:14]]
    assert await pages(7, "timestamp") == [ids[0:7], ids[7:14], []]
    # same, reversed (4: the first page ends with a day)
    ids.reverse()
    assert await pages(4, "-timestamp") == [ids[0:4], ids[4:8], ids[8:12], ids[12:14]]
    assert await pages(5, "-timestamp") == [ids[0:5], ids[5:10], ids[10:14]]
    assert await pages(7, "-timestamp") == [ids[0:7], ids[7:14], []]


async def test_search_start_id_inside_day(factory: MessageStoreFactory):
    "`start_id` may be anywhere in its day: the search goes on right after it."
    store = factory.get_store("a")
    await store.start()

    ids = await _store_days(store, ["abc", "defg", "h", "ij"])

    # the rest of its day, then the days after
    assert await _search_ids(store, start_id=ids[4]) == ids[5:]
    assert await _search_ids(store, start_id=ids[4], count=1) == ids[5:6]
    assert await _search_ids(store, start_id=ids[4], count=4) == ids[5:9]
    # reversed: what comes before it in its day, then the days before
    assert await _search_ids(store, start_id=ids[5], order_by="-timestamp") == ids[4::-1]
    assert await _search_ids(store, start_id=ids[5], order_by="-timestamp", count=3) == ids[4:1:-1]
    # the last one of its day (reversed: the first one): the next day comes
    assert await _search_ids(store, start_id=ids[6], count=2) == ids[7:9]
    assert await _search_ids(store, start_id=ids[3], order_by="-timestamp", count=2) == ids[2:0:-1]
    # nothing comes after the last one of the store, and nothing is found when nothing is asked
    assert await _search_ids(store, start_id=ids[9]) == []
    assert await _search_ids(store, start_id=ids[0], order_by="-timestamp") == []
    assert await _search_ids(store, start_id=ids[4], count=0) == []

    # an id that names no stored message throws, even when nothing is asked: one that
    # never was, one whose day keeps other messages, one whose day is left without any
    # (and the error tells which id)
    await store.delete(ids[4])
    await store.delete(ids[7])
    for gone in ("$#!@", ids[4], ids[7]):
        for count in (3, 0):
            with pytest.raises(ValueError) as refusal:
                await store.search(start_id=gone, count=count)
            assert gone in str(refusal.value)


async def test_search_filter_across_days(factory: MessageStoreFactory):
    "A filter that drops whole days still fills its page from the days after."
    store = factory.get_store("a")
    await store.start()

    # only the "o" ones match: none on the 2nd and 4th days
    ids = await _store_days(store, ["o-o", "---", "-o", "--", "oo-o"])
    matching = [ids[k] for k in (0, 2, 7, 10, 11, 13)]

    assert await _search_ids(store, text="o") == matching
    assert await _search_ids(store, text="o", count=4) == matching[:4]
    assert await _search_ids(store, text="o", count=2, start_id=matching[1]) == matching[2:4]
    # (`start_id` itself needs not match)
    assert await _search_ids(store, text="o", count=2, start_id=ids[4]) == matching[2:4]
    # same, reversed
    assert await _search_ids(store, text="o", count=4, order_by="-timestamp") == matching[:1:-1]
    assert await _search_ids(
        store, text="o", count=2, start_id=matching[3], order_by="-timestamp"
    ) == [matching[2], matching[1]]


async def test_search_count_then_order_across_days(factory: MessageStoreFactory):
    "`count` picks entries in time order through the days; only then are they sorted or grouped."
    store = factory.get_store("a")
    await store.start()

    ids = await _store_days(store, ["ab", "cd", "ef"])
    await store.change_message_state(ids[0], Message.PROCESSED)
    await store.change_message_state(ids[1], Message.ERROR)
    await store.change_message_state(ids[3], Message.ERROR)
    await store.change_message_state(ids[4], Message.REJECTED)

    # (states are sorted alphabetically; with the same state, the walk order is kept)
    assert await _search_ids(store, count=3, order_by="state") == [ids[1], ids[2], ids[0]]
    assert await _search_ids(store, count=5, order_by="state") == [ids[k] for k in (1, 3, 2, 0, 4)]
    assert await _search_ids(store, count=3, order_by="-state") == [ids[4], ids[5], ids[3]]
    assert await _search_ids(store, count=5, order_by="-state") == [ids[k] for k in (4, 5, 2, 3, 1)]

    found = await store.search(count=4, group_by="state")
    assert isinstance(found, dict)  # (mostly for type hints)
    assert {group: [entry["id"] for entry in entries] for group, entries in found.items()} == {
        Message.PROCESSED: [ids[0]],
        Message.ERROR: [ids[1], ids[3]],
        Message.PENDING: [ids[2]],
    }

    # a filter on a meta, from one day to another
    in_error = {"exact_state": Message.ERROR}
    assert await _search_ids(store, meta=in_error, count=1, start_id=ids[1]) == [ids[3]]
    assert await _search_ids(store, meta=in_error, count=1, order_by="-timestamp") == [ids[3]]


async def test_search_span_inside_days(factory: MessageStoreFactory):
    "`start_dt` and `end_dt` cut the first and the last day, whatever the direction."
    store = factory.get_store("a")
    await store.start()

    # each day: messages at 08:00, 09:00...
    ids = await _store_days(store, ["abc", "de", "fgh"])
    # from the 2nd message of the first day (bound included)
    # to the last message of the last day (bound excluded)
    span = {"start_dt": datetime(2001, 2, 26, 9), "end_dt": datetime(2001, 2, 28, 10)}

    assert await _search_ids(store, **span) == ids[1:7]
    assert await _search_ids(store, **span, order_by="-timestamp") == ids[6:0:-1]
    assert await _search_ids(store, **span, count=2) == ids[1:3]
    assert await _search_ids(store, **span, count=2, order_by="-timestamp") == ids[6:4:-1]
    assert await _search_ids(store, **span, start_id=ids[2]) == ids[3:7]
    assert await _search_ids(store, **span, start_id=ids[5], order_by="-timestamp") == ids[4:0:-1]
    # a single bound
    assert await _search_ids(store, start_dt=span["start_dt"]) == ids[1:]
    assert await _search_ids(store, end_dt=span["end_dt"], order_by="-timestamp") == ids[6::-1]
    # both bounds in the same day
    assert await _search_ids(store, start_dt=datetime(2001, 2, 28, 9), end_dt=span["end_dt"]) == [ids[6]]
    # bounds at midnight
    assert await _search_ids(store, start_dt=datetime(2001, 2, 27), end_dt=datetime(2001, 2, 28)) == ids[3:5]

    # a `start_id` out of the span throws, and the error tells
    # which id: left out of the first day, of the last day
    for start_id in (ids[0], ids[7]):
        with pytest.raises(ValueError) as refusal:
            await store.search(**span, start_id=start_id)
        assert start_id in str(refusal.value)
    # or in a day the span has nothing of
    with pytest.raises(ValueError) as refusal:
        await store.search(start_dt=datetime(2001, 2, 27), start_id=ids[0])
    assert ids[0] in str(refusal.value)


async def test_search_day_edges(factory: MessageStoreFactory):
    "A message at midnight is of the day that begins, the one right before it of the day that ends."
    store = factory.get_store("a")
    await store.start()

    midnights = [datetime(2001, 2, 27), datetime(2001, 2, 28), datetime(2001, 3, 1)]
    ids: list[str] = []
    for midnight in midnights:
        for timestamp in (midnight - timedelta(microseconds=1), midnight):
            msg = Message()
            msg.timestamp = timestamp
            ids.append(await store.store(msg))

    assert await _search_ids(store) == ids
    assert await _search_ids(store, order_by="-timestamp") == ids[::-1]
    # one day, from its midnight to the next one
    assert await _search_ids(store, start_dt=midnights[0], end_dt=midnights[1]) == ids[1:3]
    assert await _search_ids(store, start_dt=midnights[1], end_dt=midnights[2]) == ids[3:5]
    # from one day to the next, and back
    assert await _search_ids(store, start_id=ids[2], count=2) == ids[3:5]
    assert await _search_ids(store, start_id=ids[3], count=2, order_by="-timestamp") == ids[2:0:-1]


async def test_search_page_stays_in_its_days(monkeypatch: pytest.MonkeyPatch):
    """A page costs the days it takes entries from, not the whole span:
    the file store lists and reads no other day folder, and a search
    with `start_id` begins at the day of that id.
    """
    with TemporaryDirectory() as tmpdir:
        store = msgstore.FileMessageStoreFactory(tmpdir).get_store("a")
        await store.start()

        # 2 messages a day: 26, 27 and 28 of February, 1, 2 and 3 of March
        ids = await _store_days(store, ["ab", "cd", "ef", "gh", "ij", "kl"])

        listed: list[Path] = []  # the folders whose content was listed
        read: set[Path] = set()  # the folders a file was opened in
        path_iterdir = Path.iterdir
        path_open = Path.open

        def spy_iterdir(path: Path):
            listed.append(path)
            return path_iterdir(path)

        def spy_open(path: Path, *args: Any, **kwargs: Any):
            read.add(path.parent)
            return path_open(path, *args, **kwargs)

        monkeypatch.setattr(Path, "iterdir", spy_iterdir)
        monkeypatch.setattr(Path, "open", spy_open)

        async def tester(expect: list[str], expect_listed: list[str], expect_read: list[str], **search: Any):
            "a tester walks into a bar- runs into a bar- crawls into a bar-"
            listed.clear()
            read.clear()
            assert await _search_ids(store, **search) == expect
            assert listed == [store.base_path / day for day in expect_listed]
            assert read == {store.base_path / day for day in expect_read}

        # a page that ends inside the 2nd day
        await tester(ids[0:3], ["2001/02/26", "2001/02/27"], ["2001/02/26", "2001/02/27"], count=3)
        # a page that ends with the 2nd day: the 3rd one is not even listed
        await tester(ids[0:4], ["2001/02/26", "2001/02/27"], ["2001/02/26", "2001/02/27"], count=4)
        # reversed: from the last day down
        await tester(
            ids[:8:-1],
            ["2001/03/03", "2001/03/02"],
            ["2001/03/03", "2001/03/02"],
            count=3,
            order_by="-timestamp",
        )
        # after the last message of the 3rd day: that day is listed
        # to find the id in it, the days before it are left alone
        await tester(
            ids[6:9],
            ["2001/02/28", "2001/03/01", "2001/03/02"],
            ["2001/03/01", "2001/03/02"],
            count=3,
            start_id=ids[5],
        )
        # reversed: the days after the one of `start_id` are left alone
        await tester(
            ids[5:2:-1],
            ["2001/03/01", "2001/02/28", "2001/02/27"],
            ["2001/02/28", "2001/02/27"],
            count=3,
            start_id=ids[6],
            order_by="-timestamp",
        )
        # nothing asked: nothing listed, nothing read
        await tester([], [], [], count=0)


async def test_search_file_store_days_from_elsewhere(tmp_path: Path):
    """The file store keeps to the time of its first and of its last
    message, as it knows them, when a bound of the span is missing. Day
    folders that came from elsewhere (another process, a backup that was
    restored) out of these are searched as the others when the bounds
    given reach them.
    """
    store = msgstore.FileMessageStoreFactory(tmp_path).get_store("a")
    await store.start()
    # 27 and 28 of February, 1 of March
    ids = await _store_days(store, ["", "a", "b", "c"])

    # another process: 2 days before the ones the store knows of, 2 days after
    elsewhere = msgstore.FileMessageStoreFactory(tmp_path).get_store("a")
    await elsewhere.start()
    before_ids: list[str] = []
    after_ids: list[str] = []
    for timestamp in (datetime(2001, 2, 24, 8), datetime(2001, 2, 25, 8)):
        msg = Message()
        msg.timestamp = timestamp
        before_ids.append(await elsewhere.store(msg))
    for timestamp in (datetime(2001, 3, 3, 8), datetime(2001, 3, 4, 8)):
        msg = Message()
        msg.timestamp = timestamp
        after_ids.append(await elsewhere.store(msg))
    every = [*before_ids, *ids, *after_ids]

    span = {"start_dt": datetime(2001, 2, 20), "end_dt": datetime(2001, 3, 10)}
    assert await _search_ids(store, **span) == every
    assert await _search_ids(store, **span, order_by="-timestamp") == every[::-1]
    assert await _search_ids(store, **span, count=1) == every[:1]
    assert await _search_ids(store, **span, count=1, order_by="-timestamp") == every[-1:]
    assert await _search_ids(store, **span, count=3, start_id=every[0]) == every[1:4]
    reverse = {"order_by": "-timestamp"}
    assert await _search_ids(store, **span, count=3, start_id=every[6], **reverse) == every[5:2:-1]
    # a span that cuts the first and the last of these days
    assert await _search_ids(
        store, start_dt=datetime(2001, 2, 24, 9), end_dt=datetime(2001, 3, 4, 8)
    ) == every[1:6]
    # a missing bound is the first or the last message the store knows of
    assert await _search_ids(store, start_dt=span["start_dt"]) == [*before_ids, *ids]
    assert await _search_ids(store, end_dt=span["end_dt"]) == [*ids, *after_ids]
    assert await _search_ids(store) == ids
    # and a span that is all out of what the store knows of finds nothing
    assert await _search_ids(store, start_dt=datetime(2001, 3, 2), end_dt=span["end_dt"]) == []
    assert await _search_ids(store, start_dt=span["start_dt"], end_dt=datetime(2001, 2, 26)) == []


async def test_span_select_day_folder_gone_meanwhile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """The file store lists a span one day folder after the other: one
    that is removed meanwhile (the `purge` command runs beside the
    server) has nothing to give, and does not fail the listing.
    """
    store = msgstore.FileMessageStoreFactory(tmp_path).get_store("a")
    await store.start()
    # 26, 27 and 28 of February
    ids = await _store_days(store, ["a", "b", "c"])
    await store.change_message_state(ids[2], Message.PROCESSED)

    path_iterdir = Path.iterdir

    def iterdir_then_purge(path: Path):
        listing = list(path_iterdir(path))
        # once the first day is listed, the second one goes
        if path == store.base_path / "2001/02/26":
            shutil.rmtree(store.base_path / "2001/02/27")
        return iter(listing)

    monkeypatch.setattr(Path, "iterdir", iterdir_then_purge)

    metas = await store.get_message_metas(datetime(2001, 2, 26), datetime(2001, 3, 1))

    assert [meta["state"] for meta in metas] == [Message.PENDING, Message.PROCESSED]
    assert not (store.base_path / "2001/02/27").exists()


async def test_get_message_metas_skips_corrupt_meta():
    """A lost or truncated `.meta` sidecar must not sink the whole span
    query (it would 500 every /metrics range query for that channel).
    """
    with TemporaryDirectory() as tmpdir:
        store = msgstore.FileMessageStoreFactory(tmpdir).get_store("a")
        await store.start()

        msgs = [Message(payload=char) for char in "abc"]
        first_dt = msgs[0].timestamp
        for shift, msg in enumerate(msgs[1:], start=1):
            msg.timestamp = first_dt + timedelta(shift)
        ids = [await store.store(msg) for msg in msgs]

        assert len(await store.get_message_metas()) == 3

        # a lost sidecar (LookupError) and a crash-truncated one (JSONDecodeError)
        store._id2file(ids[0]).with_suffix(".meta").unlink()
        store._id2file(ids[1]).with_suffix(".meta").write_text('{"state": "pen')

        metas = await store.get_message_metas()
        assert [m["state"] for m in metas] == [Message.PENDING]


# the purge tests below run on every store class: what a purge does is
# the same for all of them, each one with its own primitives

# `_store_days` begins on the 26th of February 2001: with 2 days kept, a
# purge at `_PURGE_NOW` takes the 26th and the 27th, and leaves the 28th
_PURGE_NOW = datetime(2001, 3, 2, 12)
_PURGE_KEEP = timedelta(days=2)


def _with_purge(factory: MessageStoreFactory, **kwargs: Any) -> MessageStoreFactory:
    ":return: The factory of the test built again, with a purge policy (see the `factory` fixture)."
    return getattr(factory, "_re_init_new_tg__testtest")(**kwargs)


async def _stored_ids(store: MessageStore) -> list[str]:
    ":return: The ids of what the store really holds, in time order; no message is read."
    # (as per contract, no span selection on an empty store)
    return await store._span_select(None, None) if await store._total() else []


def _journal_lines(day_file: Path) -> list[dict[str, Any]]:
    ":return: The lines of a journal file, read the way anybody would."
    with gzip.open(day_file, "rt") as f:
        return [json.loads(line) for line in f]


def _tree(path: Path) -> list[str]:
    ":return: Everything under a folder."
    return sorted(child.relative_to(path).as_posix() for child in path.rglob("*"))


@pytest.mark.parametrize(
    "keep_messages, now",
    [
        (timedelta(days=2), datetime(2001, 3, 2, 12)),
        (relativedelta(months=1), datetime(2001, 3, 28, 12)),
    ],
)
async def test_purge_whole_days(factory: MessageStoreFactory, keep_messages: Any, now: datetime):
    """Days go as a whole, the ones before the day of `now - keep_messages`,
    whatever the state of their messages.
    """
    factory = _with_purge(factory, purge={"keep_messages": keep_messages})
    store = factory.get_store("a")
    await store.start()

    # 26, 27 and 28 of February, 1 of March
    ids = await _store_days(store, ["abc", "de", "fg", "h"])
    # the last instant that goes, the first one that stays
    for timestamp in (datetime(2001, 2, 27, 23, 59, 59, 999999), datetime(2001, 2, 28)):
        msg = Message()
        msg.timestamp = timestamp
        ids.append(await store.store(msg))
    last_gone, first_kept = ids[8:]
    for id, state in zip(ids, (Message.PROCESSED, Message.ERROR, Message.REJECTED, Message.WAIT_RETRY)):
        await store.change_message_state(id, state)

    report = await store.purge(now=now)

    assert report == {
        "before": date(2001, 2, 28),
        "purged": {date(2001, 2, 26): 3, date(2001, 2, 27): 3},
        "journaled": False,
        "journal_expired": [],
        "journal_deleted": None,
        "errors": [],
    }
    assert await _stored_ids(store) == [first_kept, *ids[5:8]]
    assert await store.total() == 4
    for id in (*ids[:5], last_gone):
        with pytest.raises(LookupError):
            await store.get(id)
    # what is left is as it was
    assert await _search_ids(store) == [first_kept, *ids[5:8]]

    # nothing more to purge
    assert (await store.purge(now=now))["purged"] == {}
    assert await store.total() == 4


async def test_purge_needs_keep_messages(factory: MessageStoreFactory):
    "A store is purged as soon as its policy has `keep_messages`, and not before."
    factory = _with_purge(factory, purge_by_store={"own": {"keep_messages": _PURGE_KEEP}})
    assert factory.purge_policy("own") == {"keep_messages": _PURGE_KEEP}
    assert factory.purge_policy("other") == {}

    own = factory.get_store("own")
    other = factory.get_store("other")
    await own.start()
    await other.start()
    own_ids = await _store_days(own, ["a", "b", "c"])
    other_ids = await _store_days(other, ["a", "b", "c"])

    assert (await own.purge(now=_PURGE_NOW))["purged"] == {date(2001, 2, 26): 1, date(2001, 2, 27): 1}
    assert await _stored_ids(own) == own_ids[2:]

    assert await other.purge(now=_PURGE_NOW) == {
        "before": None,
        "purged": {},
        "journaled": False,
        "journal_expired": [],
        "journal_deleted": None,
        "errors": [],
    }
    assert await _stored_ids(other) == other_ids


async def test_purge_store_policy_over_default(factory: MessageStoreFactory):
    "The policy of a store goes over the default one, key by key."
    factory = _with_purge(
        factory,
        purge={"keep_messages": _PURGE_KEEP, "keep_journal": timedelta(days=9)},
        purge_by_store={"long": {"keep_messages": relativedelta(years=1)}},
    )
    assert factory.purge_policy("long") == {
        "keep_messages": relativedelta(years=1),
        "keep_journal": timedelta(days=9),
    }
    assert factory.purge_policy("other") == {"keep_messages": _PURGE_KEEP, "keep_journal": timedelta(days=9)}

    long = factory.get_store("long")
    other = factory.get_store("other")
    await long.start()
    await other.start()
    long_ids = await _store_days(long, ["a", "b", "c"])
    other_ids = await _store_days(other, ["a", "b", "c"])

    long_report = await long.purge(now=_PURGE_NOW)
    assert long_report["before"] == date(2000, 3, 2)
    assert long_report["purged"] == {}
    assert await _stored_ids(long) == long_ids

    assert (await other.purge(now=_PURGE_NOW))["purged"] == {date(2001, 2, 26): 1, date(2001, 2, 27): 1}
    assert await _stored_ids(other) == other_ids[2:]


@pytest.mark.parametrize("factory", TESTED_PERSISTENT_STORE_FACTORIES, indirect=True, ids=lambda p: p[0])
async def test_purge_persistence(factory: MessageStoreFactory):
    "Purge, shutdown, reboot: what was purged is gone for good."
    factory = _with_purge(factory, purge={"keep_messages": _PURGE_KEEP})
    store = factory.get_store("a")
    await store.start()
    ids = await _store_days(store, ["ab", "c", "d"])

    await store.purge(now=_PURGE_NOW)
    await store.stop()
    del store

    factory = _with_purge(factory)
    store = factory.get_store("a")
    await store.start()

    assert await store.total() == 1
    assert await _search_ids(store) == ids[3:]


async def test_purge_null_store():
    "A null store has nothing to purge, and says so."
    factory = msgstore.NullMessageStoreFactory(purge={"keep_messages": timedelta(0)})
    store = factory.get_store("a")
    await store.start()
    await store.store(Message())

    report = await store.purge(now=_PURGE_NOW)

    assert report["before"] == date(2001, 3, 2)
    assert report["purged"] == {}
    assert report["errors"] == []


async def test_purge_journal(factory: MessageStoreFactory, tmp_path: Path):
    """A journaled store leaves one line per purged message in the file
    of its day: the id, the timestamp, the state as it was, and of the
    store meta only what the policy names, some of it as mere presence.
    """
    factory = _with_purge(
        factory,
        journal_path=tmp_path,
        purge={"keep_messages": _PURGE_KEEP},
        purge_by_store={
            "a": {"journal_keys": ["finess", "category"], "journal_presence_keys": ["ins", "ipp"]},
        },
    )
    store = factory.get_store("a")
    plain = factory.get_store("plain")
    await store.start()
    await plain.start()

    # 26, 27 and 28 of February
    ids = await _store_days(store, ["abc", "d", "e"])
    await _store_days(plain, ["a"])
    await store.update_message_meta_infos(
        ids[0],
        {
            "state": Message.PROCESSED,
            "finess": ["0123"],
            "category": ["cr", "letter"],
            "ins": ["1234567890"],
            "unnamed": ["not for the journal"],
        },
    )
    # (`ipp`: the second value is the one that is not empty)
    await store.update_message_meta_infos(
        ids[1], {"state": Message.ERROR, "finess": ["0456"], "ins": [""], "ipp": ["", "77"]}
    )
    # (values that did not go through `BaseNode.store_meta`: not in a list)
    await store.update_message_meta_infos(ids[2], {"category": "cr", "ins": "1234567890", "ipp": ""})
    await store.change_message_state(ids[3], Message.REJECTED)
    timestamps = [entry["message"].timestamp_str() for entry in await store.get_many(ids)]
    assert timestamps[0] == "2001-02-26T08:00:00.000000Z"

    report = await store.purge(now=_PURGE_NOW)

    assert report == {
        "before": date(2001, 2, 28),
        "purged": {date(2001, 2, 26): 3, date(2001, 2, 27): 1},
        "journaled": True,
        "journal_expired": [],
        "journal_deleted": None,
        "errors": [],
    }
    assert await _stored_ids(store) == ids[4:]
    assert await store.total() == 1

    # one file per purged day and nothing else, no temporary file either
    assert _tree(tmp_path) == ["a", "a/2001", "a/2001/02", "a/2001/02/26.jsonl.gz", "a/2001/02/27.jsonl.gz"]
    lines = _journal_lines(tmp_path / "a/2001/02/26.jsonl.gz")
    assert lines == [
        {
            "id": ids[0],
            "timestamp": timestamps[0],
            "state": Message.PROCESSED,
            "meta": {"finess": ["0123"], "category": ["cr", "letter"], "ins": ["1"], "ipp": [""]},
        },
        {
            "id": ids[1],
            "timestamp": timestamps[1],
            "state": Message.ERROR,
            "meta": {"finess": ["0456"], "ins": [""], "ipp": ["1"]},
        },
        {
            "id": ids[2],
            "timestamp": timestamps[2],
            "state": Message.PENDING,
            "meta": {"category": "cr", "ins": ["1"], "ipp": [""]},
        },
    ]
    assert [list(line) for line in lines] == [["id", "timestamp", "state", "meta"]] * 3
    assert _journal_lines(tmp_path / "a/2001/02/27.jsonl.gz") == [
        {
            "id": ids[3],
            "timestamp": timestamps[3],
            "state": Message.REJECTED,
            "meta": {"ins": [""], "ipp": [""]},
        },
    ]

    # the journal of the store gives the same: its days, the lines of a day
    journal = store.journal
    assert journal is not None
    assert journal.path == tmp_path / "a"
    assert journal.day_file(date(2001, 2, 26)) == tmp_path / "a/2001/02/26.jsonl.gz"
    assert journal.days(None, None) == [date(2001, 2, 26), date(2001, 2, 27)]
    assert journal.days(datetime(2001, 2, 27), None) == [date(2001, 2, 27)]
    assert journal.days(None, datetime(2001, 2, 27)) == [date(2001, 2, 26)]
    assert journal.days(datetime(2001, 2, 26, 23), datetime(2001, 2, 27, 0, 0, 1)) == [
        date(2001, 2, 26),
        date(2001, 2, 27),
    ]
    assert journal.days(datetime(2001, 2, 28), None) == []
    assert journal.read_day(date(2001, 2, 26)) == lines
    assert journal.read_day(date(2001, 2, 28)) == []


async def test_purge_loads_no_message(
    factory: MessageStoreFactory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    "A journal line is made of the store meta and of the id: no message is read, let alone its payload."
    factory = _with_purge(
        factory,
        journal_path=tmp_path,
        purge={"keep_messages": _PURGE_KEEP, "journal_keys": ["finess"]},
    )
    store = factory.get_store("a")
    await store.start()
    ids = await _store_days(store, ["abc", "d", "e"])

    def no_message(*args: Any, **kwargs: Any):
        raise AssertionError("a message was read")

    for name in ("_get_message", "get", "get_many"):
        monkeypatch.setattr(store, name, no_message)

    # the files the store itself opens (the file store has one per message, and one per meta)
    opened: list[Path] = []
    path_open = Path.open

    def spy_open(path: Path, *args: Any, **kwargs: Any):
        if tmp_path not in path.parents:
            opened.append(path)
        return path_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", spy_open)

    report = await store.purge(now=_PURGE_NOW)

    assert report["purged"] == {date(2001, 2, 26): 3, date(2001, 2, 27): 1}
    assert report["errors"] == []
    assert [path.suffix for path in opened if path.suffix != ".meta"] == []
    assert [line["id"] for line in _journal_lines(tmp_path / "a/2001/02/26.jsonl.gz")] == ids[:3]
    assert await _stored_ids(store) == ids[4:]


async def test_purge_journal_after_crash(
    factory: MessageStoreFactory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """The file of a day is written before the first message of that day
    is deleted, and a purge that finds the file completes it: a purge
    that died half way loses no line and leaves none twice.
    """
    factory = _with_purge(
        factory,
        journal_path=tmp_path,
        purge={"keep_messages": _PURGE_KEEP, "journal_keys": ["finess"]},
    )
    store = factory.get_store("a")
    await store.start()
    ids = await _store_days(store, ["abc"])
    day_file = tmp_path / "a/2001/02/26.jsonl.gz"

    # the purge dies when it gets to the second message
    delete = store._delete
    deleted: list[str] = []

    async def crashing_delete(id: str):
        if deleted:
            raise RuntimeError("crash")
        deleted.append(id)
        await delete(id)

    with monkeypatch.context() as patch:
        patch.setattr(store, "_delete", crashing_delete)
        with pytest.raises(RuntimeError):
            await store.purge(now=_PURGE_NOW)

    assert deleted == ids[:1]
    assert [line["id"] for line in _journal_lines(day_file)] == ids
    assert await _stored_ids(store) == ids[1:]
    assert await store.total() == 2

    # a message still in the store is journaled as the store has it now
    await store.update_message_meta_infos(ids[2], {"state": Message.ERROR, "finess": ["0123"]})

    # the next purge dies sooner, when the new file of the day is about to
    # take the place of the former one: that one is still there, whole
    # (and the new one was on disk already: what comes after the renaming is the deletion)
    os_fsync = os.fsync
    synced: list[int] = []

    def spy_fsync(fd: int):
        synced.append(fd)
        os_fsync(fd)

    def crashing_replace(src: Path, dst: Path):
        assert synced
        raise RuntimeError("crash")

    former = day_file.read_bytes()
    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", spy_fsync)
        patch.setattr(os, "replace", crashing_replace)
        with pytest.raises(RuntimeError):
            await store.purge(now=_PURGE_NOW)

    assert day_file.read_bytes() == former
    assert await _stored_ids(store) == ids[1:]
    # (what it was writing is no day of the journal, and is its own: no other process writes there)
    assert _tree(tmp_path / "a/2001/02") == ["26.jsonl.gz", f"26.jsonl.gz.{os.getpid()}.tmp"]
    assert store.journal.days(None, None) == [date(2001, 2, 26)]

    report = await store.purge(now=_PURGE_NOW)

    assert report["purged"] == {date(2001, 2, 26): 2}
    assert _journal_lines(day_file) == [
        {"id": ids[0], "timestamp": "2001-02-26T08:00:00.000000Z", "state": Message.PENDING, "meta": {}},
        {"id": ids[1], "timestamp": "2001-02-26T09:00:00.000000Z", "state": Message.PENDING, "meta": {}},
        {
            "id": ids[2],
            "timestamp": "2001-02-26T10:00:00.000000Z",
            "state": Message.ERROR,
            "meta": {"finess": ["0123"]},
        },
    ]
    assert _tree(tmp_path / "a/2001/02") == ["26.jsonl.gz"]
    assert await _stored_ids(store) == []
    assert await store.total() == 0


async def test_purge_journal_file_is_on_disk_first(
    factory: MessageStoreFactory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Before the first message of a day is deleted, the file of that day
    is on disk under its name: the file is synced, renamed, then its
    directory is synced, and so is the parent of each directory that had
    to be created.
    """
    journal_path = tmp_path / "journal"
    factory = _with_purge(
        factory,
        journal_path=journal_path,
        purge={"keep_messages": _PURGE_KEEP, "journal_keys": ["finess"]},
    )
    store = factory.get_store("a")
    await store.start()
    # 26, 27 and 28 of February
    ids = await _store_days(store, ["a", "b", "c"])

    def inode(file: Path | int) -> tuple[int, int]:
        "what tells a file or a directory, whatever its name is at the time"
        stat = os.stat(file)
        return stat.st_dev, stat.st_ino

    events: list[tuple[str, Any]] = []
    os_fsync = os.fsync
    os_replace = os.replace
    delete = store._delete

    def spy_fsync(fd: int):
        events.append(("fsync", inode(fd)))
        os_fsync(fd)

    def spy_replace(src: Path, dst: Path):
        events.append(("replace", dst))
        os_replace(src, dst)

    async def spy_delete(id: str):
        events.append(("delete", id))
        await delete(id)

    monkeypatch.setattr(os, "fsync", spy_fsync)
    monkeypatch.setattr(os, "replace", spy_replace)
    monkeypatch.setattr(store, "_delete", spy_delete)

    report = await store.purge(now=_PURGE_NOW)

    assert report["purged"] == {date(2001, 2, 26): 1, date(2001, 2, 27): 1}
    month_dir = journal_path / "a/2001/02"
    assert events == [
        ("fsync", inode(month_dir / "26.jsonl.gz")),
        ("replace", month_dir / "26.jsonl.gz"),
        # every directory of the journal is new, down from the one that was given for it
        ("fsync", inode(month_dir)),
        ("fsync", inode(journal_path / "a/2001")),
        ("fsync", inode(journal_path / "a")),
        ("fsync", inode(journal_path)),
        ("fsync", inode(tmp_path)),
        ("delete", ids[0]),
        # the next day: its directory was there
        ("fsync", inode(month_dir / "27.jsonl.gz")),
        ("replace", month_dir / "27.jsonl.gz"),
        ("fsync", inode(month_dir)),
        ("delete", ids[1]),
    ]


async def test_purge_keeps_message_without_readable_meta(
    factory: MessageStoreFactory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """A message of a journaled store that has no line to give, its meta
    being lost or unreadable, stays in the store and is reported; in a
    store that is not journaled it goes with the others.
    """
    factory = _with_purge(
        factory,
        journal_path=tmp_path,
        purge={"keep_messages": _PURGE_KEEP},
        purge_by_store={"journaled": {"journal_keys": ["finess"]}},
    )
    journaled = factory.get_store("journaled")
    plain = factory.get_store("plain")
    await journaled.start()
    await plain.start()
    # 26, 27 and 28 of February
    ids = await _store_days(journaled, ["abc", "d", "e"])
    plain_ids = await _store_days(plain, ["abc", "d", "e"])

    get_storemeta = journaled._get_storemeta

    async def lossy_get_storemeta(id: str):
        if id == ids[1]:
            raise LookupError("lost")
        if id == ids[3]:
            raise ValueError("garbage")
        return await get_storemeta(id)

    async def no_storemeta(id: str):
        raise LookupError("lost")

    monkeypatch.setattr(journaled, "_get_storemeta", lossy_get_storemeta)
    monkeypatch.setattr(plain, "_get_storemeta", no_storemeta)

    report = await journaled.purge(now=_PURGE_NOW)

    assert report["purged"] == {date(2001, 2, 26): 2, date(2001, 2, 27): 0}
    assert len(report["errors"]) == 2
    assert ids[1] in report["errors"][0] and "lost" in report["errors"][0]
    assert ids[3] in report["errors"][1] and "garbage" in report["errors"][1]
    assert await _stored_ids(journaled) == [ids[1], ids[3], ids[4]]
    assert await journaled.total() == 3
    # the others of the day have their line; a day that gave no line has no file
    assert _tree(tmp_path / "journaled") == ["2001", "2001/02", "2001/02/26.jsonl.gz"]
    lines = _journal_lines(tmp_path / "journaled/2001/02/26.jsonl.gz")
    assert [line["id"] for line in lines] == [ids[0], ids[2]]

    report = await plain.purge(now=_PURGE_NOW)

    assert report["purged"] == {date(2001, 2, 26): 3, date(2001, 2, 27): 1}
    assert report["errors"] == []
    assert await _stored_ids(plain) == plain_ids[4:]


async def test_purge_file_store_folders(tmp_path: Path):
    """The file store loses the folder of a day once every message of
    that day is purged, with whatever else was in it, then the month and
    the year left empty. A day that keeps a message stays as it is.
    """
    factory = msgstore.FileMessageStoreFactory(
        tmp_path / "store",
        journal_path=tmp_path / "journal",
        purge={"keep_messages": _PURGE_KEEP, "journal_keys": ["finess"]},
    )
    store = factory.get_store("a")
    await store.start()

    ids: list[str] = []
    for timestamp in (
        datetime(2000, 12, 30, 8),
        datetime(2001, 1, 15, 8),
        datetime(2001, 2, 26, 8),
        datetime(2001, 2, 26, 9),
        datetime(2001, 2, 26, 10),
        datetime(2001, 2, 27, 8),
        datetime(2001, 2, 28, 8),
    ):
        msg = Message()
        msg.timestamp = timestamp
        ids.append(await store.store(msg))
    # a meta that lost its message: no listing gives it
    (tmp_path / "store/a/2000/12/30/20001230_090000000000_cafe.meta").write_text('{"state": "pending"}')
    # messages that lost their meta (a crash while it was written: cut short, or left empty)
    store._id2file(ids[3]).with_suffix(".meta").write_text('{"state": "pen')
    store._id2file(ids[4]).with_suffix(".meta").write_text("")

    report = await store.purge(now=_PURGE_NOW)

    assert report["purged"] == {
        date(2000, 12, 30): 1,
        date(2001, 1, 15): 1,
        date(2001, 2, 26): 1,
        date(2001, 2, 27): 1,
    }
    assert len(report["errors"]) == 2
    assert ids[3] in report["errors"][0] and ids[4] in report["errors"][1]
    assert _tree(tmp_path / "store/a") == [
        "2001",
        "2001/02",
        "2001/02/26",
        f"2001/02/26/{ids[3]}",
        f"2001/02/26/{ids[3]}.meta",
        f"2001/02/26/{ids[4]}",
        f"2001/02/26/{ids[4]}.meta",
        "2001/02/28",
        f"2001/02/28/{ids[6]}",
        f"2001/02/28/{ids[6]}.meta",
    ]
    assert await store.total() == 3
    assert [line["id"] for line in _journal_lines(tmp_path / "journal/a/2001/02/26.jsonl.gz")] == [ids[2]]


async def test_purge_file_store_folders_without_message(tmp_path: Path):
    """Before the first day it keeps, a purge of the file store leaves no
    folder that holds no message: the day folders that a purge which
    died, or anything else, left behind, and the months and years that
    are empty. From that day on, it touches nothing.
    """
    factory = msgstore.FileMessageStoreFactory(tmp_path, purge={"keep_messages": _PURGE_KEEP})
    store = factory.get_store("a")
    emptied = factory.get_store("emptied")
    await store.start()
    await emptied.start()

    # the 28th of February: the first day that a purge at `_PURGE_NOW` keeps
    (kept_id,) = await _store_days(store, ["", "", "a"])
    for folder in (
        "1998",  # a year left empty
        "1999/05",  # a month left empty, alone in its year
        "2001/01/15",  # a day left empty
        "2001/02/26",  # a day that only holds a meta that lost its message
        "2001/03/01",  # the same ones, too recent to be looked at
        "2001/04",
        "2002",
    ):
        (tmp_path / "a" / folder).mkdir(parents=True)
    (tmp_path / "a/2001/02/26/20010226_090000000000_cafe.meta").write_text('{"state": "pending"}')
    # a store that has no message at all
    (tmp_path / "emptied/2000/12/30").mkdir(parents=True)
    kept = [
        "2001",
        "2001/02",
        "2001/02/28",
        f"2001/02/28/{kept_id}",
        f"2001/02/28/{kept_id}.meta",
        "2001/03",
        "2001/03/01",
        "2001/04",
        "2002",
    ]

    # (a dry run tells the same, and leaves everything)
    before = _tree(tmp_path)
    assert (await store.purge(now=_PURGE_NOW, dry_run=True))["purged"] == {}
    assert (await emptied.purge(now=_PURGE_NOW, dry_run=True))["purged"] == {}
    assert _tree(tmp_path) == before

    report = await store.purge(now=_PURGE_NOW)

    assert report["before"] == date(2001, 2, 28)
    assert report["purged"] == {}
    assert report["errors"] == []
    assert _tree(tmp_path / "a") == kept
    assert await store.total() == 1

    report = await emptied.purge(now=_PURGE_NOW)

    assert report["purged"] == {}
    assert _tree(tmp_path / "emptied") == []

    # later, the first day kept is the 1st of April: what is left then begins with that day
    report = await store.purge(now=datetime(2001, 4, 3, 12))

    assert report["before"] == date(2001, 4, 1)
    # (the empty day is now one that comes after the first message: it is told, as a day without any)
    assert report["purged"] == {date(2001, 2, 28): 1, date(2001, 3, 1): 0}
    assert _tree(tmp_path / "a") == ["2001", "2001/04", "2002"]


async def test_purge_file_store_day_from_elsewhere(tmp_path: Path):
    """A day folder that came after the last message the file store
    knows of (the server stored it while the `purge` command was
    starting) is purged as the others: its messages have their line in
    the journal before they go.
    """
    factory = msgstore.FileMessageStoreFactory(
        tmp_path / "store",
        journal_path=tmp_path / "journal",
        purge={"keep_messages": _PURGE_KEEP, "journal_keys": ["finess"]},
    )
    store = factory.get_store("a")
    await store.start()
    # the 26th of February
    ids = await _store_days(store, ["a"])

    # another process: a message of the 27th
    elsewhere = msgstore.FileMessageStoreFactory(tmp_path / "store").get_store("a")
    await elsewhere.start()
    msg = Message()
    msg.timestamp = datetime(2001, 2, 27, 8)
    late_id = await elsewhere.store(msg)

    report = await store.purge(now=_PURGE_NOW)

    assert report["purged"] == {date(2001, 2, 26): 1, date(2001, 2, 27): 1}
    assert report["errors"] == []
    assert [line["id"] for line in _journal_lines(tmp_path / "journal/a/2001/02/26.jsonl.gz")] == ids
    assert [line["id"] for line in _journal_lines(tmp_path / "journal/a/2001/02/27.jsonl.gz")] == [late_id]
    assert _tree(tmp_path / "store/a") == []


async def test_purge_expires_journal_months(factory: MessageStoreFactory, tmp_path: Path):
    """With `keep_journal`, the journal loses whole months: the ones that
    end before the day of `now - keep_journal`, by the date their path
    tells (every file here is of today); a year left empty goes too.
    """
    factory = _with_purge(
        factory,
        journal_path=tmp_path,
        purge={"keep_messages": timedelta(0), "journal_keys": ["finess"]},
        purge_by_store={"a": {"keep_journal": timedelta(days=30)}},
    )
    store = factory.get_store("a")
    forever = factory.get_store("forever")
    await store.start()
    await forever.start()
    for timestamp in (
        datetime(2000, 11, 30),
        datetime(2000, 12, 31),
        datetime(2001, 1, 31),
        datetime(2001, 2, 1),
    ):
        for a_store in (store, forever):
            msg = Message()
            msg.timestamp = timestamp
            await a_store.store(msg)

    # journal kept from the 31st of January on: December ends before, January does not
    report = await store.purge(now=datetime(2001, 3, 2, 12))

    assert sum(report["purged"].values()) == 4
    assert report["journal_expired"] == ["2000/11", "2000/12"]
    assert _tree(tmp_path / "a") == [
        "2001",
        "2001/01",
        "2001/01/31.jsonl.gz",
        "2001/02",
        "2001/02/01.jsonl.gz",
    ]

    # from the 1st of February on: January ends the day before; the store has nothing left to purge
    report = await store.purge(now=datetime(2001, 3, 3, 12))

    assert report["purged"] == {}
    assert report["journal_expired"] == ["2001/01"]
    assert _tree(tmp_path / "a") == ["2001", "2001/02", "2001/02/01.jsonl.gz"]

    # without `keep_journal`, nothing ever goes
    report = await forever.purge(now=datetime(2030, 1, 1))

    assert sum(report["purged"].values()) == 4
    assert report["journal_expired"] == []
    assert _tree(tmp_path / "forever") == [
        "2000",
        "2000/11",
        "2000/11/30.jsonl.gz",
        "2000/12",
        "2000/12/31.jsonl.gz",
        "2001",
        "2001/01",
        "2001/01/31.jsonl.gz",
        "2001/02",
        "2001/02/01.jsonl.gz",
    ]


async def test_purge_dry_run(factory: MessageStoreFactory, tmp_path: Path):
    "`dry_run` tells what a purge would do, and does none of it."
    factory = _with_purge(
        factory,
        journal_path=tmp_path,
        purge={
            "keep_messages": _PURGE_KEEP,
            "journal_keys": ["finess"],
            "keep_journal": relativedelta(months=1),
        },
    )
    store = factory.get_store("a")
    await store.start()
    ids = await _store_days(store, ["ab", "c", "d"])
    # a month of journal that is old enough to go
    (tmp_path / "a/2000/12").mkdir(parents=True)
    (tmp_path / "a/2000/12/31.jsonl.gz").write_bytes(gzip.compress(b""))
    journal_before = _tree(tmp_path)

    dry_report = await store.purge(now=_PURGE_NOW, dry_run=True)

    assert dry_report == {
        "before": date(2001, 2, 28),
        "purged": {date(2001, 2, 26): 2, date(2001, 2, 27): 1},
        "journaled": True,
        "journal_expired": ["2000/12"],
        "journal_deleted": None,
        "errors": [],
    }
    assert await _stored_ids(store) == ids
    assert await store.total() == 4
    assert await _search_ids(store) == ids
    assert _tree(tmp_path) == journal_before

    # the real one does what was told
    assert await store.purge(now=_PURGE_NOW) == dry_report
    assert await _stored_ids(store) == ids[3:]
    assert _tree(tmp_path) == ["a", "a/2001", "a/2001/02", "a/2001/02/26.jsonl.gz", "a/2001/02/27.jsonl.gz"]


async def test_purge_refuses_store_with_unfed_journal(factory: MessageStoreFactory, tmp_path: Path):
    """A store that has a journal while its policy names no journal key
    (any more) is not purged: going on would end the journal silently.
    """
    factory = _with_purge(factory, journal_path=tmp_path, purge={"keep_messages": _PURGE_KEEP})
    store = factory.get_store("a")
    other = factory.get_store("other")
    await store.start()
    await other.start()
    ids = await _store_days(store, ["a", "b", "c"])
    other_ids = await _store_days(other, ["a", "b", "c"])
    (tmp_path / "a/2000/12").mkdir(parents=True)

    report = await store.purge(now=_PURGE_NOW)

    assert report["purged"] == {}
    assert len(report["errors"]) == 1
    assert str(tmp_path / "a") in report["errors"][0]
    assert await _stored_ids(store) == ids
    assert _tree(tmp_path) == ["a", "a/2000", "a/2000/12"]

    # a store without a journal goes its way
    report = await other.purge(now=_PURGE_NOW)

    assert report["purged"] == {date(2001, 2, 26): 1, date(2001, 2, 27): 1}
    assert report["errors"] == []
    assert await _stored_ids(other) == other_ids[2:]

    # and so does the first one once its journal folder is removed: the way to stop journaling it
    shutil.rmtree(tmp_path / "a")
    report = await store.purge(now=_PURGE_NOW)

    assert report["purged"] == {date(2001, 2, 26): 1, date(2001, 2, 27): 1}
    assert report["errors"] == []
    assert await _stored_ids(store) == ids[2:]


async def test_purge_force_deletes_unfed_journal(factory: MessageStoreFactory, tmp_path: Path):
    """With `force`, the journal of a store whose policy names no
    journal key (any more) is deleted as a whole, then the store is
    purged as one that is not journaled. A dry run reports the same and
    changes nothing.
    """
    factory = _with_purge(factory, journal_path=tmp_path, purge={"keep_messages": _PURGE_KEEP})
    store = factory.get_store("a")
    await store.start()
    ids = await _store_days(store, ["a", "b", "c"])
    # what earlier purges left, and a file that is none of theirs
    (tmp_path / "a/2000/12").mkdir(parents=True)
    (tmp_path / "a/2000/12/31.jsonl.gz").write_bytes(gzip.compress(b""))
    (tmp_path / "a/2001/01").mkdir(parents=True)
    (tmp_path / "a/notes.txt").write_text("kept by hand")
    # the journal of another store
    (tmp_path / "other/2000/12").mkdir(parents=True)
    journal_tree = _tree(tmp_path)
    expected = {
        "before": date(2001, 2, 28),
        "purged": {date(2001, 2, 26): 1, date(2001, 2, 27): 1},
        "journaled": False,
        "journal_expired": [],
        "journal_deleted": ["2000/12", "2001/01"],
        "errors": [],
    }

    assert await store.purge(now=_PURGE_NOW, dry_run=True, force=True) == expected
    assert await _stored_ids(store) == ids
    assert _tree(tmp_path) == journal_tree

    assert await store.purge(now=_PURGE_NOW, force=True) == expected
    assert await _stored_ids(store) == ids[2:]
    assert _tree(tmp_path) == ["other", "other/2000", "other/2000/12"]

    # nothing is left to force: the store is purged as any other, with or without it
    for force in (True, False):
        report = await store.purge(now=_PURGE_NOW, force=force)
        assert report["journal_deleted"] is None
        assert report["errors"] == []


async def test_purge_force_changes_nothing_for_journaled_store(factory: MessageStoreFactory, tmp_path: Path):
    """`force` is for a journal that the policy does not feed: a store
    that is journaled is purged with it as without, and its journal
    keeps what it has.
    """
    factory = _with_purge(
        factory, journal_path=tmp_path, purge={"keep_messages": _PURGE_KEEP, "journal_keys": ["finess"]}
    )
    store = factory.get_store("a")
    await store.start()
    ids = await _store_days(store, ["a", "b", "c"])
    (tmp_path / "a/2000/12").mkdir(parents=True)
    (tmp_path / "a/2000/12/31.jsonl.gz").write_bytes(gzip.compress(b""))

    report = await store.purge(now=_PURGE_NOW, force=True)

    assert report == {
        "before": date(2001, 2, 28),
        "purged": {date(2001, 2, 26): 1, date(2001, 2, 27): 1},
        "journaled": True,
        "journal_expired": [],
        "journal_deleted": None,
        "errors": [],
    }
    assert await _stored_ids(store) == ids[2:]
    # the days that were purged have their file, beside the one that was there
    assert [file for file in _tree(tmp_path) if file.endswith(".jsonl.gz")] == [
        "a/2000/12/31.jsonl.gz",
        "a/2001/02/26.jsonl.gz",
        "a/2001/02/27.jsonl.gz",
    ]


async def test_list_orphan_journals(factory: MessageStoreFactory, tmp_path: Path):
    """A journal with neither a store nor a policy of its own is told
    apart, for the caller to report; no purge touches it.
    """
    assert await factory.list_orphan_journals() == []

    factory = _with_purge(
        factory,
        journal_path=tmp_path / "journal",
        purge={
            "keep_messages": _PURGE_KEEP,
            "journal_keys": ["finess"],
            "keep_journal": relativedelta(months=1),
        },
        purge_by_store={"configured": {}},
    )
    assert await factory.list_orphan_journals() == []

    store = factory.get_store("stored")
    await store.start()
    await _store_days(store, ["a"])
    for store_id in ("stored", "configured", "gone", "lost"):
        (tmp_path / "journal" / store_id / "1999/01").mkdir(parents=True)

    assert await factory.list_orphan_journals() == ["gone", "lost"]

    report = await store.purge(now=_PURGE_NOW)
    assert report["journal_expired"] == ["1999/01"]
    assert (tmp_path / "journal/gone/1999/01").is_dir()
    assert await factory.list_orphan_journals() == ["gone", "lost"]


async def test_delete_orphan_journals(factory: MessageStoreFactory, tmp_path: Path):
    """Of the journals that are named, only the ones with neither a
    store nor a policy of their own are deleted; a dry run tells which
    and deletes nothing.
    """
    assert await factory.delete_orphan_journals(["gone"], dry_run=False) == {}

    factory = _with_purge(
        factory,
        journal_path=tmp_path / "journal",
        purge={"keep_messages": _PURGE_KEEP, "journal_keys": ["finess"]},
        purge_by_store={"configured": {}},
    )
    store = factory.get_store("stored")
    await store.start()
    await _store_days(store, ["a"])
    for store_id in ("stored", "configured", "gone", "lost"):
        (tmp_path / "journal" / store_id / "1999/01").mkdir(parents=True)
    (tmp_path / "journal/gone/1999/02").mkdir()
    journal_tree = _tree(tmp_path / "journal")
    named = ["stored", "configured", "gone", "nowhere"]

    assert await factory.delete_orphan_journals(named, dry_run=True) == {"gone": ["1999/01", "1999/02"]}
    assert _tree(tmp_path / "journal") == journal_tree

    assert await factory.delete_orphan_journals(named, dry_run=False) == {"gone": ["1999/01", "1999/02"]}
    assert _tree(tmp_path / "journal") == [file for file in journal_tree if not file.startswith("gone")]
    assert await factory.list_orphan_journals() == ["lost"]

    assert await factory.delete_orphan_journals(named, dry_run=False) == {}


async def test_list_stores_on_disk(factory: MessageStoreFactory):
    "Every store the backing storage holds is listed, the ones of a previous run too."
    assert await factory.list_stores_on_disk() == []

    for store_id in ("b", "a"):
        store = factory.get_store(store_id)
        await store.start()
        await store.store(Message())

    # while stores are in use, and once they are not
    assert await factory.list_stores_on_disk() == ["a", "b"]
    for store_id in ("b", "a"):
        await factory.get_store(store_id).stop()
    assert await factory.list_stores_on_disk() == ["a", "b"]

    factory = _with_purge(factory)
    assert factory.list_store() == []
    # (what is in memory does not outlive its factory)
    in_memory = isinstance(factory, msgstore.MemoryMessageStoreFactory)
    assert await factory.list_stores_on_disk() == ([] if in_memory else ["a", "b"])


async def test_list_stores_on_disk_creates_nothing(tmp_path: Path):
    "Listing the stores of a backing storage that is not there yet does not bring it about."
    assert await msgstore.FileMessageStoreFactory(tmp_path / "store").list_stores_on_disk() == []
    assert await msgstore.DatabaseMessageStoreFactory(tmp_path / "db.sqlite").list_stores_on_disk() == []
    assert _tree(tmp_path) == []


@pytest.mark.parametrize(
    "kwargs, error",
    [
        ({"purge": {"keep_message": _PURGE_KEEP}}, "^purge: unknown purge policy key 'keep_message'"),
        ({"purge_by_store": {"a": {"journal": ["finess"]}}}, r"^purge_by_store\['a'\]: unknown .* 'journal'"),
        ({"purge": {"keep_messages": 60}}, "^purge: keep_messages must be a timedelta or a relativedelta"),
        ({"purge_by_store": {"a": {"keep_journal": "5y"}}}, r"^purge_by_store\['a'\]: keep_journal must be"),
        # (the 60th day of the month, where 60 days were meant)
        ({"purge": {"keep_messages": relativedelta(day=60)}}, "^purge: keep_messages must be a duration"),
        # (a duration that goes forward: everything would be too old, the messages to come included)
        ({"purge": {"keep_messages": timedelta(days=-60)}}, "^purge: keep_messages must not be negative"),
        (
            {"purge": {"keep_messages": relativedelta(months=-2)}},
            "^purge: keep_messages must not be negative",
        ),
        (
            {"purge_by_store": {"a": {"keep_journal": relativedelta(years=1, months=-13)}}},
            r"^purge_by_store\['a'\]: keep_journal must not be negative",
        ),
        ({"journal_path": "j", "purge": {"journal_keys": "finess"}}, "^purge: journal_keys must be"),
        (
            {"journal_path": "j", "purge": {"journal_presence_keys": [1]}},
            "^purge: journal_presence_keys must be",
        ),
        ({"purge": {"journal_keys": ["finess"]}}, "^purge: journal keys need a journal_path"),
        (
            {"purge_by_store": {"a": {"journal_presence_keys": ["ins"]}}},
            r"^purge_by_store\['a'\]: journal keys need a journal_path",
        ),
    ],
)
def test_purge_policy_errors(factory: MessageStoreFactory, kwargs: dict[str, Any], error: str):
    "A policy the purge could not follow is refused when the factory is built."
    with pytest.raises(PypemanConfigError, match=error):
        _with_purge(factory, **kwargs)


@pytest.mark.parametrize("journal_path", ["store", "store/journal", "other/../store/journal", "."])
def test_file_store_journal_path_errors(tmp_path: Path, journal_path: str):
    "The journal and the file store are apart: neither folder is in the other."
    with pytest.raises(PypemanConfigError, match="journal_path"):
        msgstore.FileMessageStoreFactory(tmp_path / "store", journal_path=tmp_path / journal_path)

    # (a name that merely begins like the other one is fine)
    msgstore.FileMessageStoreFactory(tmp_path / "store", journal_path=tmp_path / "store_journal")


# the tests below are about the journal as `search` and `get` see it;
# like the purge that fills it, they run on every store class


async def _journaled_store(factory: MessageStoreFactory, journal_path: Path) -> MessageStore:
    """:return: A started store that, when purged (see `_PURGE_KEEP`),
    journals the meta `finess` as it is and `ins` as a mere presence.
    """
    factory = _with_purge(
        factory,
        journal_path=journal_path,
        purge={"keep_messages": _PURGE_KEEP, "journal_keys": ["finess"], "journal_presence_keys": ["ins"]},
    )
    store = factory.get_store("a")
    await store.start()
    return store


async def test_search_journal(factory: MessageStoreFactory, tmp_path: Path):
    """With `journal`, a search also gives the purged messages the
    journal has a line of: under the id each one had, with its timestamp,
    its state, what the journal kept of its meta, and no payload. They
    are the entries that are `purged`.
    """
    store = await _journaled_store(factory, tmp_path)
    # 26, 27 and 28 of February, 1 of March
    ids = await _store_days(store, ["abc", "de", "fg", "h"])
    await store.update_message_meta_infos(
        ids[0],
        {
            "state": Message.PROCESSED,
            "finess": ["0123"],
            "ins": ["1234567890"],
            "unnamed": ["not for the journal"],
        },
    )
    await store.update_message_meta_infos(ids[3], {"state": Message.ERROR, "finess": ["0456"]})
    await store.update_message_meta_infos(ids[5], {"state": Message.PROCESSED, "finess": ["0123"]})
    timestamps = [entry["message"].timestamp for entry in await store.get_many(ids)]

    await store.purge(now=_PURGE_NOW)

    assert await store.total() == 3
    # unasked, the journal gives nothing
    assert await _search_ids(store) == ids[5:]
    assert await _search_ids(store, journal=False) == ids[5:]

    found = await store.search(journal=True)

    assert isinstance(found, list)
    assert [entry["id"] for entry in found] == ids
    assert [entry["message"].timestamp for entry in found] == timestamps
    assert [entry["message"].payload for entry in found] == [None] * 5 + ["f", "g", "h"]
    assert [(entry["state"], entry["meta"]) for entry in found] == [
        (Message.PROCESSED, {"state": Message.PROCESSED, "finess": ["0123"], "ins": ["1"]}),
        (Message.PENDING, {"state": Message.PENDING, "ins": [""]}),
        (Message.PENDING, {"state": Message.PENDING, "ins": [""]}),
        (Message.ERROR, {"state": Message.ERROR, "finess": ["0456"], "ins": [""]}),
        (Message.PENDING, {"state": Message.PENDING, "ins": [""]}),
        # the ones the store still has: as it has them
        (Message.PROCESSED, {"state": Message.PROCESSED, "finess": ["0123"]}),
        (Message.PENDING, {"state": Message.PENDING}),
        (Message.PENDING, {"state": Message.PENDING}),
    ]
    assert [entry["purged"] for entry in found] == [True] * 5 + [False] * 3
    assert list(found[0]) == list(found[5]) == ["id", "meta", "message", "state", "purged"]

    # a store left empty still has its journal
    await store.purge(now=_PURGE_NOW + timedelta(days=30))

    assert await store.total() == 0
    assert await store.search() == []
    assert await store.search(group_by="state") == {}
    assert await _search_ids(store, journal=True) == ids
    found = await store.search(journal=True, group_by="state")
    assert isinstance(found, dict)
    assert {group: [entry["id"] for entry in entries] for group, entries in found.items()} == {
        Message.PROCESSED: [ids[0], ids[5]],
        Message.PENDING: [ids[1], ids[2], ids[4], ids[6], ids[7]],
        Message.ERROR: [ids[3]],
    }


async def test_search_journal_of_store_without_any(factory: MessageStoreFactory, tmp_path: Path):
    "`journal` changes nothing for a store that has no journal: none configured, none written yet."
    unjournaled = factory.get_store("unjournaled")
    await unjournaled.start()
    assert unjournaled.journal is None
    assert await unjournaled.search(journal=True) == []
    assert await unjournaled.search(journal=True, group_by="state") == {}
    ids = await _store_days(unjournaled, ["ab", "c"])
    assert await _search_ids(unjournaled, journal=True) == ids
    assert await _search_ids(unjournaled, journal=True, start_id=ids[0], count=1) == ids[1:2]
    await unjournaled.stop()

    never_purged = await _journaled_store(factory, tmp_path)
    assert never_purged.journal is not None
    assert await never_purged.search(journal=True) == []
    assert await never_purged.search(journal=True, group_by="state") == {}
    ids = await _store_days(never_purged, ["ab", "c"])
    assert await _search_ids(never_purged, journal=True) == ids
    assert await _search_ids(never_purged, journal=True, order_by="-timestamp", count=2) == ids[:0:-1]
    assert _tree(tmp_path) == []


async def test_search_journal_pages(factory: MessageStoreFactory, tmp_path: Path):
    """Paging with `count` and `start_id` goes from the journal into the
    store and back: a page may end in either, `start_id` may be a purged
    message as well as a stored one.
    """
    store = await _journaled_store(factory, tmp_path)
    # 14 messages, none on the 4th day; the first 3 days (10 messages) are purged
    ids = await _store_days(store, ["abc", "deX", "fghij", "", "k", "lmn"])
    # (one more, gone before the purge: its id is neither stored nor journaled)
    deleted = ids.pop(5)
    await store.delete(deleted)
    report = await store.purge(now=_PURGE_NOW + timedelta(days=1))
    assert sum(report["purged"].values()) == 10
    assert await _stored_ids(store) == ids[10:]

    async def pages(count: int, order_by: str) -> list[list[str]]:
        "the pages of a caller that goes on until one comes back short"
        got: list[list[str]] = []
        start_id = None
        # (no more pages than messages: a search that does not move on fails the test, it does not hang it)
        for _ in ids:
            page = await _search_ids(store, journal=True, count=count, start_id=start_id, order_by=order_by)
            got.append(page)
            if len(page) < count:
                break
            start_id = page[-1]
        return got

    # a page goes on from the journal into the store (3, 4, 7), or ends with the last purged message (5)
    assert await pages(3, "timestamp") == [ids[0:3], ids[3:6], ids[6:9], ids[9:12], ids[12:14]]
    assert await pages(4, "timestamp") == [ids[0:4], ids[4:8], ids[8:12], ids[12:14]]
    assert await pages(5, "timestamp") == [ids[0:5], ids[5:10], ids[10:14]]
    assert await pages(7, "timestamp") == [ids[0:7], ids[7:14], []]

    # `start_id` in the middle of a journaled day, the last purged message, the first stored one
    assert await _search_ids(store, journal=True, start_id=ids[6], count=2) == ids[7:9]
    assert await _search_ids(store, journal=True, start_id=ids[9], count=2) == ids[10:12]
    assert await _search_ids(store, journal=True, start_id=ids[10]) == ids[11:]
    assert await _search_ids(store, journal=True, start_id=ids[6], count=0) == []

    # an id that names nothing throws, even when nothing is asked: one that never
    # was, one that was deleted from a day that has since been purged or not
    await store.delete(ids[12])
    for gone in ("$#!@", deleted, ids[12]):
        for count in (3, 0):
            with pytest.raises(ValueError):
                await store.search(journal=True, start_id=gone, count=count)
    # and so does a purged one when the journal is not asked for
    for count in (3, 0):
        with pytest.raises(ValueError):
            await store.search(start_id=ids[6], count=count)
    ids.pop(12)

    # same, reversed: from the store down into the journal
    ids.reverse()
    assert await pages(3, "-timestamp") == [ids[0:3], ids[3:6], ids[6:9], ids[9:12], ids[12:13]]
    assert await pages(4, "-timestamp") == [ids[0:4], ids[4:8], ids[8:12], ids[12:13]]
    assert await pages(5, "-timestamp") == [ids[0:5], ids[5:10], ids[10:13]]
    assert await pages(7, "-timestamp") == [ids[0:7], ids[7:13]]
    # (reversed, `ids[2]` is the first stored message, `ids[3]` the last purged one)
    assert await _search_ids(store, journal=True, start_id=ids[2], count=2, order_by="-timestamp") == ids[3:5]
    assert await _search_ids(store, journal=True, start_id=ids[3], count=2, order_by="-timestamp") == ids[4:6]
    assert await _search_ids(store, journal=True, start_id=ids[6], order_by="-timestamp") == ids[7:]
    assert await _search_ids(store, journal=True, start_id=ids[12], order_by="-timestamp") == []


async def test_search_journal_day_still_in_store(
    factory: MessageStoreFactory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """A day may be in the journal and in the store at once: a purge that
    died between writing the file of the day and deleting its messages,
    a message stored late. Each id comes once, from the store when it is
    there, and the day still comes in time order.
    """
    store = await _journaled_store(factory, tmp_path)
    now = _PURGE_NOW + timedelta(days=1)

    # the 27th and the 28th of February are purged; the 1st of March is not
    id_27, *ids_28, id_stored = await _store_days(store, ["", "d", "fgh", "i"])
    await store.purge(now=now)
    assert await _stored_ids(store) == [id_stored]
    # then the 28th gets 2 more messages, between the ones it had
    late_ids: list[str] = []
    for payload, timestamp in (("L", datetime(2001, 2, 28, 8, 30)), ("M", datetime(2001, 2, 28, 9, 30))):
        msg = Message(payload=payload)
        msg.timestamp = timestamp
        late_ids.append(await store.store(msg))

    # the purge of the 26th dies once the day has its file and lost its first message
    ids_26 = await _store_days(store, ["abc"])
    delete = store._delete
    deleted: list[str] = []

    async def crashing_delete(id: str):
        if deleted:
            raise RuntimeError("crash")
        deleted.append(id)
        await delete(id)

    with monkeypatch.context() as patch:
        patch.setattr(store, "_delete", crashing_delete)
        with pytest.raises(RuntimeError):
            await store.purge(now=now)

    assert deleted == ids_26[:1]
    # the 26th and the 28th are in both, the 27th (between days that are stored) only in the journal
    assert [line["id"] for line in _journal_lines(tmp_path / "a/2001/02/26.jsonl.gz")] == ids_26
    assert [line["id"] for line in _journal_lines(tmp_path / "a/2001/02/27.jsonl.gz")] == [id_27]
    assert [line["id"] for line in _journal_lines(tmp_path / "a/2001/02/28.jsonl.gz")] == ids_28
    assert await _stored_ids(store) == [*ids_26[1:], *late_ids, id_stored]
    # a message that is in both is given as the store has it now
    await store.change_message_state(ids_26[2], Message.ERROR)

    ids = [*ids_26, id_27, ids_28[0], late_ids[0], ids_28[1], late_ids[1], ids_28[2], id_stored]
    found = await store.search(journal=True)
    assert isinstance(found, list)
    assert [entry["id"] for entry in found] == ids
    payloads = [entry["message"].payload for entry in found]
    assert payloads == [None, "b", "c", None, None, "L", None, "M", None, "i"]
    assert [entry["purged"] for entry in found] == [payload is None for payload in payloads]
    assert [ids.index(entry["id"]) for entry in found if entry["state"] != Message.PENDING] == [2]
    assert found[2]["state"] == Message.ERROR
    assert await _search_ids(store, journal=True, order_by="-timestamp") == ids[::-1]
    # unasked: what the store has
    assert await _search_ids(store) == [*ids_26[1:], *late_ids, id_stored]

    # pages through these days, from a purged message and from a stored one
    assert await _search_ids(store, journal=True, count=2, start_id=ids[0]) == ids[1:3]
    assert await _search_ids(store, journal=True, count=3, start_id=ids[2]) == ids[3:6]
    assert await _search_ids(store, journal=True, count=3, start_id=ids[5]) == ids[6:9]
    assert await _search_ids(store, journal=True, count=3, start_id=ids[6]) == ids[7:10]
    reverse = {"journal": True, "order_by": "-timestamp"}
    assert await _search_ids(store, **reverse, count=3, start_id=ids[8]) == ids[7:4:-1]
    assert await _search_ids(store, **reverse, count=5, start_id=ids[5]) == ids[4::-1]

    # the purge that goes through leaves the same to find, all of it in the journal but the last day
    report = await store.purge(now=now)
    assert report["purged"] == {date(2001, 2, 26): 2, date(2001, 2, 28): 2}
    assert await _stored_ids(store) == [id_stored]
    found = await store.search(journal=True)
    assert isinstance(found, list)
    assert [entry["id"] for entry in found] == ids
    assert [entry["message"].payload for entry in found] == [None] * 9 + ["i"]
    assert found[2]["state"] == Message.ERROR


async def test_search_journal_during_purge(
    factory: MessageStoreFactory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """A purge may move days from the store to the journal while a
    search walks them (the `purge` command runs beside the server): the
    journal of a day is looked at when the walk gets to that day, so
    that its messages are found in the one or in the other.
    """
    store = await _journaled_store(factory, tmp_path)
    # 26, 27 and 28 of February, 1 of March; a purge takes the first two days
    ids = await _store_days(store, ["ab", "c", "d", "e"])
    await store.update_message_meta_infos(ids[2], {"finess": ["0123"]})

    # the purge comes when the search first looks into a day: it has its days by then
    day_select = store._day_select
    purged: list[int] = []

    async def day_select_after_purge(day: date, start_dt: datetime | None, end_dt: datetime | None):
        if not purged:
            # (the purge itself comes through here)
            purged.append(0)
            report = await store.purge(now=_PURGE_NOW)
            purged.append(sum(report["purged"].values()))
        return await day_select(day, start_dt, end_dt)

    monkeypatch.setattr(store, "_day_select", day_select_after_purge)

    found = await store.search(journal=True, start_id=ids[0], count=3)

    assert purged == [0, 3]
    assert isinstance(found, list)
    assert [entry["id"] for entry in found] == ids[1:4]
    assert [entry["message"].payload for entry in found] == [None, None, "d"]
    assert found[1]["meta"] == {"state": Message.PENDING, "finess": ["0123"], "ins": [""]}
    assert await _stored_ids(store) == ids[3:]
    # once the purge is over, the same
    assert await _search_ids(store, journal=True, start_id=ids[0], count=3) == ids[1:4]


async def test_search_journal_span(factory: MessageStoreFactory, tmp_path: Path):
    "`start_dt` and `end_dt` cut a journaled day as they cut a stored one."
    store = await _journaled_store(factory, tmp_path)
    # each day: messages at 08:00, 09:00...; the 26th and the 27th are purged
    ids = await _store_days(store, ["abc", "de", "fgh"])
    await store.purge(now=_PURGE_NOW)
    assert await _stored_ids(store) == ids[5:]
    # from the 2nd message of the first day (bound included)
    # to the last message of the last day (bound excluded)
    span = {"start_dt": datetime(2001, 2, 26, 9), "end_dt": datetime(2001, 2, 28, 10)}

    assert await _search_ids(store, journal=True, **span) == ids[1:7]
    assert await _search_ids(store, journal=True, **span, order_by="-timestamp") == ids[6:0:-1]
    assert await _search_ids(store, journal=True, **span, count=2) == ids[1:3]
    assert await _search_ids(store, journal=True, **span, start_id=ids[2]) == ids[3:7]
    assert await _search_ids(
        store, journal=True, **span, start_id=ids[5], order_by="-timestamp"
    ) == ids[4:0:-1]
    # a single bound
    assert await _search_ids(store, journal=True, start_dt=span["start_dt"]) == ids[1:]
    assert await _search_ids(store, journal=True, end_dt=span["end_dt"], order_by="-timestamp") == ids[6::-1]
    # the span ends (bound excluded) or begins inside a journaled day; both bounds in the same one
    assert await _search_ids(store, journal=True, end_dt=datetime(2001, 2, 27, 9)) == ids[:4]
    assert await _search_ids(store, journal=True, start_dt=datetime(2001, 2, 27, 9)) == ids[4:]
    assert await _search_ids(
        store, journal=True, start_dt=datetime(2001, 2, 26, 9), end_dt=datetime(2001, 2, 26, 10)
    ) == [ids[1]]
    # bounds at midnight
    assert await _search_ids(
        store, journal=True, start_dt=datetime(2001, 2, 27), end_dt=datetime(2001, 2, 28)
    ) == ids[3:5]
    # unasked, the same spans give what the store has of them
    assert await _search_ids(store, **span) == ids[5:7]
    assert await _search_ids(store, end_dt=datetime(2001, 2, 27, 9)) == []

    # a `start_id` out of the span throws, and the error tells which
    # id: left out of the first day, in a day the span has nothing of
    with pytest.raises(ValueError) as refusal:
        await store.search(journal=True, **span, start_id=ids[0])
    assert ids[0] in str(refusal.value)
    with pytest.raises(ValueError) as refusal:
        await store.search(journal=True, start_dt=datetime(2001, 2, 27), start_id=ids[1])
    assert ids[1] in str(refusal.value)
    with pytest.raises(ValueError) as refusal:
        await store.search(journal=True, end_dt=datetime(2001, 2, 27), start_id=ids[6])
    assert ids[6] in str(refusal.value)


async def test_search_journal_filter_order_group(factory: MessageStoreFactory, tmp_path: Path):
    """A purged message is filtered, ordered and grouped as a stored one,
    by its timestamp, its state and what the journal kept of its meta.
    It has no payload: `text` and `rtext` find nothing in it.
    """
    store = await _journaled_store(factory, tmp_path)
    # 26, 27 and 28 of February, 1 of March; the 26th and the 27th are purged
    ids = await _store_days(store, ["ab", "cd", "ef", "g"])
    for k, infos in (
        (0, {"state": Message.PROCESSED, "finess": ["0123"], "ins": ["1234567890"]}),
        (1, {"state": Message.ERROR, "finess": ["0456"]}),
        (2, {"state": Message.PROCESSED, "finess": ["0123"]}),
        (3, {"state": Message.REJECTED}),
        (4, {"state": Message.ERROR, "finess": ["0123"], "ins": ["1"]}),
        (5, {"state": Message.PROCESSED, "finess": ["0456"]}),
    ):
        await store.update_message_meta_infos(ids[k], infos)
    await store.purge(now=_PURGE_NOW)
    assert await _stored_ids(store) == ids[4:]

    async def found(**search_kwargs: Any) -> list[int]:
        "what a search finds with the journal, each message told by its place in `ids`"
        return [ids.index(id) for id in await _search_ids(store, journal=True, **search_kwargs)]

    # filters on the meta, from the journal into the store
    assert await found(meta={"exact_finess": "0123"}) == [0, 2, 4]
    assert await found(meta={"exact_state": Message.ERROR}) == [1, 4]
    assert await found(meta={"exact_finess": "0123", "exact_state": Message.PROCESSED}) == [0, 2]
    assert await found(meta={"exact_finess": "0123"}, count=2, start_id=ids[0]) == [2, 4]
    assert await found(meta={"exact_finess": "0123"}, count=2, order_by="-timestamp") == [4, 2]
    # (a presence is all the journal has of `ins`: the value itself finds nothing in it)
    assert await found(meta={"exact_ins": "1"}) == [0, 4]
    assert await found(meta={"exact_ins": "1234567890"}) == []

    # orders: by the timestamp, by the state (alphabetically), by a meta (first the ones without)
    assert await found(order_by="timestamp") == [0, 1, 2, 3, 4, 5, 6]
    assert await found(order_by="-timestamp") == [6, 5, 4, 3, 2, 1, 0]
    assert await found(order_by="state") == [1, 4, 6, 0, 2, 5, 3]
    assert await found(order_by="meta_finess") == [3, 6, 0, 2, 4, 1, 5]
    # (`count` picks in time order, before the sort)
    assert await found(order_by="state", count=5) == [1, 4, 0, 2, 3]

    by_state = await store.search(journal=True, group_by="state")
    assert isinstance(by_state, dict)
    assert {group: [entry["id"] for entry in entries] for group, entries in by_state.items()} == {
        Message.PROCESSED: [ids[0], ids[2], ids[5]],
        Message.ERROR: [ids[1], ids[4]],
        Message.REJECTED: [ids[3]],
        Message.PENDING: [ids[6]],
    }
    by_finess = await store.search(journal=True, group_by="meta_finess")
    assert isinstance(by_finess, dict)
    assert {group: [entry["id"] for entry in entries] for group, entries in by_finess.items()} == {
        "0123": [ids[0], ids[2], ids[4]],
        "0456": [ids[1], ids[5]],
        "": [ids[3], ids[6]],
    }

    # payloads: the stored ones are "e", "f" and "g"; a message without one reads "None"
    assert await found(text="e") == [4]
    assert await found(text="None") == []
    assert await found(rtext=".") == [4, 5, 6]
    assert await found(rtext="^(None|g)$") == [6]
    assert await found(text="e", count=1, order_by="-timestamp") == [4]
    assert await found(text="e", meta={"exact_finess": "0123"}) == [4]
    # (the search may still go on from a purged message)
    assert await found(rtext=".", start_id=ids[1], count=2) == [4, 5]
    assert await found(rtext=".", start_id=ids[5], order_by="-timestamp") == [4]


async def test_search_journal_unasked_is_not_read(
    factory: MessageStoreFactory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Without `journal`, a search does not go near the journal: nothing
    of it is listed, no file of it is read.
    """
    store = await _journaled_store(factory, tmp_path)
    ids = await _store_days(store, ["ab", "c", "d"])
    await store.purge(now=_PURGE_NOW)
    assert _tree(tmp_path) == ["a", "a/2001", "a/2001/02", "a/2001/02/26.jsonl.gz", "a/2001/02/27.jsonl.gz"]

    listed: list[Path] = []  # the folders whose content was looked for
    read: list[Path] = []  # the gzip-ed files opened
    path_glob = Path.glob
    gzip_open = gzip.open

    def spy_glob(path: Path, *args: Any, **kwargs: Any):
        listed.append(path)
        return path_glob(path, *args, **kwargs)

    def spy_gzip_open(file: Path, *args: Any, **kwargs: Any):
        read.append(file)
        return gzip_open(file, *args, **kwargs)

    monkeypatch.setattr(Path, "glob", spy_glob)
    monkeypatch.setattr(gzip, "open", spy_gzip_open)

    assert await _search_ids(store) == ids[3:]
    assert await _search_ids(store, order_by="-timestamp", count=1) == ids[3:]
    assert await _search_ids(store, start_dt=datetime(2001, 2, 26), end_dt=datetime(2001, 2, 27)) == []
    assert await _search_ids(store, meta={"exact_state": Message.PENDING}, text="d") == ids[3:]
    found = await store.search(group_by="state")
    assert isinstance(found, dict)
    assert list(found) == [Message.PENDING]
    assert await _search_ids(store, start_id=ids[3]) == []
    # (not even to find out that a `start_id` is a purged message)
    with pytest.raises(ValueError):
        await store.search(start_id=ids[0])
    assert listed == []
    assert read == []

    # asked: the journal is listed, the files of the days the page is made of are read
    assert await _search_ids(store, journal=True, count=2) == ids[:2]
    assert listed == [tmp_path / "a"]
    assert read == [tmp_path / "a/2001/02/26.jsonl.gz"]


async def test_search_journal_page_stays_in_its_days(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """A page costs the days it takes entries from, in the journal as in
    the store: one file of the journal per day, read once, and a search
    with `start_id` begins at the day of that id.
    """
    factory = msgstore.FileMessageStoreFactory(
        tmp_path / "store",
        journal_path=tmp_path / "journal",
        purge={"keep_messages": _PURGE_KEEP, "journal_keys": ["finess"]},
    )
    store = factory.get_store("a")
    await store.start()

    # 2 messages a day: 26, 27 and 28 of February, 1, 2 and 3 of March; the first 4 days are purged
    ids = await _store_days(store, ["ab", "cd", "ef", "gh", "ij", "kl"])
    await store.purge(now=_PURGE_NOW + timedelta(days=2))
    assert await _stored_ids(store) == ids[8:]

    journal_dir = tmp_path / "journal/a"
    read: list[Path] = []  # the files of the journal that were read
    listed: list[Path] = []  # the folders of the store whose content was listed
    gzip_open = gzip.open
    path_iterdir = Path.iterdir

    def spy_gzip_open(file: Path, *args: Any, **kwargs: Any):
        read.append(file)
        return gzip_open(file, *args, **kwargs)

    def spy_iterdir(path: Path):
        if store.base_path in path.parents:
            listed.append(path)
        return path_iterdir(path)

    monkeypatch.setattr(gzip, "open", spy_gzip_open)
    monkeypatch.setattr(Path, "iterdir", spy_iterdir)

    async def tester(expect: list[str], expect_read: list[str], expect_listed: list[str], **search: Any):
        "a tester walks into a bar- runs into a bar- crawls into a bar-"
        read.clear()
        listed.clear()
        assert await _search_ids(store, journal=True, **search) == expect
        assert read == [journal_dir / f"{day}.jsonl.gz" for day in expect_read]
        assert listed == [store.base_path / day for day in expect_listed]

    # a page that ends inside the 2nd day, one that ends with it: the 3rd day is not read
    await tester(ids[0:3], ["2001/02/26", "2001/02/27"], [], count=3)
    await tester(ids[0:4], ["2001/02/26", "2001/02/27"], [], count=4)
    # after the last message of the 2nd day: that day is read
    # to find the id in it, the days before it are left alone
    await tester(ids[4:6], ["2001/02/27", "2001/02/28"], [], count=2, start_id=ids[3])
    # from the journal into the store
    await tester(ids[6:10], ["2001/02/28", "2001/03/01"], ["2001/03/02"], count=4, start_id=ids[5])
    # after the last purged message: no other day of the journal is read
    await tester(ids[8:11], ["2001/03/01"], ["2001/03/02", "2001/03/03"], count=3, start_id=ids[7])
    # in the store: the journal is left alone
    await tester(ids[9:11], [], ["2001/03/02", "2001/03/03"], count=2, start_id=ids[8])
    # reversed: from the last day down, in the store then into the journal
    reverse = {"order_by": "-timestamp"}
    await tester(ids[:8:-1], [], ["2001/03/03", "2001/03/02"], count=3, **reverse)
    await tester(
        ids[:4:-1], ["2001/03/01", "2001/02/28"], ["2001/03/03", "2001/03/02"], count=7, **reverse
    )
    await tester(
        ids[5:2:-1], ["2001/03/01", "2001/02/28", "2001/02/27"], [], count=3, start_id=ids[6], **reverse
    )
    # `text` finds nothing in a purged message: its page is looked for through the whole journal
    await tester(
        ids[9:10],
        ["2001/02/26", "2001/02/27", "2001/02/28", "2001/03/01"],
        ["2001/03/02", "2001/03/03"],
        count=3,
        text="j",
    )
    # nothing asked: nothing read
    await tester([], [], [], count=0)


@pytest.mark.parametrize(
    "factory", [(msgstore.DatabaseMessageStoreFactory, (_NEEDS_TMPFILE,))], indirect=True, ids=lambda p: p[0]
)
async def test_search_journal_time_zone_aware_span(factory: MessageStoreFactory, tmp_path: Path):
    """The database store takes bounds that have a time zone: the journal,
    which tells the time as the messages do, is cut at the same instants.
    """
    store = await _journaled_store(factory, tmp_path)
    # each day: messages at 08:00, 09:00...; the 26th and the 27th are purged
    ids = await _store_days(store, ["abc", "de", "fgh"])
    await store.purge(now=_PURGE_NOW)
    assert await _stored_ids(store) == ids[5:]

    # the same instants, told in time zones that cannot both be the local one
    for hours in (11, -11):
        zone = timezone(timedelta(hours=hours))
        # from the 2nd message of the first day to the last message of the last day
        start_dt = datetime(2001, 2, 26, 9).astimezone(zone)
        end_dt = datetime(2001, 2, 28, 10).astimezone(zone)

        assert await _search_ids(store, start_dt=start_dt, end_dt=end_dt) == ids[5:7]
        assert await _search_ids(store, journal=True, start_dt=start_dt, end_dt=end_dt) == ids[1:7]
        assert await _search_ids(store, journal=True, start_dt=start_dt) == ids[1:]
        assert await _search_ids(store, journal=True, end_dt=end_dt) == ids[:7]
        # (to the last message of the 27th, a purged one)
        end_dt = datetime(2001, 2, 27, 9).astimezone(zone)
        assert await _search_ids(store, journal=True, end_dt=end_dt) == ids[:4]
        # (from a midnight to the next one, local time: the 27th and nothing else)
        assert await _search_ids(
            store,
            journal=True,
            start_dt=datetime(2001, 2, 27).astimezone(zone),
            end_dt=datetime(2001, 2, 28).astimezone(zone),
        ) == ids[3:5]


async def test_get_purged(factory: MessageStoreFactory, tmp_path: Path):
    "A purged message cannot be retrieved, with or without a journal: its id names nothing anymore."
    store = await _journaled_store(factory, tmp_path)
    ids = await _store_days(store, ["ab", "c", "d"])
    await store.purge(now=_PURGE_NOW)

    with pytest.raises(LookupError):
        await store.get(ids[0])
    with pytest.raises(LookupError):
        await store.get_many(ids[:2])
    with pytest.raises(LookupError):
        await store.get_many([ids[3], ids[0]])
    with pytest.raises(LookupError):
        await store.get_preview_str(ids[0])
    with pytest.raises(LookupError):
        await store.get_msg_content(ids[0])
    # what is left is retrieved as ever
    assert (await store.get(ids[3]))["message"].payload == "d"
    assert (await store.get_preview_str(ids[3])).payload == "d"


async def test_get_purged_tells_so(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """The file store, whose ids tell their day, says that a message was
    purged when the journal has its line; the journal is only looked into
    once an id was not found.
    """
    factory = msgstore.FileMessageStoreFactory(
        tmp_path / "store",
        journal_path=tmp_path / "journal",
        purge={"keep_messages": _PURGE_KEEP},
        purge_by_store={"a": {"journal_keys": ["finess"]}},
    )
    store = factory.get_store("a")
    unjournaled = factory.get_store("unjournaled")
    await store.start()
    await unjournaled.start()
    # 26, 27 and 28 of February
    ids = await _store_days(store, ["abc", "d", "e"])
    unjournaled_ids = await _store_days(unjournaled, ["a", "b", "c"])
    # a message that the purge keeps, for want of a meta to journal
    store._id2file(ids[1]).with_suffix(".meta").unlink()
    # one that is gone before the purge: no line for it
    await store.delete(ids[2])
    await store.purge(now=_PURGE_NOW)
    await unjournaled.purge(now=_PURGE_NOW)
    assert await _stored_ids(store) == [ids[1], ids[4]]
    assert [line["id"] for line in _journal_lines(tmp_path / "journal/a/2001/02/26.jsonl.gz")] == [ids[0]]

    read: list[Path] = []  # the files of the journal that were read
    gzip_open = gzip.open

    def spy_gzip_open(file: Path, *args: Any, **kwargs: Any):
        read.append(file)
        return gzip_open(file, *args, **kwargs)

    monkeypatch.setattr(gzip, "open", spy_gzip_open)

    # found: the journal is none of its business
    assert (await store.get(ids[4]))["message"].payload == "e"
    assert [entry["message"].payload for entry in await store.get_many([ids[4], ids[4]])] == ["e", "e"]
    assert (await store.get_preview_str(ids[4])).payload == "e"
    assert read == []

    purged = f"^message '{ids[0]}' was purged"
    with pytest.raises(MessagePurged, match=purged):
        await store.get(ids[0])
    with pytest.raises(MessagePurged, match=purged):
        await store.get_many([ids[4], ids[0]])
    with pytest.raises(MessagePurged, match=purged):
        await store.get_preview_str(ids[0])
    with pytest.raises(MessagePurged, match=purged):
        await store.get_msg_content(ids[0])
    with pytest.raises(MessagePurged, match=f"^message '{ids[3]}' was purged"):
        await store.get(ids[3])
    journal_dir = tmp_path / "journal/a"
    assert read == [journal_dir / "2001/02/26.jsonl.gz"] * 4 + [journal_dir / "2001/02/27.jsonl.gz"]

    # not purged, whatever the journal has of their day: the message that
    # lost its meta, the one that was deleted, an id that never was
    for id, error in (
        (ids[1], f"^no meta stored under '{ids[1]}'$"),
        (ids[2], f"^no meta stored under '{ids[2]}'$"),
        ("$#!@", r"^unknown id format '\$#!@'$"),
    ):
        with pytest.raises(LookupError, match=error):
            await store.get(id)
    with pytest.raises(LookupError, match=f"^no message stored under '{ids[2]}'$"):
        await store.get_preview_str(ids[2])
    # purged without a journal: nothing tells
    with pytest.raises(LookupError, match=f"^no meta stored under '{unjournaled_ids[0]}'$"):
        await unjournaled.get(unjournaled_ids[0])
