"""Tests for the remoteadmin plugin (ws RPC validation + plugin config,
the listing of a purged store and the forms of a message payload
through the web API, the ws RPC and the shell).
"""

import asyncio
import logging
from datetime import datetime
from datetime import timedelta
from io import StringIO
from pathlib import Path

import pytest
from aiohttp import ClientSession

from pypeman import msgstore
from pypeman.channels import BaseChannel
from pypeman.conf import settings
from pypeman.message import Message
from pypeman.nodes import Sleep
from pypeman.plugins.base import webapp_bundle
from pypeman.plugins.remoteadmin import methods
from pypeman.plugins.remoteadmin.plugin import RemoteAdminPlugin
from pypeman.plugins.remoteadmin.shell import RemoteAdminShell
from pypeman.plugins.remoteadmin.urls import _check_params
from pypeman.tests.common import generate_msg
from pypeman.tests.pytest_helpers import clear_graph  # noqa: F401 (fixture)


@pytest.mark.parametrize(
    "rfn, params, expect_valid",
    [
        # no parameter at all
        (methods.list_channels, {}, True),
        (methods.list_channels, {"nope": "1"}, False),
        # one required kw-only parameter
        (methods.start_channel, {"channelname": "chan"}, True),
        (methods.start_channel, {}, False),
        (methods.start_channel, {"channelname": "chan", "extra": "1"}, False),
        # required kw-only parameter + **search_kwargs
        (methods.list_msgs, {"channelname": "chan"}, True),
        (methods.list_msgs, {"channelname": "chan", "count": "10", "order_by": "-timestamp"}, True),
        (methods.list_msgs, {"count": "10"}, False),
        # required kw-only parameters + one with a default
        (methods.view_msg, {"channelname": "chan", "message_id": "1"}, True),
        (methods.view_msg, {"channelname": "chan", "message_id": "1", "encode_payload": "1"}, True),
        (methods.view_msg, {"channelname": "chan", "encode_payload": "1"}, False),
        # params must be a JSON object (dict)
        (methods.start_channel, ["chan"], False),
    ],
)
def test_check_params(rfn, params, expect_valid):
    valid, _expects = _check_params(rfn, params)
    assert valid is expect_valid


@pytest.fixture
def plugin_env():
    webapp_bundle._reset()
    yield
    webapp_bundle._reset()


def test_plugin_default_prefix(plugin_env):
    plugin = RemoteAdminPlugin()
    # no prefix by default: served at the root of the shared app
    assert plugin.webapp_prefix() == ""
    # instantiating registered the plugin into the shared bundle
    assert plugin in webapp_bundle._members


def test_plugin_prefix_from_settings(plugin_env, monkeypatch):
    monkeypatch.setitem(settings.__dict__, "REMOTE_ADMIN_CONFIG", {"url": "/admin"})
    assert RemoteAdminPlugin().webapp_prefix() == "/admin"


def test_plugin_prefix_normalized(plugin_env, monkeypatch):
    # a legacy '/' (or a trailing slash) still means the root
    monkeypatch.setitem(settings.__dict__, "REMOTE_ADMIN_CONFIG", {"url": "/"})
    assert RemoteAdminPlugin().webapp_prefix() == ""


def test_plugin_warns_on_ignored_host_port(plugin_env, monkeypatch, caplog):
    monkeypatch.setitem(
        settings.__dict__, "REMOTE_ADMIN_CONFIG", {"url": "/admin", "host": "localhost"}
    )
    with caplog.at_level(logging.WARNING):
        RemoteAdminPlugin()
    assert any("host/port are ignored" in rec.message for rec in caplog.records)


def test_plugin_deprecated_settings(plugin_env, monkeypatch, caplog):
    monkeypatch.setitem(
        settings.__dict__,
        "REMOTE_ADMIN_WEBSOCKET_CONFIG",
        {"host": "localhost", "port": "8091", "url": "/old"},
    )
    with caplog.at_level(logging.WARNING):
        plugin = RemoteAdminPlugin()
    assert plugin.webapp_prefix() == "/old"
    assert any("deprecated" in rec.message for rec in caplog.records)


def test_plugin_no_deprecation_warning_by_default(plugin_env, caplog):
    # REMOTE_ADMIN_WEBSOCKET_CONFIG is no longer part of the defaults,
    # so the deprecation must not fire unless the user defines it
    assert not hasattr(settings, "REMOTE_ADMIN_WEBSOCKET_CONFIG")
    with caplog.at_level(logging.WARNING):
        RemoteAdminPlugin()
    assert not any("deprecated" in rec.message for rec in caplog.records)


@pytest.fixture
def webapp_env(plugin_env, monkeypatch):
    """`plugin_env`, with the webapp on a free port."""
    monkeypatch.setitem(
        settings.__dict__, "WEBAPP_PLUGINS_CONFIG", {"host": "127.0.0.1", "port": 0}
    )


def _server_url():
    host, port = webapp_bundle._runner.addresses[0][:2]
    return f"http://{host}:{port}"


async def _mk_purged_channel(tmp_path: Path):
    """A started channel, `admin_chan`, that handled a message on the
    26th, 27th and 28th of February 2001 at 08:00, each with a `finess`
    meta (as a node would have stored), and whose store was then purged
    of the first two, which its journal has a line for.

    :return: The channel and the store ids of the 3 messages, in time order.
    """
    factory = msgstore.FileMessageStoreFactory(
        tmp_path / "store",
        journal_path=tmp_path / "journal",
        purge={"keep_messages": timedelta(days=2), "journal_keys": ["finess"]},
    )
    chan = BaseChannel(name="admin_chan", message_store_factory=factory)
    chan.add(Sleep(name="admin_sleep", duration=0))
    await chan.start()

    ids = []
    for day, finess in ((26, "0123"), (27, "0456"), (28, "0123")):
        msg = generate_msg(timestamp=(2001, 2, day, 8), message_content=f"document of the {day}th")
        await chan.handle(msg)
        await chan.message_store.add_message_meta_infos(msg.store_id, "finess", [finess])
        ids.append(msg.store_id)

    report = await chan.message_store.purge(now=datetime(2001, 3, 2, 12))
    assert sum(report["purged"].values()) == 2
    return chan, ids


@pytest.mark.usefixtures("clear_graph")
def test_list_msgs_journal(webapp_env, tmp_path):
    """`journal` makes the listing go on into the journal of the store,
    with items of the same shape, that tell they are purged; unasked,
    the listing is the one of the store, and a value that says neither
    yes nor no is refused.
    """
    async def scenario():
        plugin = RemoteAdminPlugin()
        await plugin.task_start()
        _chan, ids = await _mk_purged_channel(tmp_path)
        url = _server_url() + "/channels/admin_chan/messages"
        purged_items = [
            {
                "id": ids[0],
                "meta": {"state": "processed", "finess": ["0123"]},
                "timestamp": "2001-02-26T08:00:00.000000Z",
                "state": "processed",
                "purged": True,
            },
            {
                "id": ids[1],
                "meta": {"state": "processed", "finess": ["0456"]},
                "timestamp": "2001-02-27T08:00:00.000000Z",
                "state": "processed",
                "purged": True,
            },
        ]

        async with ClientSession() as cs:
            # unasked, or asked not to: what the store has
            async with cs.get(url) as resp:
                assert resp.status == 200
                stored_doc = await resp.json()
            assert [item["id"] for item in stored_doc["messages"]] == ids[2:]
            assert [item["purged"] for item in stored_doc["messages"]] == [False]
            assert stored_doc["total"] == 1
            for query in ("?journal=0", "?journal=false"):
                async with cs.get(url + query) as resp:
                    assert resp.status == 200
                    assert await resp.json() == stored_doc

            # asked: the purged messages too; the total is still the one of the store
            for query in ("?journal=1", "?journal=true"):
                async with cs.get(url + query) as resp:
                    assert resp.status == 200
                    doc = await resp.json()
                assert doc == {"messages": [*purged_items, *stored_doc["messages"]], "total": 1}
            assert list(purged_items[0]) == list(stored_doc["messages"][0])

            # along with the other parameters: a page from a purged message on,
            # a filter on a meta, the reversed order, groups
            for query, expect in (
                (f"&count=1&start_id={ids[0]}", ids[1:2]),
                (f"&count=5&start_id={ids[1]}", ids[2:]),
                ("&meta_exact_finess=0123", [ids[0], ids[2]]),
                ("&order_by=-timestamp&count=2", [ids[2], ids[1]]),
                ("&start_dt=2001-02-27T00:00:00&end_dt=2001-02-28T00:00:00", ids[1:2]),
            ):
                async with cs.get(url + "?journal=1" + query) as resp:
                    assert resp.status == 200
                    doc = await resp.json()
                assert [item["id"] for item in doc["messages"]] == expect
            async with cs.get(url + "?journal=1&group_by=state") as resp:
                assert resp.status == 200
                doc = await resp.json()
            assert [item["id"] for item in doc["messages"]["processed"]] == ids
            assert [item["purged"] for item in doc["messages"]["processed"]] == [True, True, False]
            # (a purged message is not one to page from when the journal is not asked for)
            async with cs.get(url + f"?start_id={ids[0]}") as resp:
                assert resp.status == 500

            # anything else is refused, as an `order_by` that cannot be
            for query in ("?journal=maybe", "?journal=", "?journal=True", "?journal=2", "?order_by=nope"):
                async with cs.get(url + query) as resp:
                    assert resp.status == 500
            async with cs.ws_connect(_server_url() + "/") as ws:
                await ws.send_json(
                    {"method": "list_msgs", "params": {"channelname": "admin_chan", "journal": "maybe"}}
                )
                answer = await ws.receive_json()
            assert answer["error"]["data"]["error"] == "`journal` cannot be 'maybe'"

        await plugin.task_stop()

    asyncio.run(scenario())


@pytest.mark.usefixtures("clear_graph")
def test_purged_msg_is_gone(webapp_env, tmp_path):
    """A purged message can be neither replayed, viewed nor previewed:
    it is gone (410), where an id that never was is not found (404);
    the websocket answer tells it was purged.
    """
    async def scenario():
        plugin = RemoteAdminPlugin()
        await plugin.task_start()
        chan, ids = await _mk_purged_channel(tmp_path)
        url = _server_url() + "/channels/admin_chan/messages"
        # an id of a purged day that the journal has no line for, and one that is none
        unknown_ids = ("20010226_080000000000_cafe", "nope")

        async with ClientSession() as cs:
            for action in ("replay", "view", "preview"):
                async with cs.get(f"{url}/{ids[0]}/{action}") as resp:
                    assert resp.status == 410
                    assert resp.reason == "purged"
                for unknown_id in unknown_ids:
                    async with cs.get(f"{url}/{unknown_id}/{action}") as resp:
                        assert resp.status == 404

            async with cs.ws_connect(_server_url() + "/") as ws:
                for method in ("replay_msg", "view_msg", "preview_msg"):
                    await ws.send_json(
                        {"method": method, "params": {"channelname": "admin_chan", "message_id": ids[1]}}
                    )
                    answer = await ws.receive_json()
                    assert answer["error"]["code"] == -32000
                    assert answer["error"]["message"] == f"Not found in {method}"
                    assert answer["error"]["data"]["error"] == (
                        f"message '{ids[1]}' was purged: only its journal line is left"
                    )

            # nothing was replayed
            assert await chan.message_store.total() == 1
            assert chan.processed_msgs == 3

            # the message the store still has is served: viewed, previewed, and replayed as a new one
            for action in ("view", "preview", "replay"):
                async with cs.get(f"{url}/{ids[2]}/{action}") as resp:
                    assert resp.status == 200
            assert await chan.message_store.total() == 2

        await plugin.task_stop()

    asyncio.run(scenario())


@pytest.mark.usefixtures("clear_graph")
def test_shell_list_journal(webapp_env, tmp_path):
    """The shell lists the purged messages when asked to, even those of
    a store that the purge left empty, and completes `journal=`.
    """
    async def scenario():
        plugin = RemoteAdminPlugin()
        await plugin.task_start()
        chan, ids = await _mk_purged_channel(tmp_path)
        report = await chan.message_store.purge(now=datetime(2001, 4, 1))
        assert sum(report["purged"].values()) == 1
        loop = asyncio.get_running_loop()

        async with ClientSession() as cs, cs.ws_connect(_server_url() + "/") as ws:
            out = StringIO()
            shell = RemoteAdminShell(ws, stdout=out)
            # (as the plugin runs the shell: off the loop, which serves its calls)
            await loop.run_in_executor(None, shell.onecmd, "select admin_chan")
            await loop.run_in_executor(None, shell.onecmd, "list")
            assert out.getvalue() == "No message yet.\n"

            await loop.run_in_executor(None, shell.onecmd, "list journal=1")
            assert out.getvalue().splitlines()[1:] == [
                f"2001-02-26T08:00:00.000000Z {ids[0]} processed",
                f"2001-02-27T08:00:00.000000Z {ids[1]} processed",
                f"2001-02-28T08:00:00.000000Z {ids[2]} processed",
                "Matched 3 message(s).",
            ]
            # the ids it listed are the ones it completes with
            assert shell.complete_list(f"start_id={ids[0]}") == [f"start_id={ids[0]}"]

            assert shell.complete_list("jou") == ["journal="]

        await plugin.task_stop()

    asyncio.run(scenario())


@pytest.mark.usefixtures("clear_graph")
def test_msg_payload_forms(webapp_env):
    """Replayed, viewed or previewed, a message comes with a str of its
    payload; with the encoded payload when asked to, which the shell
    does to print the message it builds back; and a value that says
    neither yes nor no is refused, before anything is replayed.
    """
    payload = "MSH|^~\\&|SENDER|FACILITY"

    async def scenario():
        plugin = RemoteAdminPlugin()
        await plugin.task_start()
        chan = BaseChannel(
            name="admin_chan", message_store_factory=msgstore.MemoryMessageStoreFactory())
        chan.add(Sleep(name="admin_sleep", duration=0))
        await chan.start()
        msg = generate_msg(message_content=payload)
        await chan.handle(msg)
        url = f"{_server_url()}/channels/admin_chan/messages/{msg.store_id}"
        loop = asyncio.get_running_loop()

        async with ClientSession() as cs:
            for action in ("view", "preview", "replay"):
                # unasked, or asked not to: a str of the payload
                for query in ("", "?encode_payload=0", "?encode_payload=false"):
                    async with cs.get(f"{url}/{action}{query}") as resp:
                        assert resp.status == 200
                        assert (await resp.json())["payload"] == payload
                # asked: the payload a message is built back from
                for query in ("?encode_payload=1", "?encode_payload=true"):
                    async with cs.get(f"{url}/{action}{query}") as resp:
                        assert resp.status == 200
                        assert Message.from_dict(await resp.json()).payload == payload

            # anything else is refused, and replays nothing
            processed = chan.processed_msgs
            for action in ("view", "preview", "replay"):
                for query in ("?encode_payload=maybe", "?encode_payload=", "?encode_payload=True"):
                    async with cs.get(f"{url}/{action}{query}") as resp:
                        assert resp.status == 500
            assert chan.processed_msgs == processed

            async with cs.ws_connect(_server_url() + "/") as ws:
                await ws.send_json({
                    "method": "view_msg",
                    "params": {
                        "channelname": "admin_chan", "message_id": msg.store_id, "encode_payload": "maybe",
                    },
                })
                answer = await ws.receive_json()
                assert answer["error"]["data"]["error"] == "`encode_payload` cannot be 'maybe'"

                out = StringIO()
                shell = RemoteAdminShell(ws, stdout=out)
                # (as the plugin runs the shell: off the loop, which serves its calls)
                await loop.run_in_executor(None, shell.onecmd, "select admin_chan")
                for command in ("view", "preview", "replay"):
                    printed = len(out.getvalue())
                    await loop.run_in_executor(None, shell.onecmd, f"{command} {msg.store_id}")
                    assert f"Payload: {payload!r}\n" in out.getvalue()[printed:]

        await plugin.task_stop()

    asyncio.run(scenario())
