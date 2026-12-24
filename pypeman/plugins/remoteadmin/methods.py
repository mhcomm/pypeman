"""Actual RPC methods for remote admin-ing.

This module contains the actual functions that, invoked from either the
shell or the web API, performed the work. See the private but mentioned
for documentation :func:`_remote_proc` decorator.
"""

from __future__ import annotations

import json
from datetime import datetime
from functools import wraps
from logging import getLogger
from typing import Any
from typing import Awaitable
from typing import Callable
from typing import Literal
from typing import ParamSpec
from typing import TypedDict
from typing import TypeVar
from typing import overload

from aiohttp import ClientWebSocketResponse
from aiohttp import web
from dateutil import parser as dateutilparser

from pypeman.channels import BaseChannel
from pypeman.channels import all_channels
from pypeman.channels import get_channel
from pypeman.exceptions import MessagePurged
from pypeman.message import Message

logger = getLogger(__name__)

_R_ = TypeVar("_R_")
_P_ = ParamSpec("_P_")


def _remote_proc(rfn: Callable[_P_, Awaitable[_R_]]):
    """Make a function into a compatible remote procedure.

    This means it get 2 new overloads on top of the normal call:
        * the first one makes it a compatible aiohttp URL handler;
        * the second one makes it perform a RPC through websocket.

    Each of these are used in difference places that needs to
    access the exact same functionality. This makes it consistent
    accros these places:
        * aiohttp URL handler;
        * remoteadmin CLI (both client- and server- side);
        * normal function call.

    For consistency again, decorated functions must only take
    keyword arguments:

        @_remote_proc
        async def hello(*, world): ...
    """

    @overload
    async def fn(req: web.Request) -> web.Response:
        """called from aiohttp registered url"""

    @overload
    async def fn(ws: ClientWebSocketResponse, *_: _P_.args, **kwargs: _P_.kwargs) -> _R_:
        """called from remoteadmin CLI (websocket client-side)"""

    @overload
    async def fn(*_: _P_.args, **kwargs: _P_.kwargs) -> _R_:
        """called from websocket server-side (regular call)"""

    @wraps(rfn)
    async def fn(maybe_req_or_ws=None, /, **kwargs):
        # called from aiohttp registered url
        if isinstance(maybe_req_or_ws, web.Request):
            req = maybe_req_or_ws
            try:
                res = await rfn(**req.match_info, **req.rel_url.query)
            except MessagePurged as e:
                # (a reason phrase without the detail, for the reason told below)
                logger.info("%s gone: %s", req.rel_url, e)
                raise web.HTTPGone(reason="purged")
            except LookupError as e:
                # the detail carries user-controlled text (the url
                # id): a newline in it makes aiohttp reject the
                # reason phrase and answer 500 instead of 404
                logger.info("%s not found: %s", req.rel_url, e)
                raise web.HTTPNotFound(reason="not found")
            return web.json_response(res)

        # called from remoteadmin CLI (websocket client-side)
        if isinstance(maybe_req_or_ws, ClientWebSocketResponse):
            ws = maybe_req_or_ws
            await ws.send_json({"method": rfn.__name__, "params": kwargs})
            res = await ws.receive_json()
            if "error" in res:
                raise RuntimeError(res["error"]["message"])
            return res["result"]

        # called from aiohttp websocket server-side
        # (or any other regular call uses)
        return await rfn(**kwargs)

    fn.is_remote_proc = True
    return fn


def _get_channel(channelname: str) -> BaseChannel:
    """`get_channel` but raising (instead of None) when not found."""
    chan = get_channel(channelname)
    if chan is None:
        raise LookupError(f"no channel named {channelname!r}")
    return chan


class ChannelAsDict_(TypedDict):
    name: str
    short_name: str
    verbose_name: str
    status: Literal["STARTING", "WAITING", "PROCESSING", "STOPPING", "STOPPED", "PAUSED"]
    has_message_store: bool
    processed: int
    subchannels: list[ChannelAsDict_]


@_remote_proc
async def list_channels() -> list[ChannelAsDict_]:
    chans = []
    for chan in all_channels:
        chan_dict = chan.to_dict()
        if chan_dict["has_message_store"]:
            chan_dict["subchannels"] = chan.subchannels()
        chans.append(chan_dict)
    return chans


class StartStopChannel_(TypedDict):
    name: str
    status: Literal["STARTING", "WAITING", "PROCESSING", "STOPPING", "STOPPED", "PAUSED"]


@_remote_proc
async def start_channel(*, channelname: str) -> StartStopChannel_:
    """Start the specified channel.

    :params channelname: Name of the channel to start.
    """
    chan = _get_channel(channelname)
    await chan.start()
    return {
        "name": chan.name,
        "status": BaseChannel.status_id_to_str(chan.status),
    }


@_remote_proc
async def stop_channel(*, channelname: str) -> StartStopChannel_:
    """
    Stop the specified channel

    :params channelname: The channel name to stop.
    """
    chan = _get_channel(channelname)
    await chan.stop()
    return {
        "name": chan.name,
        "status": BaseChannel.status_id_to_str(chan.status),
    }


# TODO(MR-local): remove once #322
class MessageStore_StoredEntry_(TypedDict):
    id: str  # store-dependant id, different from message.uuid
    meta: dict[str, list[str]]  # store-related meta, different from message.meta
    message: Message
    state: Message.State_  # TODO: remove in favor of _['meta']['state']
    purged: bool


class ListMsgsItem_(TypedDict):
    id: str
    meta: dict[str, list[str]]
    timestamp: str  # "%Y-%m-%dT%H:%M:%S.%fZ" -- could/should be changed to an actual timestamp
    # TODO(MR-local): use `Message.State_` once #322
    state: Literal["pending", "processing", "error", "rejected", "processed", "UNKNOWN"]
    purged: bool  # only its journal line is left: it can be neither replayed, viewed nor previewed


class ListMsgs_(TypedDict):
    messages: list[ListMsgsItem_] | dict[str, list[ListMsgsItem_]]
    total: int


def _entries_to_listmsg_res(entries: list[MessageStore_StoredEntry_]) -> list[ListMsgsItem_]:
    "use by list_msgs to transpose search result to JSON-sendable ones"
    return [
        {
            "id": entry["id"],
            "meta": entry["meta"],
            "timestamp": entry["message"].timestamp_str(),  # tag: not an actual timestamp...
            "state": entry["state"],
            "purged": entry["purged"],
        }
        for entry in entries
    ]


@_remote_proc
async def list_msgs(*, channelname: str, **search_kwargs: str) -> ListMsgs_:
    """List and search through messages in a channel's store.

    This is a direct call to :meth:`MessageStore.search`. The returned
    object differ in that it does not contain the messages themselves,
    making it lighter and easier to JSON-serialize.

    Like other remote procedure, all arguments are plain str and thus
    'meta'-based searches must use `'meta_..'`.

    `journal` ("1" or "true"; "0" or "false" to say no) also lists the
    purged messages that the journal of the store has a line for: what
    is left of them is their id, timestamp, state and a few meta, and
    they are the listed messages that are `purged`. The `total` remains
    the number of messages in the store.
    """
    # validate and convert arguments as needed,
    # at the same time collect the meta-based args
    kwargs: dict[str, str | int | bool | datetime] = {}
    metargs: dict[str, str] = {}

    for name, val in search_kwargs.items():
        if name == "count":
            val = int(val)
        elif name == "order_by":
            if val not in {"timestamp", "state", "-timestamp", "-state"}:
                raise ValueError(f"`order_by` cannot be {val!r}")
        elif name == "group_by":
            if val not in {"state"}:
                raise ValueError(f"`group_by` cannot be {val!r}")
        elif name in {"start_dt", "end_dt"}:
            val = dateutilparser.isoparse(val)
        elif name == "journal":
            if val not in {"1", "true", "0", "false"}:
                raise ValueError(f"`journal` cannot be {val!r}")
            val = val in {"1", "true"}

        elif name.startswith("meta_"):
            metargs[name[5:]] = val
            continue  # don't add it to kwargs..

        kwargs[name] = val

    chan = _get_channel(channelname)

    found: ... = await chan.message_store.search(**kwargs, meta=metargs)
    # TODO(MR-local): annotations above and below unnecessary once #322
    # (well truthfully, it would also need hinting in `get_channel` and `BaseChannel`)
    found: list[MessageStore_StoredEntry_] | dict[str, list[MessageStore_StoredEntry_]]
    return {
        "messages": (
            {group: _entries_to_listmsg_res(found[group]) for group in found}
            if isinstance(found, dict)  # otherwise it's a list
            else _entries_to_listmsg_res(found)
        ),
        "total": await chan.message_store.total(),
    }


# TODO: proper type once Message.to_dict is annotated
Message_AsDict_ = Any


def is_payload_encoding_asked(encode_payload: str) -> bool:
    """Tell what the `encode_payload` argument of a remote procedure asks for.

    Like every argument of a remote procedure it comes as a plain str:
    "1" or "true" ask for the payload pickled and base64 encoded, the
    form :meth:`Message.from_dict` reads back; "0" or "false", the
    default, ask for a readable str of the payload.
    """
    if encode_payload not in {"1", "true", "0", "false"}:
        raise ValueError(f"`encode_payload` cannot be {encode_payload!r}")
    return encode_payload in {"1", "true"}


@_remote_proc
async def replay_msg(*, channelname: str, message_id: str, encode_payload: str = "false") -> Message_AsDict_:
    """Replay a message through the given channel.

    The message must of course exist in the channel's store.

    :param encode_payload: see :func:`is_payload_encoding_asked`
    :return: see :meth:`Message.to_dict`
    """
    is_encoding_asked = is_payload_encoding_asked(encode_payload)
    chan = _get_channel(channelname)

    msg_res = await chan.replay(message_id)
    return msg_res.to_dict(encode_payload=is_encoding_asked)


@_remote_proc
async def view_msg(*, channelname: str, message_id: str, encode_payload: str = "false") -> Message_AsDict_:
    """Retrieve a message from the given channel.

    The message must of course exist in the channel's store.

    :param encode_payload: see :func:`is_payload_encoding_asked`
    :return: see :meth:`Message.to_dict`
    """
    is_encoding_asked = is_payload_encoding_asked(encode_payload)
    chan = _get_channel(channelname)

    msg_res = (await chan.message_store.get(message_id))["message"]
    return msg_res.to_dict(encode_payload=is_encoding_asked)


@_remote_proc
async def preview_msg(*, channelname: str, message_id: str, encode_payload: str = "false") -> Message_AsDict_:
    """Retrieve a message with its payload truncated to 1000 characters.

    The message must of course exist in the channel's store.

    :param encode_payload: see :func:`is_payload_encoding_asked`
    :return: see :meth:`Message.to_dict`
    """
    is_encoding_asked = is_payload_encoding_asked(encode_payload)
    chan = _get_channel(channelname)

    msg_res = await chan.message_store.get_preview_str(message_id)
    return msg_res.to_dict(encode_payload=is_encoding_asked)


@_remote_proc
async def push_msg(*, channelname: str, payload: str, meta: str) -> Message_AsDict_:
    """Push a message for the channel to handle.

    `meta`, if not empty, is expected to be a JSON object (ie python
    dict).

    :return: see :meth:`Message.to_dict`
    """
    chan = _get_channel(channelname)

    result = await chan.handle(Message(payload=payload, meta=json.loads(meta) if meta else None))
    return result.to_dict()
