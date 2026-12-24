# [Changelog](https://github.com/mhcomm/pypeman/releases)
## [0.6.8](https://github.com/mhcomm/pypeman/compare/0.6.7...0.6.8)
* `MessageStore.search` with a filter (`text`, `rtext` or `meta`) no longer re-reads the
  first entry of the span when a single entry is still needed: a `count=1` search found
  nothing unless the earliest entry matched, and a page could come back one entry short
  or with its first entry twice.
* `MessageStore.search` walks its time span one day at a time and stops as soon as
  `count` entries matched; with `start_id` it begins at the day of that id. A page costs
  the days it takes its entries from instead of the whole span (the file store lists and
  reads no other day folder), so paging through a long history stays cheap. Results are
  unchanged. A `MessageStore` subclass written outside pypeman must now implement
  `_span_days(start_dt, end_dt)` and `_id_timestamp(id)` (see their docstrings).
* Message stores can be purged. The store factories take a purge policy (keyword
  arguments `purge`, the default policy, `purge_by_store`, the policy of specific stores,
  and `journal_path`): `keep_messages` tells how long a message stays in its store, and
  `MessageStore.purge()` deletes the whole days that are older, whatever the state of the
  messages. A store whose policy has `journal_keys` or `journal_presence_keys` is
  journaled: before the messages of a day are deleted, one line per message (id,
  timestamp, state, and the named store meta, a presence key only telling whether there
  was a value) is written to `<journal_path>/<store_id>/<yyyy>/<mm>/<dd>.jsonl.gz`,
  a public format. The journal is expired by whole months, after `keep_journal`. A policy
  that cannot be followed (a negative duration is one) raises `PypemanConfigError` when
  the factory is built. See `docs/purge.rst`.
* New command `pypeman purge [--dry-run] [--force] [STORE_ID ...]` (`PurgePlugin`, on by default),
  meant for a cron, beside the running pypeman: it purges the stores named, or every
  store found on disk (the ones whose channel is gone too), prints one line per store,
  and exits with 1 when anything went wrong, or when the project has no message store
  at all (the settings of another project). It starts no channel nor endpoint, and
  leaves the retry stores alone. A store whose journal folder exists while its policy
  names no journal key (any more) is not purged, which is an error; a journal that has
  neither a store nor a policy is kept, with a warning. `--force` deletes these journals
  (the store is then purged) and, as a whole, the stores that no channel uses; it is
  meant to be run by hand, after `--dry-run --force`, which tells where each of them
  is. When several factories find the same store (they were given the same folder), the
  store of a channel is purged by the factory of that channel only, and a store that no
  channel uses is not purged, which is an error.
* For the purge, a `MessageStoreFactory` subclass written outside pypeman must now
  implement `list_stores_on_disk()`; a `MessageStore` subclass may implement
  `_clean_day(day)`, `_clean_before(before)` and `_day_select(day, start_dt, end_dt)`.
  `DatabaseMessageStore._delete` now commits: a deletion that no later write committed
  was lost when the connection closed.
* `MessageStore.search(journal=True)` also gives the purged messages that the journal of
  the store has a line for: entries under the id they had, with their timestamp, their
  state and the meta the journal kept, and no payload (`text` and `rtext` never match
  them). The admin API takes it as `journal=1` (`GET /channels/<name>/messages?journal=1`,
  `list journal=1` in the shell), with an answer of the same shape. Without it nothing
  more is given, and the journal is not read. A purged message still cannot be replayed, viewed
  nor previewed. The file store tells that it was purged: the error is the new
  `pypeman.exceptions.MessagePurged` (a `LookupError`), and the admin API answers 410
  where an unknown id gets 404; for the other stores it is not found, as before.
* The admin API answers the payload of a message as a readable str again (`replay`, `view`
  and `preview`, over the web API and the ws RPC), as 0.6.6 did: since 0.6.7 it was always
  pickled and base64 encoded, which only `Message.from_dict` reads. The encoded form is now
  asked for with `encode_payload=1` (or `true`), which the shell does to print the message.
* Every entry of a message store (`MessageStore.get`, `get_many` and `search`) and every
  message of the admin API listing (`GET /channels/<name>/messages`, `list_msgs`) has a new
  `purged` key: true for a purged message, which only `journal` gives, false for a stored
  one. A `MessageStore` subclass written outside pypeman that overrides `get` or `get_many`
  must give it too.
## [0.6.7](https://github.com/mhcomm/pypeman/compare/0.6.6...0.6.7)
* Add python 3.11, 3.12, 3.13 and 3.14 compatibility
* remove python 3.8 and 3.9 from supported versions
* the `pytest-asyncio<1.0` test pin is lifted (pytest-asyncio 1.x is required for py3.14)
* CLI reworked: argparse + plugin architecture (`plugin_mgr`, `pypeman.plugins`).
  Commands: `start`, `graph`, `listplugins`, `printsettings`, `shell`.
  Removed: `stop`, `pyshell`, `debug`, `test`, `pytest`, daemon mode, `--reload`,
  `--remote-admin` (stop pypeman with Ctrl-C).
  Dropped dependencies: click, daemonlite, websockets, jsonrpcserver, jsonrpcclient,
  requests, ipython.
* `graph` now builds a structured representation of the channels first and gains
  `--format {ascii,dot,json}`; the JSON output describes channels, nodes, fork/when/case
  (with conditions) and the special end-node paths. `--special final` no longer crashes.
* startproject revived as a standalone `pypeman-startproject` script.
* The `pypeman_tool` script is removed, together with the `pypeman.tool_commands`
  dispatcher and the `pypeman.tools.view_store` / `pypeman.tools.send_from_store`
  modules it exposed. Nothing replaces them yet; a project still needing them should
  vendor the code from 0.6.6.
* New setting `DISABLED_PLUGINS`: dotted paths of `PLUGINS` entries to deactivate, so a
  project can drop a default plugin without restating the whole `PLUGINS` list. An entry
  not present in `PLUGINS` raises at startup (typo protection), and `listplugins` reports
  the deactivated ones.
* Plugins can expose web endpoints through a shared web app (`BundledWebappPluginMixin`,
  configured with `settings.WEBAPP_PLUGINS_CONFIG`).
* New `HealthPlugin` (on by default): `GET /health` on the shared web app reports an
  overall ok/degraded status, version, process and event-loop info, and per-channel
  status, in-flight processing time, retry state, store count and last message/error
  times (`GET /health/channels/<name>` for a single channel). Configured with
  `HEALTH_CONFIG` (`url` prefix, `degraded_error_window`).
* New `MetricsPlugin` (on by default): `GET /metrics/channels[/<name>]` serves
  per-channel JSON stats (message/error counts, mean/min/max processing time), with
  optional `start_dt`/`end_dt` time-range stats computed from the message store metas;
  `GET /metrics` serves the Prometheus text format and `GET /metrics/live` the same
  live snapshot as JSON. Configured with `METRICS_CONFIG` (`url` prefix).
* `RetryFileMsgStore` tracks `retry_attempts` (failed replays since it entered retry
  mode, back to 0 once the backlog is drained) and `retry_mode_since` (recovered from
  the oldest still deferred message when a restart finds a non-empty store, so a
  long-stuck channel stays visible across restarts);
  `MessageStore.get_message_metas(start_dt, end_dt)` returns store metas over a time
  span without deserializing the messages;
  `MessageStore.update_message_meta_infos(id, infos)` writes several meta infos in one
  read/write cycle.
* Remote admin is served on the shared web app, under an optional URL prefix
  (`REMOTE_ADMIN_CONFIG["url"]`, empty by default: the API stays at the root);
  host/port come from `WEBAPP_PLUGINS_CONFIG`.
  `REMOTE_ADMIN_WEBSOCKET_CONFIG`/`REMOTE_ADMIN_WEB_CONFIG` are deprecated (only read,
  with a warning, when defined in the project settings). Legacy `pypeman.remoteadmin`
  module removed.
* Channels fire `events.msg_processing_start` / `events.msg_processing_end` around the
  processing of every message. Handlers (typically registered by a plugin from its
  `task_start`) may enrich `msg.meta` before the message store copy — except on a
  forked subchannel, which stores its copy before its own events fire — and a raising
  handler is logged instead of breaking the channel (`Event.fire_safely`).
* New plugin `pypeman.plugins.msgmetaextender.MsgMetaExtenderPlugin` (on by default,
  deactivatable through `settings.DISABLED_PLUGINS`), tagging every message store
  entry with processing facts: `process_time`, `input_size`/`input_type`,
  `output_size`/`output_type`, `content_type` and `ctx_size`. Those metas are written
  to the store entry only, never to `msg.meta`, so they stay out of the nodes' way.
* Health and metrics count deliberately dropped messages apart from errors: new
  `dropped` key (`/health` channel docs and totals, `/metrics/channels` since_start),
  `dropped_total` in `/metrics/live` and the `pypeman_channel_dropped_total` Prometheus
  counter.
* FIX `/health` stayed `degraded` forever as soon as a fork dropped a message, and
  messages refused by a stopping channel were counted as errors.
* FIX `MergeChannel` counted the messages of its input channels twice in the health and
  metrics totals; they are now reported under the merge channel only.
* FIX settings loading no longer fails when the project leaves `RETRY_STORE_PATH = None`.
* FIX remote admin ws RPC rejected every call with parameters; `view_msg` (and the
  `/view` + `/preview` routes) crashed; `shell` host/port arguments were ignored and
  several shell outputs were wrong.
* FIX `MessageStore.get_message_metas` (hence the `/metrics` time-range stats) no
  longer fails outright when a single message has a missing or corrupt store meta:
  that message is skipped with a warning.
* FIX remote admin no longer puts the url-decoded message id into the HTTP reason
  phrase of its 404s (a newline in the id made older aiohttp answer 500 instead).
* The `/metrics` Prometheus min/max processing-time gauges are renamed
  `pypeman_channel_processing_seconds_minimum` / `_maximum` (they used to hide under
  the `_seconds` SUMMARY family name).
* FIX the ftp channel test failing at random: its last assert did not wait for the
  fire-and-forget download task before checking the mock (the other asserts of that
  test were already fixed for the same race in 0.5.1).
* Logging revamp:
* - New `pypeman.helpers.logging.LogContextFilter` logging filter injecting `%(msg_id)s` (msg uuid) and `%(channel)s` (channel short name, omitted on records already emitted through the channel's own logger) in all records emitted while a message is processed, empty outside message processing. Wired in default LOGGING and startproject template; add `%(channel)s%(msg_id)s` to your formatter + the filter to your handlers to use it
* - Per-channel loggers renamed from `pypeman.channels.<full.dotted.path>` to `pypeman.channels.<short_name>`; a fork/when/case sub channel without its own message store logs under the nearest channel that has one (the root channel failing that, new `BaseChannel.log_name`), so per-channel log splitting gives one file per store
* - Log message texts now carry the message short uuid (new `Message.short_uuid` property, first 8 chars) in channel and node per-message lines, and the channel short name in lifecycle lines (start/stop, msg receipt, pause/retry)
* - New DEBUG lines to follow a message's path end to end: msg infos on receipt (timestamp, payload type and length, meta), message store id, entry into init/join/drop/reject/fail/final node sections, node enter/exit with payload type and processing duration, ctx storing (store_input_as/store_output_as), subchannel fork, ConditionSubChannel/case routing decisions, yielded submessages, cron trigger, outgoing http request, mllp acks
* - New INFO/WARNING lines on interesting I/O events, with payload byte length where relevant: filewatcher file detection, http request received/mllp message received, ftp file downloaded, FileWriter/FTPFileWriter file written, FileMover/FileCleaner/FTPFileDeleter file moved/deleted, Email sent, MLLP connection made, HttpRequest node response with status >= 400 (WARNING); "msg dropped"/"msg rejected" lines now include the exception reason
* - Log level policy: INFO = msg received + final outcome (processed/dropped) + channel start/stop, WARNING = reject/retry/pause, ERROR = processing failures (still without duplicate traceback), DEBUG = full per-message trace (node enter/exit, inject, subchan fork/join)
* - Nodes now log through their channel's logger (`BaseNode.logger` property, custom logger still assignable)
* - f-string log calls converted to lazy %-style (nodes, retry, msgstore)
* - `MSG_CTXVAR` moved to `pypeman.helpers.logging` (still importable from `pypeman.channels`); it is now set during any channel handle/inject processing
* Event loops are now resolved with `asyncio.get_running_loop()` at call time instead of
  being captured at construction (`asyncio.get_event_loop()` there is deprecated since
  Python 3.10). The `loop=` constructor params stay accepted but are ignored, except on
  channels where the attribute is still used by the `handle_and_wait` sync test bridge
  (`PypeTestCase` keeps injecting it). The deprecated `aiohttp.TCPConnector(loop=...)`
  argument is no longer passed. Custom persistence backends no longer receive a `loop`
  kwarg from `get_backend()`.
* Breaking Changes:
* - Channel *short* names must now be unique (duplicate subchannel short names raise NameError at import)
* - Log level pins on full dotted subchannel logger names must use the subchannel short name instead

### Breaking for downstream projects

Upgrading a project to this release needs code changes; check these before deploying.

* The `pypeman.graph` module is gone. `load_project()` moved to `pypeman.project`; the
  graph drawing helpers were replaced by the `graph` command's structured builders in
  `pypeman.plugins.graph`.
* `pypeman start` takes no options any more: `--no-daemon`, `--reload` and
  `--remote-admin` were removed along with daemon mode, so a launcher passing them now
  dies on an argparse error. Run plain `pypeman start` under your process supervisor and
  stop it with Ctrl-C / SIGINT; the `stop`, `debug`, `pyshell`, `test` and `pytest`
  commands are gone too.
* Remote admin host and port now come exclusively from `WEBAPP_PLUGINS_CONFIG`
  (default `localhost:8091`); host/port set in `REMOTE_ADMIN_CONFIG` or in the
  deprecated `REMOTE_ADMIN_WEBSOCKET_CONFIG` / `REMOTE_ADMIN_WEB_CONFIG` are ignored,
  and the separate web-client server (port 8090 by default) no longer exists - the API
  and the client are served by the same web app. A client hardcoding
  `http://127.0.0.1:8091` can fail against the `localhost` default when that resolves
  to `::1` first; such projects should pin
  `WEBAPP_PLUGINS_CONFIG = {"host": "127.0.0.1", "port": 8091}`.
* `pypeman.helpers.logging` still has no `LogContextFilter`: a project whose logging
  configuration declares that filter needs the pending logging rework, so this release
  and that one have to be deployed together.

## [0.6.6](https://github.com/mhcomm/pypeman/compare/0.6.5...0.6.6)
* FileWriter node: Don't raise "group not exist" error at startup

## [0.6.5](https://github.com/mhcomm/pypeman/compare/0.6.4...0.6.5)
* HttpRequest node: Add callable headers + FIX add_meta param
* FileWriter node: add grp change + encoding

## [0.6.4](https://github.com/mhcomm/pypeman/compare/0.6.3...0.6.4)
* FIX suchan message store exception

## [0.6.3](https://github.com/mhcomm/pypeman/compare/0.6.2...0.6.3)
* FIX replay and inject in subchannels + lil tests cleanup

## [0.6.2](https://github.com/mhcomm/pypeman/compare/0.6.1...0.6.2)
* Add encoding param to Filewatcher
* HttpRequest: Add possibility to get the url from msg.meta

## [0.6.1](https://github.com/mhcomm/pypeman/compare/0.6.0...0.6.1)
* Add country codes and encoding in hl7 ack
* Use store-related meta, not message meta to create msgstore's message meta key
* Add cookies in Http Request out meta if add_meta param is set
* FIXS:
* - Fix search in filemessagestore that sometimes crash for old messages
* - fix bug : Subchannels always set message state to processed even if it have to be in other state
* - fix bug: If multiples messages are passed to a same subchannel, the subchannel doesn't wait the end of firsts messages before processing the others, it run them all in prallel (as the subchannel doesn't await its process(), but create an asyncio task)
* - FIX: Basenode.__str__ not working if no chan
* - Correcting HTTP channel status return in msg.meta

## [0.6.0](https://github.com/mhcomm/pypeman/compare/0.5.10...0.6.0)
* Add BaseChannel.inject method
* Refactorisation of node calls (node calls are on BaseChannel now instead of being in BaseNode)
* Store and search for meta infos
* Refactorisation of init|join|drop|reject|fail|final nodes call into a single function named call_special_nodes
* Add AutoRetry feature to nodes (+ add RetryFileMessageStore)
* Breaking Changes:
* - Now conditional subchannel raise an EndIteration at the end instead of returning the msg
* Know bugs:
* - The change state doesn't work with conditional subchannels that have a message store (the base message remains in wait_retry state after a successful retry)
* - end nodes are not called for the first message put in the retry store
* - Different behaviour with errors in join nodes between handle and inject (if error occur in join nodes in handle, fail nodes are called, in inject it's not the case)

## [0.5.10](https://github.com/mhcomm/pypeman/compare/0.5.9...0.5.10)
* Fix Filewatcher logging problem
* PypemanTestCase.get_channel now call channels.get_channel

## [0.5.9](https://github.com/mhcomm/pypeman/compare/0.5.8...0.5.9)
* add init nodes that are called before channel subhandle
* Add possibility to extend end nodes
* add possibility to search channels by short_name 
* Add end node search (in chan.get_node)
* msgstore: add start_id param instead of start to have optimized filtering
* msgstore: list channels API now returns only chans with a msgstore
* HttpRequestNode: new add_meta param to add headers in out msg meta
* HttpChannel: Add possibility to return other types than string in the response
* Fix duplicate err logging
* New nodes:
* - MsgFuncNode
* - FuncNode
* - UseMetaFromCtx
* - EmptyMeta
* - Reject

## [0.5.8](https://github.com/mhcomm/pypeman/compare/0.5.7...0.5.8)
* Persistence: add search_ids_by_value and get_num_entries functions
* Http Plugin: list message view default order reversed (-timestamp)

## [0.5.7](https://github.com/mhcomm/pypeman/compare/0.5.6...0.5.7)
* Add MergeChannel
* FileMessageStore: don't use path as id, only basename
* Message.to_dict: add a param to avoid pickling and encoding the payload

## [0.5.6](https://github.com/mhcomm/pypeman/compare/0.5.5...0.5.6)
* Fix backend loop argument for tests
* Robustify CI
* HttpChannel: add headers and msg.content_type meta data
* Add command to view and send from store
* HttpRequest node: Respect of env vars + add url meta info in out msg
* MsgStore: Add infos in msg meta
* Add a verbose name to channels

## [0.5.5](https://github.com/mhcomm/pypeman/compare/0.5.4...0.5.5)
* Fix store_output_as
* Fix remote admin

## [0.5.4](https://github.com/mhcomm/pypeman/compare/0.5.3...0.5.4)
* Change ReadTheDocs config file from v1 to v2
* FIX subchannel endnodes that was launched ever if the msg doesn't enter in the subchan
* HTTPRequest node: allow callable http params + nested dicts in url building
* First Version of the remote Admin Plugin
* Fix endnodes that have a modified msg

## [0.5.3](https://github.com/mhcomm/pypeman/compare/0.5.2...0.5.3)
* Fix HttpRequest: ssl_verify = False not working
* Fix Mllp and http speed responses not working
* Change some logging.exceptions to logging.error to avoid duplicate traceback
* HttpRequest: move parsing outside the handle_request func to simplify overwriting
* add log
* Add HL72Python encoding extension

## [0.5.2](https://github.com/mhcomm/pypeman/compare/0.5.1...0.5.2)
* Fix for nodes.HTTPRequest PATCH method that don't send anything
* rm ssl.PROTOCOL warning

## [0.5.1](https://github.com/mhcomm/pypeman/compare/0.5.0...0.5.1)
* FIX hl7 mllp endpoint + add mllp chan tests
* Add HttpRequestNode Json sending
* add BaseChannel,MLLPChannel, HTTPChannel and BaseNode logs
* FIX ftp channel tests that randomly fails due to don't wait end chann process before assert
* load_graph func can now reload project if already imported
* Fix socket endpoint address already in use + rm code covering check
* dependabot fixes for node dependencies


## [0.5.0](https://github.com/mhcomm/pypeman/compare/0.4.1...0.5.0)
* remove python 3.6 from supported versions
* Add python 3.9 and python 3.10 compatibility
* Add join/drop/reject/final nodes to lauch at end of channels
* Add a wait_subchans param to BaseChannel to wait for subchannels and bring up their Exceptions to main channel
* New Nodes:
* - FileCleaner
* - FileMover
* - CSV2Python
* - Python2CSVstr
* - CSVstr2Python
* - YielderNode
* Nodes and Channels Improvements:
* - FileWriter Node has a param `create_valid_file` to create acknowledgment file
* - Add cookies in HttpRequestNode
* - Add a `real_extensions` param to FileWatcherChannel to permits to convert filename from acknowledgement file and open associated file
* - Add `binary` param to HttpRequestNode to handle binary requests
* - Add `json` param to HttpRequestNode to convert responses
* RemoteAdmin:
* - Add `view` and `preview` commands 
* - Add date filters in search command
* - Search command can now search a regex

## [0.4.1](https://github.com/mhcomm/pypeman/compare/0.4.0...0.4.1)
* cleanup: rmv bad logs (too verbose combine + file watcher logs)
* change repr string for channels
* fix graph command (sub nodes were missing)
* add print_graph command to cli_mode
* allow None nodes and nested lists for channel.append()
## [0.4.0](https://github.com/mhcomm/pypeman/compare/0.3.5...0.4.0)
* remove python 3.5 from supported versions.
* create a node to combine contexts
* some refactoring for better reuse and a sample project
* some more refactoring and cleanup mv code out of commands, comments, rmv py2 code
* add a first version of a plugin manager. (requires py3.6)

## [0.3.5](https://github.com/mhcomm/pypeman/compare/0.3.4...0.3.5)
* fix regression #133 (pypeman pytest regression for additional args)
* fix issue with aiohttp (with -> async with)
* fix #135 (pypeman pytest has exitcode !=0 on errors)
* first implementation of #129 (printsettings)

## [0.3.4](https://github.com/mhcomm/pypeman/compare/0.3.3...0.3.4)
* http channels have now get params and match info from the urls in their meta
* new settings.PROJECT_MODULE var (allows to override default mod name if desired)
* add signal handlers + minor cleanup
* ensure, that pytest errors result in an exitcode, so that CI aborts
* unit tests pass now also on 12th of each month
* got rid of prints (or converted them to logs)
* signal handlers updated for newer asyncio versions
* helper addeds for asyncio BW compatibility
* fix bug #55 (pytest issues) filewatcher sleeps can be interrupted
* fix bug #72 (node name uniqueness)
* tests running now with newer python versions
* replace begins with click
* improve https client cert errors

## [0.3.3](https://github.com/mhcomm/pypeman/compare/0.3.2...0.3.3)

* fix unit tests
* satisfy new flake version
* can add params for test
* pytest for pypeman tests
* version in setup.py
* fix mllp_endpoint
* switch to pytest coverage

## [0.3.2](https://github.com/mhcomm/pypeman/compare/0.3.1...0.3.2)

* Socket endpoint (use for HTTP and MLLP)
* Reuse port option
* Fix filewatcher, don't silence all exceptions
* Allows remote admin via reverse proxy
* Fix http endpoint setup route
* Redirect '/' to 'index.html' for web admin
* Pytest
* Testing uses free tcp port
* Freeze version of jsonrpcclient, jsonrpcserver, websocket
* Flake8

## [0.3.1](https://github.com/mhcomm/pypeman/compare/0.3.0...0.3.1)

* Fix HTTPchannel fail without http_args

## [0.3.0](https://github.com/mhcomm/pypeman/compare/0.2.0...0.3.0)

* Add remote admin throught websocket
* Add shell and pyshell remote admin client
* Add alpha version of webclient
* Enhance HTTP request node to allow POST
* Nodes have now persistent context between executions
* Fix loop cleaning between each test
* Fix error on drop node with generator
* Fix broken HTTP endpoints with more than one channel

## [0.2.0](https://github.com/mhcomm/pypeman/compare/0.1.0...0.2.0)

* Migrate to python 3.5 syntax and stop py34 compatibility
* Test over py35 and py36
* Rewrite FileReader for better naming
* Improved slow loop testing
* Json node has indent parameter

## [0.1.0](https://github.com/mhcomm/pypeman/compare/0.1.0...0.0.1a1)

* Add new "test" command to test your channels
* Add case channel construction
* Add node option to log output
* Add option to report slow tasks
* Add FTP channel/nodes
* Add Email node
* Add Base 64 node
* Add sleep node
* Ensure message order in channel processing
* Code organization refactoring
* Add some action in channel
* Add Message Store
* Better lazyloading of optional contribs
* Better documentation
* Better naming consistency

## [0.0.1a1](https://github.com/mhcomm/pypeman/compare/0.0.1a1...0.0.1a1)

* First version

