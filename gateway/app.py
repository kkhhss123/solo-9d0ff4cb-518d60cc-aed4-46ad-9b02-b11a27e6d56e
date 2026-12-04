"""Firmware upload gateway (HTTP/1.1 reverse proxy, streaming).

The gateway accepts HTTP/1.1 POST requests carrying a ``Content-Length`` body
and forwards the request body to the upstream *as the bytes arrive* - it never
buffers a whole firmware image.

Mid-stream rejection (the core scenario)
----------------------------------------
The upstream (device update station) may answer **while the request body is
still in flight**, typically with ``413 Payload Too Large``. The gateway then:

1. stops forwarding request bytes to the upstream immediately;
2. relays the upstream status line, reason and body to the uploader even when
   the uploader has paused sending and is blocked waiting for an answer;
3. after sending that receipt it either
     a. closes the client connection (the client reconnects for the next
        upload), or
     b. reads and discards the rest of *this* request body and keeps the
        keep-alive connection open for the next request.

Mirrored fan-out: ``POST /upload/mirror``
-----------------------------------------
When one or more ``--mirror-upstream NAME=HOST:PORT`` destinations are
configured, ``POST /upload/mirror`` streams the same request body to **all**
of them at once (each site is asked for ``--mirror-path``), so a release
script uploads the firmware only once:

* every site owns a **bounded** per-site queue (``--mirror-buffer-chunks``
  chunks of 64 KiB) - memory use never grows with the firmware size;
* a slow site first fills its own queue, then backpressure paces the
  uploader (``--mirror-slow-mode backpressure`` makes that immediate by
  shrinking the per-site buffer to one chunk; ``buffer`` lets fast sites
  run ahead within the bounded buffer);
* a site that rejects mid-stream or drops the connection is removed from
  the fan-out while the remaining sites keep receiving the original
  package to its end;
* as soon as **every** site has produced a result the gateway answers the
  uploader - even if the uploader has stopped sending - with a JSON
  receipt listing each site's status and failure reason, so the operator
  can see which site needs a re-upload.

Only the Python standard library is used, so the container image needs no
third-party packages.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from http import HTTPStatus

logger = logging.getLogger("gateway")

# RFC 9112 / RFC 7230 hop-by-hop headers - never forwarded end-to-end.
HOP_BY_HOP = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "trailers",
        "transfer-encoding",
        "upgrade",
    }
)

KEEPALIVE_IDLE_TIMEOUT = 60.0
DRAIN_TIMEOUT = 10.0
UPSTREAM_RESPONSE_TIMEOUT = 30.0
COPY_CHUNK = 64 * 1024
MIRROR_ROUTE = "/upload/mirror"


class GatewayError(Exception):
    def __init__(self, status: HTTPStatus, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.message = message


@dataclass
class ResponseHead:
    status: HTTPStatus
    reason: str
    headers: list[tuple[str, str]]


@dataclass
class MirrorUpstream:
    """One mirror destination configured via --mirror-upstream."""

    name: str
    host: str
    port: int


class _ClientBodyFeed:
    """Pulls a Content-Length body off the client socket into a bounded queue.

    A dedicated task reads the chunks so the pump never blocks inside
    ``read()`` while it should be reacting to upstream events (an early 413,
    or all mirror sites finishing). The bounded queue plus TCP flow control
    is what throttles a fast uploader, so memory stays O(queue), not
    O(firmware size).
    """

    def __init__(
        self,
        reader: asyncio.StreamReader,
        content_length: int,
        maxsize: int = 4,
    ) -> None:
        self.queue: asyncio.Queue[bytes | BaseException] = asyncio.Queue(
            maxsize=maxsize
        )
        self.task = asyncio.create_task(self._run(reader, content_length))

    async def _run(
        self, reader: asyncio.StreamReader, content_length: int
    ) -> None:
        remaining = content_length
        try:
            while remaining > 0:
                chunk = await reader.read(min(COPY_CHUNK, remaining))
                if not chunk:
                    raise GatewayError(
                        HTTPStatus.BAD_REQUEST,
                        "client closed before sending the complete body",
                    )
                await self.queue.put(chunk)  # backpressure if the pump stalls
                remaining -= len(chunk)
            await self.queue.put(b"")  # clean EOF marker
        except asyncio.CancelledError:
            raise  # task cancellation must propagate, not be queued
        except Exception as exc:  # noqa: BLE001 - delivered via the queue
            with suppress(asyncio.QueueFull):
                self.queue.put_nowait(exc)

    async def stop(self) -> None:
        if not self.task.done():
            self.task.cancel()
        with suppress(asyncio.CancelledError, Exception):
            await self.task


class _MirrorSite:
    """Bookkeeping for one mirror destination of an in-flight upload."""

    def __init__(
        self,
        cfg: MirrorUpstream,
        queue_depth: int,
        on_finish: Callable[["_MirrorSite"], None],
    ) -> None:
        self.cfg = cfg
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        # Bounded per-site buffer: the slow site can lag by at most
        # queue_depth chunks before backpressure paces the uploader.
        self.queue: asyncio.Queue[bytes | None] = asyncio.Queue(
            maxsize=max(1, queue_depth)
        )
        self.bytes_forwarded = 0
        self.active = True  # flips False once a final result is recorded
        self.result: dict | None = None
        self.writer_task: asyncio.Task | None = None
        self.watcher_task: asyncio.Task | None = None
        self._on_finish = on_finish

    def finish(self, result: dict) -> None:
        """Record the site's final result exactly once."""
        if self.result is not None:
            return
        self.result = result
        self.active = False
        self._on_finish(self)


class UploadGateway:
    def __init__(
        self,
        host: str,
        port: int,
        upstream_host: str,
        upstream_port: int,
        drain: bool,
        drain_timeout: float = DRAIN_TIMEOUT,
        mirror_upstreams: list[MirrorUpstream] | None = None,
        mirror_path: str = "/upload",
        mirror_buffer_chunks: int = 4,
    ) -> None:
        self.host = host
        self.port = port
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        # drain=True  -> swallow the remainder of a rejected body and reuse
        #                the keep-alive connection;
        # drain=False -> answer then close (client reconnects).
        self.drain = drain
        self.drain_timeout = drain_timeout
        self.mirror_upstreams = mirror_upstreams or []
        self.mirror_path = mirror_path
        self.mirror_buffer_chunks = max(1, mirror_buffer_chunks)
        self._server: asyncio.AbstractServer | None = None

    # ============================================================== accept
    async def handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        peer = writer.get_extra_info("peername")
        logger.info("gateway: client connected %r", peer)
        try:
            while True:
                try:
                    close_after = await asyncio.wait_for(
                        self._handle_one(reader, writer),
                        timeout=KEEPALIVE_IDLE_TIMEOUT,
                    )
                except asyncio.TimeoutError:
                    close_after = True
                except asyncio.IncompleteReadError:
                    close_after = True
                except GatewayError as exc:
                    await self._send_error(writer, exc, close=True)
                    close_after = True
                except (ConnectionError, BrokenPipeError):
                    close_after = True
                except Exception:
                    logger.exception("gateway: request handling failed")
                    with suppress(Exception):
                        await self._send_error(
                            writer,
                            GatewayError(HTTPStatus.BAD_GATEWAY, "gateway error"),
                            close=True,
                        )
                    close_after = True

                with suppress(Exception):
                    await writer.drain()
                if close_after or reader.at_eof():
                    break
        finally:
            logger.info("gateway: client disconnecting %r", peer)
            with suppress(Exception):
                writer.close()
            with suppress(Exception):
                await writer.wait_closed()

    async def _handle_one(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> bool:
        """Proxy one request; return True when the client connection must close."""
        request_line = await reader.readuntil(b"\r\n")
        try:
            method, target, version = (
                request_line.decode("latin1").rstrip("\r\n").split(" ", 2)
            )
        except ValueError as exc:
            raise GatewayError(
                HTTPStatus.BAD_REQUEST, "malformed request line"
            ) from exc
        if version not in ("HTTP/1.1", "HTTP/1.0"):
            raise GatewayError(
                HTTPStatus.HTTP_VERSION_NOT_SUPPORTED, "only HTTP/1.1 is supported"
            )

        headers: list[tuple[str, str]] = []
        header_lc: dict[str, str] = {}
        while True:
            line = await reader.readuntil(b"\r\n")
            if line == b"\r\n":
                break
            name, _, value = line.decode("latin1").partition(":")
            name, value = name.strip(), value.strip()
            if not name:
                raise GatewayError(HTTPStatus.BAD_REQUEST, "malformed header")
            headers.append((name, value))
            header_lc[name.lower()] = value

        wants_keepalive = version == "HTTP/1.1" and header_lc.get(
            "connection", ""
        ).lower() != "close"

        if method != "POST":
            raise GatewayError(
                HTTPStatus.METHOD_NOT_ALLOWED, "this gateway only accepts POST"
            )
        if "transfer-encoding" in header_lc:
            raise GatewayError(
                HTTPStatus.NOT_IMPLEMENTED,
                "only Content-Length request bodies are supported",
            )
        if "content-length" not in header_lc:
            raise GatewayError(
                HTTPStatus.LENGTH_REQUIRED, "Content-Length is required"
            )
        try:
            content_length = int(header_lc["content-length"])
            if content_length < 0:
                raise ValueError
        except ValueError as exc:
            raise GatewayError(
                HTTPStatus.BAD_REQUEST, "invalid Content-Length"
            ) from exc

        forwarded = [
            (name, value)
            for name, value in headers
            if name.lower() not in HOP_BY_HOP and name.lower() != "expect"
        ]
        forwarded.append(("X-Gateway", "firmware-upload-gateway"))
        # One request per upstream connection: the upstream closes anyway after
        # a mid-stream reject, and this keeps the framing trivial.
        forwarded.append(("Connection", "close"))

        if target.split("?", 1)[0] == MIRROR_ROUTE:
            if not self.mirror_upstreams:
                raise GatewayError(
                    HTTPStatus.NOT_FOUND,
                    "mirror upload is not configured on this gateway",
                )
            return await self._handle_mirror(
                client_reader=reader,
                client_writer=writer,
                headers=headers,
                forwarded=forwarded,
                content_length=content_length,
                wants_keepalive=wants_keepalive,
            )

        upstream_reader, upstream_writer = await asyncio.open_connection(
            self.upstream_host, self.upstream_port
        )
        try:
            await self._write_request_head(
                upstream_writer, method, target, forwarded
            )
            return await self._pump_and_relay(
                client_reader=reader,
                client_writer=writer,
                upstream_reader=upstream_reader,
                upstream_writer=upstream_writer,
                content_length=content_length,
                wants_keepalive=wants_keepalive,
            )
        finally:
            with suppress(Exception):
                upstream_writer.close()
            with suppress(Exception):
                await upstream_writer.wait_closed()

    # ====================================================== pump + early 413
    async def _pump_and_relay(
        self,
        client_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
        upstream_reader: asyncio.StreamReader,
        upstream_writer: asyncio.StreamWriter,
        content_length: int,
        wants_keepalive: bool,
    ) -> bool:
        head_holder: asyncio.Future[ResponseHead] = (
            asyncio.get_running_loop().create_future()
        )

        async def watch_upstream() -> None:
            # Fulfils head_holder as soon as the upstream sends response
            # headers. A well-behaved upstream only answers after the full
            # body, so an early fulfilment means a mid-stream reject.
            try:
                logger.debug("watcher: waiting for upstream response head")
                head = await self._read_response_head(upstream_reader)
                logger.debug(
                    "watcher: got upstream head %s", head.status.value
                )
            except Exception as exc:  # noqa: BLE001 - surfaced via the future
                logger.debug("watcher: failed: %r", exc)
                if not head_holder.done():
                    head_holder.set_exception(exc)
                return
            if not head_holder.done():
                head_holder.set_result(head)

        # A dedicated reader task pulls the request body off the client socket
        # and hands chunks over a bounded queue. This is essential: when the
        # uploader pauses mid-body and the upstream answers early (413), the
        # pump must be able to wake on the upstream response instead of being
        # stuck inside a read() that never returns.
        feed = _ClientBodyFeed(client_reader, content_length)
        queue = feed.queue
        eof = object()

        watcher = asyncio.create_task(watch_upstream())
        reader_task = feed.task
        bytes_forwarded = 0
        early = False
        upstream_write_failed = False

        async def next_item() -> bytes | BaseException:
            # Wait for either the next body chunk or an early upstream reply.
            getter = asyncio.ensure_future(queue.get())
            done, _pending = await asyncio.wait(
                {getter, head_holder}, return_when=asyncio.FIRST_COMPLETED
            )
            if head_holder in done:
                getter.cancel()
                with suppress(asyncio.CancelledError):
                    await getter
                return eof  # type: ignore[return-value]
            return getter.result()

        try:
            while bytes_forwarded < content_length:
                if head_holder.done():
                    early = True  # 413 (or any early answer): stop forwarding
                    break
                item = await next_item()
                if item is eof:
                    early = True
                    break
                if isinstance(item, BaseException):
                    raise item
                chunk = item
                try:
                    upstream_writer.write(chunk)
                    await upstream_writer.drain()
                except (ConnectionError, BrokenPipeError, RuntimeError) as exc:
                    # Upstream rejected and closed mid-write. If its response
                    # head already arrived, handle it as an early response.
                    upstream_write_failed = True
                    logger.info(
                        "gateway: upstream closed mid-body after %d bytes (%s)",
                        bytes_forwarded, exc,
                    )
                    break
                bytes_forwarded += len(chunk)
                logger.debug(
                    "gateway: forwarded %d/%d bytes",
                    bytes_forwarded, content_length,
                )

            if early:
                logger.info(
                    "gateway: upstream answered after %d/%d bytes - "
                    "stopping body forwarding",
                    bytes_forwarded, content_length,
                )

            if not early and not upstream_write_failed:
                # Whole body forwarded; now wait for the ordinary response.
                try:
                    await asyncio.wait_for(
                        asyncio.shield(head_holder), UPSTREAM_RESPONSE_TIMEOUT
                    )
                except asyncio.TimeoutError as exc:
                    raise GatewayError(
                        HTTPStatus.BAD_GATEWAY, "upstream response timeout"
                    ) from exc

            # Surface watcher exceptions (bad head / dropped upstream).
            if not head_holder.done():
                # Write failed without any response headers at all.
                raise GatewayError(
                    HTTPStatus.BAD_GATEWAY,
                    "upstream closed the connection without a response",
                )
            head = head_holder.result()
        finally:
            if not watcher.done():
                watcher.cancel()
            with suppress(asyncio.CancelledError):
                await watcher

        # ------------------------------------------------ relay the receipt
        # In drain mode the reply is sent BEFORE draining (a paused client
        # only resumes after reading it); in close mode we announce close.
        will_close = early and not (self.drain and wants_keepalive)
        if not early:
            will_close = not wants_keepalive
        await self._relay_response(
            upstream_reader, client_writer, head, will_close
        )

        if not early:
            # Normal completion: the request body was fully consumed, the
            # keep-alive connection can serve the next upload directly.
            logger.info(
                "gateway: relayed %d %s (body fully forwarded)",
                head.status.value, head.status.phrase,
            )
            if not reader_task.done():
                reader_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await reader_task
            return not wants_keepalive

        # -------------------------------------------------- early rejection
        remaining = content_length - bytes_forwarded
        logger.info(
            "gateway: early %s relayed; %d request bytes remain unread",
            head.status.value, remaining,
        )
        if not self.drain or not wants_keepalive:
            # Strategy A: close so the client reconnects next time.
            if not reader_task.done():
                reader_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await reader_task
            return True

        # Strategy B: read & discard the rest of this body from the queue
        # (the reader task keeps pulling it off the socket), then reuse the
        # connection. If the client never finishes sending, give up and close.
        drained = 0
        try:
            while drained < remaining:
                item = await asyncio.wait_for(
                    queue.get(), timeout=self.drain_timeout
                )
                if isinstance(item, BaseException):
                    raise item
                if item == b"":
                    break  # reader saw a clean EOF of the body
                drained += len(item)
            await reader_task
        except asyncio.TimeoutError:
            logger.warning(
                "gateway: drain timed out after %d/%d bytes - closing",
                drained, remaining,
            )
            if not reader_task.done():
                reader_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await reader_task
            return True
        logger.info(
            "gateway: drained %d leftover bytes; keep-alive connection reusable",
            drained,
        )
        return False

    # ===================================================== mirror fan-out
    async def _handle_mirror(
        self,
        client_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
        headers: list[tuple[str, str]],
        forwarded: list[tuple[str, str]],
        content_length: int,
        wants_keepalive: bool,
    ) -> bool:
        """Stream one upload to every mirror site, then answer with a
        per-site receipt. Returns True when the client connection must close.
        """
        header_lc = {name.lower(): value for name, value in headers}
        firmware_name = header_lc.get("x-firmware-name", "firmware.bin")
        all_done = asyncio.Event()
        sites: list[_MirrorSite] = []

        def note_site_finished(_site: _MirrorSite) -> None:
            if all(not s.active for s in sites):
                all_done.set()

        for cfg in self.mirror_upstreams:
            sites.append(
                _MirrorSite(cfg, self.mirror_buffer_chunks, note_site_finished)
            )

        # Connect every site. A site that cannot be reached is recorded as
        # failed and simply receives nothing - the upload still runs for the
        # remaining sites.
        for site in sites:
            try:
                site.reader, site.writer = await asyncio.open_connection(
                    site.cfg.host, site.cfg.port
                )
                await self._write_request_head(
                    site.writer, "POST", self.mirror_path, forwarded
                )
            except (OSError, GatewayError) as exc:
                logger.warning(
                    "mirror: site %s unreachable: %s", site.cfg.name, exc
                )
                site.finish(
                    {
                        "name": site.cfg.name,
                        "ok": False,
                        "error": f"connect failed: {exc}",
                    }
                )
                if site.writer is not None:
                    with suppress(Exception):
                        site.writer.close()
                continue
            site.writer_task = asyncio.create_task(
                self._mirror_site_writer(site)
            )
            site.watcher_task = asyncio.create_task(
                self._mirror_site_watcher(site)
            )

        feed = _ClientBodyFeed(client_reader, content_length)
        bytes_from_client = 0
        try:
            # Pump: client -> every still-active site. A slow site first
            # fills its bounded queue; once full, this loop stalls on put()
            # and TCP backpressure paces the uploader.
            while bytes_from_client < content_length:
                if all_done.is_set():
                    break
                getter = asyncio.ensure_future(feed.queue.get())
                waiter = asyncio.ensure_future(all_done.wait())
                done, _pending = await asyncio.wait(
                    {getter, waiter}, return_when=asyncio.FIRST_COMPLETED
                )
                for task in (getter, waiter):
                    if task not in done:
                        task.cancel()
                        with suppress(asyncio.CancelledError):
                            await task
                if waiter in done and getter not in done:
                    break  # every site answered while the body was in flight
                # (When both are ready the chunk is still consumed, so the
                # drain accounting below stays exact.)
                item = getter.result()
                if isinstance(item, BaseException):
                    raise item
                if item == b"":
                    break
                bytes_from_client += len(item)
                for site in sites:
                    if site.active:
                        await site.queue.put(item)

            # Body fully fanned out (or every site already answered): release
            # the site writers with the EOF sentinel.
            for site in sites:
                if site.writer_task is not None:
                    with suppress(Exception):
                        await site.queue.put(None)

            # Collect every site's result. Sites that never answer get a
            # timeout result so the uploader is not blocked forever.
            watchers = [
                s.watcher_task for s in sites if s.watcher_task is not None
            ]
            if watchers:
                _done, pending = await asyncio.wait(
                    watchers, timeout=UPSTREAM_RESPONSE_TIMEOUT
                )
                for task in pending:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
            for site in sites:
                if site.result is None:
                    site.finish(
                        {
                            "name": site.cfg.name,
                            "ok": False,
                            "error": "site response timeout",
                        }
                    )

            # Aggregate the per-site receipt.
            site_entries = []
            for site in sites:
                entry = dict(site.result)
                entry["bytes_forwarded"] = site.bytes_forwarded
                site_entries.append(entry)
            reupload = [e["name"] for e in site_entries if not e["ok"]]
            if not reupload:
                overall, status = "ok", HTTPStatus.OK
            elif all(not e["ok"] for e in site_entries):
                overall, status = "failed", HTTPStatus.BAD_GATEWAY
            else:
                overall, status = "partial_failure", HTTPStatus.BAD_GATEWAY
            payload = {
                "status": overall,
                "firmware": firmware_name,
                "content_length": content_length,
                "bytes_from_client": bytes_from_client,
                "reupload_needed": reupload,
                "sites": site_entries,
            }
            logger.info(
                "mirror: %s -> %s (%d/%d client bytes)",
                firmware_name, overall, bytes_from_client, content_length,
            )

            # Answer as soon as every site has a result - even when the
            # uploader stopped sending (early_stop).
            early_stop = bytes_from_client < content_length
            will_close = early_stop and not (self.drain and wants_keepalive)
            if not early_stop:
                will_close = not wants_keepalive
            await self._send_json(client_writer, status, payload, will_close)

            if not early_stop:
                return not wants_keepalive
            if not (self.drain and wants_keepalive):
                return True
            logger.info(
                "mirror: receipt sent after %d/%d client bytes; "
                "draining the rest of the body",
                bytes_from_client, content_length,
            )
            drained = await self._drain_client_body(
                feed, content_length - bytes_from_client
            )
            return not drained
        finally:
            await feed.stop()
            for site in sites:
                for task in (site.writer_task, site.watcher_task):
                    if task is not None and not task.done():
                        task.cancel()
                        with suppress(asyncio.CancelledError):
                            await task
                if site.writer is not None:
                    with suppress(Exception):
                        site.writer.close()
                    with suppress(Exception):
                        await site.writer.wait_closed()

    async def _mirror_site_writer(self, site: _MirrorSite) -> None:
        """Move queued chunks to one site's socket.

        The queue is drained until the EOF sentinel even after the site has
        finished (rejected / disconnected), so the pump never blocks on a
        dead destination.
        """
        while True:
            item = await site.queue.get()
            if item is None:  # EOF sentinel from the pump
                return
            if not site.active:
                continue  # discard: this site already produced a result
            try:
                assert site.writer is not None
                site.writer.write(item)
                await site.writer.drain()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - recorded per site
                site.finish(
                    {
                        "name": site.cfg.name,
                        "ok": False,
                        "error": f"connection lost after "
                        f"{site.bytes_forwarded} bytes: {exc}",
                    }
                )
                continue
            site.bytes_forwarded += len(item)
            logger.debug(
                "mirror: -> %s %d bytes", site.cfg.name, site.bytes_forwarded
            )

    async def _mirror_site_watcher(self, site: _MirrorSite) -> None:
        """Read one site's response whenever it arrives (early or final)."""
        assert site.reader is not None
        try:
            head = await self._read_response_head(site.reader)
            body = await self._read_response_body(site.reader, head)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - recorded per site
            site.finish(
                {
                    "name": site.cfg.name,
                    "ok": False,
                    "error": f"no valid response from site: {exc}",
                }
            )
            return
        detail = None
        with suppress(ValueError, UnicodeDecodeError):
            parsed = json.loads(body.decode("utf-8"))
            if isinstance(parsed, dict):
                detail = parsed
        ok = 200 <= head.status.value < 300
        result: dict = {
            "name": site.cfg.name,
            "ok": ok,
            "http_status": head.status.value,
            "reason": head.reason or head.status.phrase,
        }
        if detail is not None:
            result["site_response"] = detail
        if not ok:
            error = None
            if detail is not None:
                error = detail.get("error") or detail.get("reason")
            result["error"] = (
                error or f"HTTP {head.status.value} {result['reason']}"
            )
        site.finish(result)

    async def _drain_client_body(
        self, feed: _ClientBodyFeed, remaining: int
    ) -> bool:
        """Read and discard the rest of a request body.

        Returns True when the body was fully consumed and the keep-alive
        connection can be reused.
        """
        drained = 0
        try:
            while drained < remaining:
                item = await asyncio.wait_for(
                    feed.queue.get(), timeout=self.drain_timeout
                )
                if isinstance(item, BaseException):
                    return False
                if item == b"":
                    break  # reader saw a clean EOF of the body
                drained += len(item)
            await feed.task
        except asyncio.TimeoutError:
            logger.warning(
                "mirror: drain timed out after %d/%d bytes - closing",
                drained, remaining,
            )
            return False
        except Exception:
            logger.warning("mirror: drain failed - closing", exc_info=True)
            return False
        logger.info(
            "mirror: drained %d leftover bytes; keep-alive connection reusable",
            drained,
        )
        return True

    # ============================================================== helpers
    async def _write_request_head(
        self,
        upstream_writer: asyncio.StreamWriter,
        method: str,
        target: str,
        headers: list[tuple[str, str]],
    ) -> None:
        lines = [f"{method} {target} HTTP/1.1\r\n"]
        lines.extend(f"{name}: {value}\r\n" for name, value in headers)
        lines.append("\r\n")
        upstream_writer.write("".join(lines).encode("latin1"))
        await upstream_writer.drain()

    async def _read_response_head(
        self, reader: asyncio.StreamReader
    ) -> ResponseHead:
        status_line = await reader.readuntil(b"\r\n")
        version, _, rest = (
            status_line.decode("latin1").rstrip("\r\n").partition(" ")
        )
        if not version.startswith("HTTP/"):
            raise GatewayError(
                HTTPStatus.BAD_GATEWAY, "bad upstream status line"
            )
        code_text, _, reason = rest.partition(" ")
        try:
            status = HTTPStatus(int(code_text))
        except ValueError as exc:
            raise GatewayError(
                HTTPStatus.BAD_GATEWAY, "bad upstream status code"
            ) from exc
        headers: list[tuple[str, str]] = []
        while True:
            line = await reader.readuntil(b"\r\n")
            if line == b"\r\n":
                break
            name, _, value = line.decode("latin1").partition(":")
            headers.append((name.strip(), value.strip()))
        return ResponseHead(status=status, reason=reason, headers=headers)

    async def _read_response_body(
        self, reader: asyncio.StreamReader, head: ResponseHead
    ) -> bytes:
        """Read an upstream response body (Content-Length or close-delimited)."""
        header_lc = {name.lower(): value for name, value in head.headers}
        if "content-length" in header_lc:
            try:
                n = int(header_lc["content-length"])
            except ValueError as exc:
                raise GatewayError(
                    HTTPStatus.BAD_GATEWAY, "bad upstream Content-Length"
                ) from exc
            try:
                return await reader.readexactly(n)
            except asyncio.IncompleteReadError as exc:
                raise GatewayError(
                    HTTPStatus.BAD_GATEWAY, "truncated upstream response"
                ) from exc
        return await reader.read()  # close-delimited

    async def _send_json(
        self,
        writer: asyncio.StreamWriter,
        status: HTTPStatus,
        payload: dict,
        will_close: bool,
    ) -> None:
        body = json.dumps(payload).encode()
        head = (
            f"HTTP/1.1 {status.value} {status.phrase}\r\n"
            "Content-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Connection: {'close' if will_close else 'keep-alive'}\r\n"
            "\r\n"
        ).encode()
        writer.write(head + body)
        await writer.drain()

    async def _relay_response(
        self,
        upstream_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
        head: ResponseHead,
        will_close: bool,
    ) -> None:
        # Read the (small JSON) upstream response body. The sample upstream
        # always sends Content-Length; support close-delimited as a fallback.
        header_lc = {name.lower(): value for name, value in head.headers}
        body = b""
        if "content-length" in header_lc:
            try:
                n = int(header_lc["content-length"])
                body = await upstream_reader.readexactly(n)
            except (asyncio.IncompleteReadError, ValueError) as exc:
                raise GatewayError(
                    HTTPStatus.BAD_GATEWAY, "truncated upstream response"
                ) from exc
        else:
            body = await upstream_reader.read()  # until upstream closes

        out_headers: list[tuple[str, str]] = []
        for name, value in head.headers:
            if name.lower() in HOP_BY_HOP or name.lower() == "content-length":
                continue
            out_headers.append((name, value))
        out_headers.append(("Content-Length", str(len(body))))
        out_headers.append(
            ("Connection", "close" if will_close else "keep-alive")
        )
        out_headers.append(("Via", "1.1 firmware-upload-gateway"))

        lines = [f"HTTP/1.1 {head.status.value} {head.status.phrase}\r\n"]
        lines.extend(f"{name}: {value}\r\n" for name, value in out_headers)
        lines.append("\r\n")
        client_writer.write("".join(lines).encode("latin1") + body)
        await client_writer.drain()

    async def _send_error(
        self, writer: asyncio.StreamWriter, exc: GatewayError, close: bool
    ) -> None:
        body = (
            f'{{"error":"{exc.message}","status":{exc.status.value}}}'
        ).encode()
        head = (
            f"HTTP/1.1 {exc.status.value} {exc.status.phrase}\r\n"
            f"Content-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Connection: {'close' if close else 'keep-alive'}\r\n\r\n"
        ).encode()
        with suppress(Exception):
            writer.write(head + body)
            await writer.drain()

    # ============================================================== lifecycle
    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self.handle_client, self.host, self.port
        )
        addr = self._server.sockets[0].getsockname()
        logger.info(
            "gateway listening on %s -> upstream %s:%d (drain=%s)",
            addr, self.upstream_host, self.upstream_port, self.drain,
        )
        if self.mirror_upstreams:
            logger.info(
                "mirror route %s -> %s (path %s, buffer %d chunks/site)",
                MIRROR_ROUTE,
                ", ".join(
                    f"{c.name}={c.host}:{c.port}" for c in self.mirror_upstreams
                ),
                self.mirror_path,
                self.mirror_buffer_chunks,
            )

    async def serve_forever(self) -> None:
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()


async def amain() -> None:
    parser = argparse.ArgumentParser(description="Firmware upload gateway")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--upstream-host", default="upstream")
    parser.add_argument("--upstream-port", type=int, default=8080)
    parser.add_argument(
        "--mode",
        choices=("drain", "close"),
        default="drain",
        help="after a mid-stream reject: drain+reuse the connection or close",
    )
    parser.add_argument("--drain-timeout", type=float, default=DRAIN_TIMEOUT)
    parser.add_argument(
        "--mirror-upstream",
        action="append",
        default=[],
        metavar="NAME=HOST:PORT",
        help="mirror destination for POST /upload/mirror; repeat per site",
    )
    parser.add_argument(
        "--mirror-path",
        default="/upload",
        help="path requested at each mirror site (default /upload)",
    )
    parser.add_argument(
        "--mirror-slow-mode",
        choices=("backpressure", "buffer"),
        default="buffer",
        help="slow-site strategy: pace the uploader by the slowest site "
        "(1-chunk buffer) or let fast sites run ahead within a bounded "
        "per-site buffer",
    )
    parser.add_argument(
        "--mirror-buffer-chunks",
        type=int,
        default=4,
        help="per-site buffer depth in 64 KiB chunks for buffer mode",
    )
    parser.add_argument(
        "--log-level", default="INFO", choices=("DEBUG", "INFO", "WARNING")
    )
    args = parser.parse_args()

    mirror_upstreams: list[MirrorUpstream] = []
    for spec in args.mirror_upstream:
        name, sep, hostport = spec.partition("=")
        host, sep2, port_text = hostport.rpartition(":")
        if not sep or not sep2 or not name:
            parser.error(
                f"--mirror-upstream expects NAME=HOST:PORT, got {spec!r}"
            )
        try:
            mirror_port = int(port_text)
        except ValueError:
            parser.error(f"--mirror-upstream bad port in {spec!r}")
        mirror_upstreams.append(
            MirrorUpstream(name=name, host=host, port=mirror_port)
        )
    buffer_chunks = (
        args.mirror_buffer_chunks if args.mirror_slow_mode == "buffer" else 1
    )

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    gateway = UploadGateway(
        host=args.host,
        port=args.port,
        upstream_host=args.upstream_host,
        upstream_port=args.upstream_port,
        drain=(args.mode == "drain"),
        drain_timeout=args.drain_timeout,
        mirror_upstreams=mirror_upstreams,
        mirror_path=args.mirror_path,
        mirror_buffer_chunks=buffer_chunks,
    )
    await gateway.start()
    await gateway.serve_forever()


if __name__ == "__main__":
    with suppress(KeyboardInterrupt):
        asyncio.run(amain())
