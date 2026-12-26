"""Credit messages on the wire, seen by a raw wire v1 peer over a unix socket.

Implementation tests: they pin the credit schedule of ``Stream`` (batched,
flushed when the inbox runs empty or a quarter of the window, at least one,
is owed; otherwise sent by the stream's task) and are
rewritten with it. The peer encodes frames by hand from the wire v1 layout
(``!4sBII`` header, compact JSON meta, payload), independently of kbus.
"""

import asyncio
import contextlib
import gc
import json
import struct

import pytest

import kbus

HEADER = struct.Struct("!4sBII")


class RawPeer:
    """A wire v1 peer written by hand: one frame per send, one per receive."""

    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer

    async def send(self, meta, payload=b""):
        encoded = json.dumps(meta, separators=(",", ":")).encode()
        self.writer.write(HEADER.pack(b"KBUS", 1, len(encoded), len(payload)) + encoded + payload)
        await self.writer.drain()

    async def receive(self):
        magic, version, meta_len, payload_len = HEADER.unpack(
            await self.reader.readexactly(HEADER.size)
        )
        assert (magic, version) == (b"KBUS", 1)
        meta = json.loads(await self.reader.readexactly(meta_len))
        payload = await self.reader.readexactly(payload_len)
        return meta, payload

    async def close(self):
        """Close; a socket the other side has already dropped closes as well."""
        self.writer.close()
        with contextlib.suppress(ConnectionError):
            await self.writer.wait_closed()


async def serve_raw(tmp_path, limits, handler):
    """A kbus listener with ``handler``, and a raw peer connected to it."""
    listener = await kbus.core.listen(f"unix://{tmp_path}/raw.sock", limits=limits).__aenter__()
    reader, writer = await asyncio.open_unix_connection(f"{tmp_path}/raw.sock")
    connection = await anext(aiter(listener))
    connection.handler = handler
    return listener, connection, RawPeer(reader, writer)


@pytest.mark.parametrize("window, batch", [(2, 1), (4, 1), (8, 2), (16, 4), (32, 8)])
async def test_backlog_is_credited_in_batches_of_a_quarter_of_the_window(tmp_path, window, batch):
    release = asyncio.Event()
    consumed = []

    async def handler(message, stream):
        await release.wait()
        async for incoming in stream:
            consumed.append(incoming.payload)
        await stream.close()

    limits = kbus.Limits(stream_window=window)
    listener, connection, peer = await serve_raw(tmp_path, limits, handler)
    try:
        await peer.send({"id": "s1", "kind": "open"})
        assert await peer.receive() == ({"id": "s1", "kind": "credit", "n": window}, b"")
        await peer.send({"id": "s1", "kind": "credit", "n": window})
        for i in range(window):
            await peer.send({"id": "s1", "kind": "data"}, b"%d" % i)
        await asyncio.sleep(0.1)
        release.set()
        # The consumer drains the backlog without yielding (a non-empty queue
        # does not suspend), so the deferred task never sees credit owed.
        credits = [await asyncio.wait_for(peer.receive(), 5) for _ in range(window // batch)]
        assert credits == [({"id": "s1", "kind": "credit", "n": batch}, b"")] * (window // batch)
        await peer.send({"id": "s1", "kind": "close"})
        assert await asyncio.wait_for(peer.receive(), 5) == ({"id": "s1", "kind": "close"}, b"")
        assert consumed == [b"%d" % i for i in range(window)]
    finally:
        await peer.close()
        await connection.close()
        await listener.close()


async def fill_window(peer, window):
    await peer.send({"id": "s1", "kind": "open"})
    assert await peer.receive() == ({"id": "s1", "kind": "credit", "n": window}, b"")
    await peer.send({"id": "s1", "kind": "credit", "n": window})
    for i in range(window):
        await peer.send({"id": "s1", "kind": "data"}, b"%d" % i)


async def test_credit_owed_by_a_waiting_consumer_goes_out_on_its_own(tmp_path):
    window_queued = asyncio.Event()

    async def handler(message, second):
        if message.meta["kind"] == "call":
            window_queued.set()
            await second.send(kbus.Message())
            return
        await window_queued.wait()
        await anext(aiter(second))
        await asyncio.Event().wait()

    listener, connection, peer = await serve_raw(tmp_path, kbus.Limits(stream_window=8), handler)
    try:
        await fill_window(peer, 8)
        await peer.send({"id": "c1", "kind": "call"})
        assert (await asyncio.wait_for(peer.receive(), 5))[0]["kind"] == "reply"
        assert await asyncio.wait_for(peer.receive(), 2) == (
            {"id": "s1", "kind": "credit", "n": 1}, b""
        )
    finally:
        await peer.close()
        await connection.close()
        await listener.close()


async def test_cancelling_the_consumer_keeps_the_credit_it_owes(tmp_path):
    window_queued = asyncio.Event()
    took_one = asyncio.Event()

    async def handler(message, second):
        if message.meta["kind"] == "call":
            window_queued.set()
            await second.send(kbus.Message())
            return
        await window_queued.wait()

        async def consume_one():
            await anext(aiter(second))
            took_one.set()
            await asyncio.Event().wait()

        consumer = asyncio.create_task(consume_one())
        await took_one.wait()
        consumer.cancel()
        await asyncio.Event().wait()

    listener, connection, peer = await serve_raw(tmp_path, kbus.Limits(stream_window=8), handler)
    try:
        await fill_window(peer, 8)
        await peer.send({"id": "c1", "kind": "call"})
        assert (await asyncio.wait_for(peer.receive(), 5))[0]["kind"] == "reply"
        assert await asyncio.wait_for(peer.receive(), 2) == (
            {"id": "s1", "kind": "credit", "n": 1}, b""
        )
    finally:
        await peer.close()
        await connection.close()
        await listener.close()


async def test_a_pending_credit_task_ends_quietly_when_the_transport_drops(tmp_path):
    loop = asyncio.get_running_loop()
    reported = []
    loop.set_exception_handler(lambda loop, context: reported.append(context))
    window_queued = asyncio.Event()
    dropped = asyncio.Event()
    seen = {}

    async def handler(message, second):
        if message.meta["kind"] == "call":
            window_queued.set()
            await second.send(kbus.Message())
            return
        await window_queued.wait()
        await anext(aiter(second))
        # No suspension since the message was taken: the task is still pending.
        seen["task"] = second._credit_task
        seen["pending"] = not second._credit_task.done()
        connection.transport.abort()
        dropped.set()
        await asyncio.Event().wait()

    listener, connection, peer = await serve_raw(tmp_path, kbus.Limits(stream_window=8), handler)
    try:
        await fill_window(peer, 8)
        await peer.send({"id": "c1", "kind": "call"})
        assert (await asyncio.wait_for(peer.receive(), 5))[0]["kind"] == "reply"
        await asyncio.wait_for(dropped.wait(), 5)
        assert seen["pending"]
        assert await asyncio.wait_for(seen["task"], 2) is None
        assert not seen["task"].cancelled()
        with pytest.raises((asyncio.IncompleteReadError, ConnectionResetError)):
            await asyncio.wait_for(peer.receive(), 2)
        await asyncio.wait_for(connection.wait_closed(), 5)
        gc.collect()
        await asyncio.sleep(0)
        assert reported == []
    finally:
        loop.set_exception_handler(None)
        await peer.close()
        await connection.close()
        await listener.close()


async def test_no_credit_after_the_peer_aborts(tmp_path):
    window_queued = asyncio.Event()

    async def handler(message, second):
        if message.meta["kind"] == "call":
            window_queued.set()
            await second.send(kbus.Message())
            return
        await window_queued.wait()
        await anext(aiter(second))
        await asyncio.Event().wait()

    listener, connection, peer = await serve_raw(tmp_path, kbus.Limits(stream_window=8), handler)
    try:
        await fill_window(peer, 8)
        # The abort is read before the call, in the same order as written:
        # the stream is finished before the consumer takes its message.
        await peer.send({"id": "s1", "kind": "abort", "reason": "stop"})
        await peer.send({"id": "c1", "kind": "call"})
        assert (await asyncio.wait_for(peer.receive(), 5))[0]["kind"] == "reply"
        try:
            extra = await asyncio.wait_for(peer.receive(), 0.3)
        except TimeoutError:
            extra = None
        assert extra is None
    finally:
        await peer.close()
        await connection.close()
        await listener.close()


async def test_a_consumer_that_keeps_up_credits_every_message(tmp_path):
    async def handler(message, stream):
        async for _ in stream:
            pass
        await stream.close()

    listener, connection, peer = await serve_raw(tmp_path, kbus.Limits(stream_window=8), handler)
    try:
        await peer.send({"id": "s1", "kind": "open"})
        await peer.receive()
        await peer.send({"id": "s1", "kind": "credit", "n": 8})
        for i in range(3):
            await peer.send({"id": "s1", "kind": "data"}, b"%d" % i)
            meta, _ = await asyncio.wait_for(peer.receive(), 5)
            assert meta == {"id": "s1", "kind": "credit", "n": 1}
        await peer.send({"id": "s1", "kind": "close"})
        assert (await asyncio.wait_for(peer.receive(), 5))[0]["kind"] == "close"
    finally:
        await peer.close()
        await connection.close()
        await listener.close()


async def test_sender_honours_a_peer_that_credits_one_message_at_a_time(tmp_path):
    async def handler(message, stream):
        for i in range(6):
            await stream.send(kbus.Message(payload=b"%d" % i))
        await stream.close()

    listener, connection, peer = await serve_raw(tmp_path, kbus.Limits(stream_window=8), handler)
    try:
        await peer.send({"id": "s1", "kind": "open"})
        await peer.receive()
        await peer.send({"id": "s1", "kind": "credit", "n": 2})
        received = [await asyncio.wait_for(peer.receive(), 5) for _ in range(2)]
        try:
            extra = await asyncio.wait_for(peer.receive(), 0.2)
        except TimeoutError:
            extra = None
        assert extra is None
        while len(received) < 6:
            await peer.send({"id": "s1", "kind": "credit", "n": 1})
            received.append(await asyncio.wait_for(peer.receive(), 5))
        assert [payload for _, payload in received] == [b"%d" % i for i in range(6)]
        assert all(meta == {"id": "s1", "kind": "data"} for meta, _ in received)
        assert (await asyncio.wait_for(peer.receive(), 5))[0]["kind"] == "close"
    finally:
        await peer.close()
        await connection.close()
        await listener.close()
