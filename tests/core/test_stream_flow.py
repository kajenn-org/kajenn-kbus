"""Stream flow control under small windows, slow consumers and cancellation.

Contract tests: public API only, every transport. They hold for any credit
schedule that keeps the window: per message or batched.
"""

import asyncio
import contextlib

import pytest

import kbus


async def collect(stream):
    return [m.payload async for m in stream]


@pytest.mark.parametrize("window", [1, 2, 3])
async def test_echo_with_small_windows_loses_nothing(make_pair, window):
    limits = kbus.Limits(stream_window=window)
    a, b = await make_pair(limits_a=limits, limits_b=limits)

    async def handler(message, stream):
        async for incoming in stream:
            await stream.send(incoming)
        await stream.close()

    b.handler = handler
    sent = [b"%04d" % i for i in range(200)]
    async with a.open(kbus.Message()) as stream:

        async def producer():
            for payload in sent:
                await stream.send(kbus.Message(payload=payload))
            await stream.close()

        task = asyncio.create_task(producer())
        back = await asyncio.wait_for(collect(stream), 10)
        await task
    assert back == sent


async def test_slow_consumer_keeps_messages_in_flight_within_the_window(make_pair):
    window = 8
    limits = kbus.Limits(stream_window=window)
    a, b = await make_pair(limits_a=limits, limits_b=limits)
    sent = 0
    in_flight = []

    async def handler(message, stream):
        consumed = 0
        async for _ in stream:
            consumed += 1
            await asyncio.sleep(0.002)
            in_flight.append(sent - consumed)
        await stream.close()

    b.handler = handler
    async with a.open(kbus.Message()) as stream:
        for _ in range(80):
            await stream.send(kbus.Message(payload=b"x"))
            sent += 1
        await stream.close()
        await asyncio.wait_for(collect(stream), 10)
    assert len(in_flight) == 80
    assert max(in_flight) <= window
    assert max(in_flight) > window // 2


@pytest.mark.parametrize("window", [2, 4, 8, 16])
async def test_consuming_one_message_of_a_full_window_lets_the_peer_send_again(make_pair, window):
    """The receiver takes one message out of a full window, then waits for the
    peer's next send without iterating again: the credit must reach the peer."""
    limits = kbus.Limits(stream_window=window)
    a, b = await make_pair(limits_a=limits, limits_b=limits)
    window_queued = asyncio.Event()
    next_sent = asyncio.Event()
    outcome = {}

    async def handler(message, second):
        if message.meta["kind"] == "call":
            window_queued.set()
            await second.send(kbus.Message())
            return
        await window_queued.wait()
        stream = aiter(second)
        first = await anext(stream)
        try:
            await asyncio.wait_for(next_sent.wait(), 2)
        except TimeoutError:
            outcome["timeout"] = True
        outcome["received"] = [first.payload] + [m.payload async for m in stream]
        await second.close()

    b.handler = handler
    sent = [b"%d" % i for i in range(window + 1)]
    async with a.open(kbus.Message()) as stream:
        for payload in sent[:window]:
            await stream.send(kbus.Message(payload=payload))
        # Frames keep their order on one connection: when the call is served,
        # the whole window is already queued on the receiving side.
        await a.call(kbus.Message())
        try:
            await asyncio.wait_for(stream.send(kbus.Message(payload=sent[window])), 3)
        finally:
            next_sent.set()
        await stream.close()
        await asyncio.wait_for(collect(stream), 5)
    assert outcome == {"received": sent}


async def test_consumer_in_bursts_receives_everything_in_order(make_pair):
    limits = kbus.Limits(stream_window=4)
    a, b = await make_pair(limits_a=limits, limits_b=limits)
    received = []

    async def handler(message, stream):
        async for incoming in stream:
            received.append(incoming.payload)
            if len(received) % 4 == 0:
                await asyncio.sleep(0.01)
        await stream.close()

    b.handler = handler
    sent = [b"%03d" % i for i in range(100)]
    async with a.open(kbus.Message()) as stream:
        for payload in sent:
            await asyncio.wait_for(stream.send(kbus.Message(payload=payload)), 5)
        await stream.close()
        await asyncio.wait_for(collect(stream), 10)
    assert received == sent


async def test_cancelled_iteration_loses_no_credit(make_pair):
    limits = kbus.Limits(stream_window=1)
    a, b = await make_pair(limits_a=limits, limits_b=limits)
    cancelled = asyncio.Event()
    received = []

    async def handler(message, stream):
        waiting = asyncio.ensure_future(stream.__anext__())
        await asyncio.sleep(0.05)
        waiting.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await waiting
        cancelled.set()
        received.extend(await collect(stream))
        await stream.close()

    b.handler = handler
    sent = [b"%d" % i for i in range(5)]
    async with a.open(kbus.Message()) as stream:
        await asyncio.wait_for(cancelled.wait(), 5)
        for payload in sent:
            await asyncio.wait_for(stream.send(kbus.Message(payload=payload)), 5)
        await stream.close()
        await asyncio.wait_for(collect(stream), 5)
    assert received == sent


async def test_cancelled_blocked_send_keeps_the_window(make_pair):
    limits = kbus.Limits(stream_window=1)
    a, b = await make_pair(limits_a=limits, limits_b=limits)
    release = asyncio.Event()
    received = []

    async def handler(message, stream):
        await release.wait()
        received.extend(await collect(stream))
        await stream.close()

    b.handler = handler
    async with a.open(kbus.Message()) as stream:
        await stream.send(kbus.Message(payload=b"first"))
        blocked = asyncio.create_task(stream.send(kbus.Message(payload=b"never")))
        await asyncio.sleep(0.1)
        assert not blocked.done()
        blocked.cancel()
        with pytest.raises(asyncio.CancelledError):
            await blocked
        release.set()
        await asyncio.wait_for(stream.send(kbus.Message(payload=b"third")), 5)
        await stream.close()
        await asyncio.wait_for(collect(stream), 5)
    assert received == [b"first", b"third"]


async def test_cancelling_a_slow_consumer_aborts_the_stream(make_pair):
    limits = kbus.Limits(stream_window=4)
    a, b = await make_pair(limits_a=limits, limits_b=limits)
    started = asyncio.Event()
    outcome = {}
    done = asyncio.Event()

    async def handler(message, stream):
        try:
            async for _ in stream:
                await asyncio.sleep(0.01)
        except kbus.Aborted as exc:
            outcome["reason"] = exc.reason
        done.set()

    b.handler = handler

    async def opener():
        async with a.open(kbus.Message()) as stream:
            for _ in range(4):
                await stream.send(kbus.Message(payload=b"x"))
            started.set()
            await stream.send(kbus.Message(payload=b"x"))
            await asyncio.Event().wait()

    task = asyncio.create_task(opener())
    await asyncio.wait_for(started.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.wait_for(done.wait(), 5)
    assert isinstance(outcome["reason"], str)
