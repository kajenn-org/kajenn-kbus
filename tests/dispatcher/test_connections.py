"""One connection told apart from the next one of the same name."""

import asyncio
import contextlib
import signal
import sys
import time
from pathlib import Path

import pytest

import kbus

from .conftest import SECRETS

FROZEN_MEMBER = Path(__file__).with_name("frozen_member.py")


async def echo_meta(message, reply):
    await reply.send(kbus.Message(meta={"seen": message.meta["connection_id"]}))


@pytest.fixture
async def frozen(attach, placement):
    """Start ``shop`` in another process and freeze it once it is connected."""
    if placement == "inproc":
        pytest.skip("a member in the same process cannot be frozen alone")
    process = await asyncio.create_subprocess_exec(
        sys.executable, str(FROZEN_MEMBER), attach, "shop", SECRETS["shop"],
        stdout=asyncio.subprocess.PIPE)
    assert await asyncio.wait_for(process.stdout.readline(), 10) == b"connected\n"
    process.send_signal(signal.SIGSTOP)
    yield process
    process.kill()
    await process.wait()


async def test_a_message_carries_the_connection_of_its_sender(dispatcher, members):
    seen = []

    @dispatcher.on_message
    async def observe(meta):
        seen.append(meta["connection_id"])

    await members("billing", echo_meta)
    shop = await members("shop")
    reply = await shop.call("billing.total", kbus.Message())
    assert reply.meta["seen"] == dispatcher.connection_id("shop")
    assert seen == [dispatcher.connection_id("shop")]
    assert dispatcher.connection_id("shop") != dispatcher.connection_id("billing")


async def test_a_new_connection_has_a_new_identifier(dispatcher, attach):
    seen = set()
    for _ in range(3):
        shop = kbus.Member("shop", secret="s-secret", handler=None)
        await shop.connect(attach)
        seen.add(dispatcher.connection_id("shop"))
        await shop.close()
    assert len(seen) == 3
    assert None not in seen


async def test_a_name_without_a_member_has_no_connection(dispatcher, attach):
    assert dispatcher.connection_id("shop") is None
    assert dispatcher.connection_id("nobody") is None
    assert dispatcher.disconnect("shop", "any") is False


async def test_every_notice_names_the_connection_that_ended(dispatcher, attach):
    gone = asyncio.Queue()
    names = asyncio.Queue()

    @dispatcher.on_disconnect
    async def with_connection(name, reason, connection_id):
        await gone.put((name, reason, connection_id))

    @dispatcher.on_disconnect
    async def without_connection(name, reason):
        await names.put(name)

    expected = []
    for _ in range(50):
        shop = kbus.Member("shop", secret="s-secret", handler=None)
        await shop.connect(attach)
        expected.append(("shop", None, dispatcher.connection_id("shop")))
        await shop.close()
    async with asyncio.timeout(5):
        assert sorted([await gone.get() for _ in expected], key=str) == sorted(expected, key=str)
        assert [await names.get() for _ in expected] == ["shop"] * 50


async def test_disconnect_expels_only_the_expected_connection(dispatcher, attach, members):
    first = kbus.Member("shop", secret="s-secret", handler=None)
    await first.connect(attach)
    old = dispatcher.connection_id("shop")
    await first.close()

    second = await members("shop", echo_meta)
    current = dispatcher.connection_id("shop")
    assert dispatcher.disconnect("shop", old) is False
    billing = await members("billing")
    await billing.call("shop.total", kbus.Message())
    assert dispatcher.connection_id("shop") == current

    assert dispatcher.disconnect("shop", current) is True
    assert dispatcher.connection_id("shop") is None
    assert dispatcher.disconnect("shop", current) is False
    with pytest.raises(kbus.NoSuchMember):
        await billing.call("shop.total", kbus.Message())
    async with asyncio.timeout(2):
        await second.connected.wait_closed()
    with pytest.raises(kbus.LinkLost):
        await second.call("billing.total", kbus.Message())


async def test_disconnect_fails_the_calls_the_member_had_not_answered(dispatcher, attach, members):
    started = asyncio.Event()

    async def handler(message, reply):
        started.set()
        await asyncio.Event().wait()

    await members("shop", handler)
    billing = await members("billing")
    call = asyncio.create_task(billing.call("shop.total", kbus.Message()))
    async with asyncio.timeout(2):
        await started.wait()
        assert dispatcher.disconnect("shop", dispatcher.connection_id("shop"))
        with pytest.raises(kbus.LinkLost):
            await call


async def test_a_frozen_member_leaves_its_name_at_once_and_ends_later(
    dispatcher, attach, frozen, members
):
    """The frozen member has unread messages: its connection cannot close in order."""
    gone = asyncio.Queue()

    @dispatcher.on_disconnect
    async def on_gone(name, reason, connection_id):
        await gone.put(connection_id)

    billing = await members("billing")
    sends = [asyncio.create_task(billing.send("shop.take", kbus.Message(payload=bytes(2**20))))
             for _ in range(16)]
    await asyncio.sleep(0.5)
    old = dispatcher.connection_id("shop")
    started = time.monotonic()
    assert dispatcher.disconnect("shop", old) is True
    await members("shop", echo_meta)
    await billing.call("shop.total", kbus.Message())
    assert time.monotonic() - started < 2

    current = dispatcher.connection_id("shop")
    assert await asyncio.wait_for(gone.get(), 40) == old
    assert dispatcher.connection_id("shop") == current
    await billing.call("shop.total", kbus.Message())
    await asyncio.wait_for(asyncio.gather(*sends, return_exceptions=True), 5)


@pytest.fixture
async def silent(placement, tmp_path):
    """The address of a dispatcher that the test writes by hand, to leave a member waiting."""
    if placement == "inproc":
        pytest.skip("an in-process member connects to a Dispatcher, which always answers")
    address = f"unix://{tmp_path}/silent.sock" if placement == "unix" else "ws://127.0.0.1:0/bus"
    async with kbus.core.listen(address) as listener:
        yield listener


async def test_a_cancelled_connect_leaves_no_connection_open(silent):
    async def handler(message, reply):
        await asyncio.Event().wait()

    member = kbus.Member("shop", secret="s-secret", handler=None)
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.3):
            await asyncio.gather(member.connect(silent.address), serve_one(silent, handler, opened := []))
    async with asyncio.timeout(2):
        await opened[0].wait_closed()


async def test_a_cancelled_close_leaves_no_connection_open(silent):
    async def handler(message, reply):
        if reply is not None:
            await reply.send(kbus.Message())

    member = kbus.Member("shop", secret="s-secret", handler=None)
    opened = []
    await asyncio.gather(member.connect(silent.address), serve_one(silent, handler, opened))
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.3):
            await member.close()
    async with asyncio.timeout(2):
        await opened[0].wait_closed()


async def serve_one(listener, handler, opened):
    connection = await anext(aiter(listener))
    connection.handler = handler
    opened.append(connection)


async def test_a_cancelled_connect_does_not_hold_the_name(attach, members):
    for _ in range(20):
        shop = kbus.Member("shop", secret="s-secret", handler=None)
        attempt = asyncio.create_task(shop.connect(attach))
        for _ in range(3):
            await asyncio.sleep(0)
        attempt.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await attempt
        if shop.connection is not None:
            await shop.close()
    async with asyncio.timeout(2):
        while True:
            try:
                await members("shop")
                return
            except kbus.Rejected:
                await asyncio.sleep(0.01)


async def test_the_goodbye_of_an_expelled_member_does_not_touch_the_next_one(dispatcher):
    """The next member asks to enter, the old one says goodbye and is expelled,
    at every distance of a few loop turns."""
    hello = {"hello": "shop", "secret": "s-secret"}
    entered = 0
    for turns in range(8):
        old, other = kbus.core.pipe()
        dispatcher.accept(other)
        await old.call(kbus.Message(meta=hello))
        identifier = dispatcher.connection_id("shop")
        new, other = kbus.core.pipe()
        dispatcher.accept(other)
        entry = asyncio.create_task(new.call(kbus.Message(meta=hello)))
        await asyncio.sleep(0)
        await old.send(kbus.Message(meta={"bye": "shop"}))
        for _ in range(turns):
            await asyncio.sleep(0)
        dispatcher.disconnect("shop", identifier)
        with contextlib.suppress(kbus.Rejected):
            await entry
            entered += 1
            await old.wait_closed()
            assert dispatcher.connection_id("shop") not in (None, identifier)
        await new.close()
        await old.close()
        while dispatcher.connection_id("shop") is not None:
            await asyncio.sleep(0)
    assert entered
