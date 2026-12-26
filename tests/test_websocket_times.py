"""The WebSocket times of ``kbus.Limits``: a frozen member loses its name, a live one keeps it."""

import asyncio
import signal
import sys

import pytest

import kbus
from kbus.core.transports import ws_options

SHORT = {"ping_interval": 1, "ping_timeout": 1, "close_timeout": 1}

CHILD = """
import asyncio, sys, kbus

async def main():
    await kbus.Member("billing", secret="b", handler=None).connect(sys.argv[1])
    print("joined", flush=True)
    await asyncio.Event().wait()

asyncio.run(main())
"""


async def echo(message, reply):
    await reply.send(kbus.Message(payload=message.payload))


@pytest.fixture
async def dispatcher():
    dispatcher = kbus.Dispatcher(secrets={"billing": "b", "shop": "s"}, limits=kbus.Limits(**SHORT))
    yield dispatcher
    await dispatcher.close()


@pytest.fixture
async def address(dispatcher):
    return await dispatcher.listen("ws://127.0.0.1:0/bus")


@pytest.fixture
async def child(address):
    """A process with the member ``billing`` admitted."""
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-c", CHILD, address, stdout=asyncio.subprocess.PIPE)
    try:
        assert await asyncio.wait_for(process.stdout.readline(), 10) == b"joined\n"
        yield process
    finally:
        if process.returncode is None:
            process.send_signal(signal.SIGCONT)
            process.kill()
        await process.wait()


async def test_a_frozen_member_frees_its_name(dispatcher, address, child):
    gone = asyncio.Queue()

    @dispatcher.on_disconnect
    async def on_gone(name, reason):
        await gone.put(name)

    child.send_signal(signal.SIGSTOP)
    assert await asyncio.wait_for(gone.get(), 5) == "billing"
    replacement = kbus.Member("billing", secret="b", handler=echo)
    await replacement.connect(address)
    await replacement.close()


async def test_an_idle_live_member_stays_connected(address):
    billing = kbus.Member("billing", secret="b", handler=echo, limits=kbus.Limits(**SHORT))
    shop = kbus.Member("shop", secret="s", handler=None, limits=kbus.Limits(**SHORT))
    await billing.connect(address)
    await shop.connect(address)
    await asyncio.sleep(4)
    reply = await shop.call("billing.total", kbus.Message(payload=b"42"))
    assert reply.payload == b"42"
    await shop.close()
    await billing.close()


@pytest.mark.parametrize("times, expected", [
    ({}, (20, 20, 10)),
    ({"ping_interval": 3, "ping_timeout": 0.5, "close_timeout": 2}, (3, 0.5, 2)),
])
def test_the_library_gets_the_times_of_the_limits(times, expected):
    options = ws_options(kbus.Limits(**times), None)
    assert (options["ping_interval"], options["ping_timeout"], options["close_timeout"]) == expected


@pytest.mark.parametrize("field", SHORT)
@pytest.mark.parametrize("value", [None, 0, -1, float("inf"), float("nan"), "20", True])
def test_an_invalid_time_is_refused(field, value):
    with pytest.raises(ValueError, match=field):
        kbus.Limits(**{field: value})
