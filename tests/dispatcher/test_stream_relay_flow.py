"""Streams relayed by a dispatcher under small windows and a slow consumer.

Contract tests: public API only, every placement.
"""

import asyncio

import kbus


async def collect(stream):
    return [m.payload async for m in stream]


async def test_relayed_echo_with_small_windows_loses_nothing(members):
    limits = kbus.Limits(stream_window=2)

    async def echo(message, stream):
        async for incoming in stream:
            await asyncio.sleep(0.001)
            await stream.send(incoming)
        await stream.close()

    await members("billing", echo, limits=limits)
    shop = await members("shop", limits=limits)
    sent = [b"%03d" % i for i in range(100)]
    async with shop.open("billing.echo", kbus.Message()) as stream:

        async def producer():
            for payload in sent:
                await stream.send(kbus.Message(payload=payload))
            await stream.close()

        task = asyncio.create_task(producer())
        back = await asyncio.wait_for(collect(stream), 20)
        await task
    assert back == sent
