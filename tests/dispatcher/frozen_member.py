"""A member in its own process, for the tests that freeze it. Run as a script."""

import asyncio
import sys

import kbus


async def main(address, name, secret):
    async def handler(message, reply):
        if reply is not None:
            await reply.send(kbus.Message())

    member = kbus.Member(name, secret=secret, handler=handler)
    await member.connect(address)
    print("connected", flush=True)
    await member.connected.wait_closed()


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
