# Copyright 2026 Softwell S.r.l.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""One side of a stream between two processes, to check wire v1 across revisions.

``--role serve`` listens at ``--address``, writes the bound address to
``--ready`` and echoes one stream, pausing every ``--window`` messages so a
backlog builds. ``--role open`` connects to the address, sends ``--messages``
payloads while reading the echo, and exits non-zero unless every payload comes
back in order. Each process runs the kbus installed in its own environment.
"""

import argparse
import asyncio
import os
import sys

import kbus


class Interop:
    """One side of the cross-revision stream described by ``options``."""

    def __init__(self, options: argparse.Namespace) -> None:
        self.options = options
        self.limits = kbus.Limits(stream_window=options.window)
        self.echoed = asyncio.Event()

    async def echo(self, message: kbus.Message, stream: kbus.Stream) -> None:
        count = 0
        async for incoming in stream:
            count += 1
            if count % self.options.window == 0:
                await asyncio.sleep(0.005)
            await stream.send(incoming)
        await stream.close()
        self.echoed.set()

    async def serve(self) -> None:
        async with kbus.core.listen(self.options.address, limits=self.limits) as listener:
            staging = self.options.ready + ".tmp"
            with open(staging, "w") as ready:
                ready.write(listener.address)
            os.replace(staging, self.options.ready)
            connection = await asyncio.wait_for(anext(aiter(listener)), 30)
            connection.handler = self.echo
            await asyncio.wait_for(self.echoed.wait(), 60)
            await asyncio.wait_for(connection.wait_closed(), 30)

    async def collect(self, stream: kbus.Stream) -> list[bytes]:
        return [incoming.payload async for incoming in stream]

    async def open(self) -> None:
        connection = await kbus.core.connect(self.options.address, limits=self.limits)
        sent = [b"%06d" % i for i in range(self.options.messages)]
        try:
            async with connection.open(kbus.Message()) as stream:

                async def produce() -> None:
                    for payload in sent:
                        await stream.send(kbus.Message(payload=payload))
                    await stream.close()

                producer = asyncio.create_task(produce())
                back = await asyncio.wait_for(self.collect(stream), 60)
                await producer
        finally:
            await connection.close()
        if back != sent:
            raise SystemExit(f"echo differs: {len(back)} of {len(sent)} payloads, order or content")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--role", choices=["serve", "open"], required=True)
    parser.add_argument("--address", required=True)
    parser.add_argument("--ready", default="")
    parser.add_argument("--messages", type=int, default=2000)
    parser.add_argument("--window", type=int, default=16)
    options = parser.parse_args()
    interop = Interop(options)
    asyncio.run(interop.serve() if options.role == "serve" else interop.open())
    print(f"{options.role} ok: kbus {kbus.__version__} at {kbus.__file__}", file=sys.stderr)


if __name__ == "__main__":
    main()
