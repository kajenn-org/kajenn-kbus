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
"""One stream transfer over ``unix://`` or ``wss://``, measured through the public API.

One invocation measures one configuration once, after a warm-up transfer, and
appends one JSON line to ``--out``. The opener sends ``--messages`` payloads of
``--payload`` bytes and closes; the handler consumes them and answers with the
count. Elapsed time runs from the open to the answer.

Scenarios: ``fast`` consumes as messages arrive; ``burst`` pauses ``--pause``
seconds every ``--window`` messages, so a backlog builds in the inbox.

Frames written by both ends are counted by kind by wrapping ``transport.write``
of each connection. The wrapper costs the same on every revision measured.
"""

import argparse
import asyncio
import collections
import importlib.metadata
import json
import platform
import resource
import ssl
import sys
import tempfile
import time

import trustme

import kbus


class FrameCounter:
    """Counts the frames one connection writes, by ``kind``."""

    def __init__(self, connection: kbus.core.Connection) -> None:
        self.kind_counts: collections.Counter[str] = collections.Counter()
        self.written = connection.transport.write
        connection.transport.write = self.write

    async def write(self, message: kbus.Message) -> None:
        self.kind_counts[message.meta["kind"]] += 1
        await self.written(message)


class StreamBench:
    """One measured transfer for the configuration in ``options``."""

    def __init__(self, options: argparse.Namespace) -> None:
        self.options = options
        self.payload = b"x" * options.payload

    async def consume(self, message: kbus.Message, stream: kbus.Stream) -> None:
        count = 0
        async for _ in stream:
            count += 1
            if self.options.scenario == "burst" and count % self.options.window == 0:
                await asyncio.sleep(self.options.pause)
        await stream.send(kbus.Message(meta={"count": count}))
        await stream.close()

    async def transfer(self, opener: kbus.core.Connection, messages: int) -> None:
        async with opener.open(kbus.Message()) as stream:
            for _ in range(messages):
                await stream.send(kbus.Message(payload=self.payload))
            await stream.close()
            answers = [answer async for answer in stream]
        if [answer.meta["count"] for answer in answers] != [messages]:
            raise RuntimeError(f"handler counted {answers!r}, sent {messages}")

    def tls_contexts(self) -> tuple[ssl.SSLContext, ssl.SSLContext]:
        authority = trustme.CA()
        server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        authority.issue_cert("127.0.0.1").configure_cert(server)
        client = ssl.create_default_context()
        authority.configure_trust(client)
        return server, client

    async def measure(self, directory: str) -> dict:
        limits = kbus.Limits(stream_window=self.options.window)
        if self.options.transport == "unix":
            address, server_ssl, client_ssl = f"unix://{directory}/bench.sock", None, None
        else:
            server_ssl, client_ssl = self.tls_contexts()
            address = "wss://127.0.0.1:0/bench"
        async with kbus.core.listen(address, limits=limits, ssl=server_ssl) as listener:
            opener = await kbus.core.connect(listener.address, limits=limits, ssl=client_ssl)
            server = await anext(aiter(listener))
            server.handler = self.consume
            try:
                await self.transfer(opener, self.options.warmup)
                opener_frames, server_frames = FrameCounter(opener), FrameCounter(server)
                cpu_start, start = time.process_time(), time.perf_counter()
                await self.transfer(opener, self.options.messages)
                elapsed, cpu = time.perf_counter() - start, time.process_time() - cpu_start
            finally:
                await opener.close()
                await server.close()
        messages = self.options.messages
        return {
            "label": self.options.label,
            "revision": self.options.revision,
            "transport": self.options.transport,
            "scenario": self.options.scenario,
            "payload": self.options.payload,
            "messages": messages,
            "window": self.options.window,
            "repeat": self.options.repeat,
            "elapsed_s": elapsed,
            "cpu_s": cpu,
            "messages_per_s": messages / elapsed,
            "mib_per_s": messages * self.options.payload / elapsed / 2**20,
            "cpu_us_per_message": cpu / messages * 1e6,
            "opener_frames": dict(opener_frames.kind_counts),
            "handler_frames": dict(server_frames.kind_counts),
            "credit_frames": server_frames.kind_counts["credit"],
            "max_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            "python": platform.python_version(),
            "kbus_version": importlib.metadata.version("kajenn-kbus"),
            "kbus_file": kbus.__file__,
            "websockets": importlib.metadata.version("websockets"),
            "platform": platform.platform(),
        }

    def run(self) -> dict:
        with tempfile.TemporaryDirectory(prefix="kbus-bench-", dir="/tmp") as directory:
            return asyncio.run(self.measure(directory))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--transport", choices=["unix", "wss"], required=True)
    parser.add_argument("--scenario", choices=["fast", "burst"], default="fast")
    parser.add_argument("--messages", type=int, default=10000)
    parser.add_argument("--payload", type=int, default=1024)
    parser.add_argument("--window", type=int, default=32)
    parser.add_argument("--pause", type=float, default=0.001)
    parser.add_argument("--warmup", type=int, default=500)
    parser.add_argument("--label", default="local")
    parser.add_argument("--revision", default="")
    parser.add_argument("--repeat", type=int, default=0)
    parser.add_argument("--out", required=True)
    options = parser.parse_args()
    result = StreamBench(options).run()
    with open(options.out, "a") as out:
        out.write(json.dumps(result) + "\n")
    print(json.dumps(result), file=sys.stderr)


if __name__ == "__main__":
    main()
