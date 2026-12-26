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
"""Limits of a connection, one object for every bound."""

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class Limits:
    """Bounds applied by the side that sets them.

    ``ping_interval``, ``ping_timeout`` and ``close_timeout`` are seconds: the
    time between two pings, the wait for the answer to a ping, and the wait for
    the peer when the connection closes. They apply to ``ws://`` and ``wss://``
    only: a unix socket and the in-process pipe do not use them. Raises
    ``ValueError`` when one of them is not a positive finite number.
    """

    max_frame: int = 16 * 2**20
    max_meta: int = 64 * 2**10
    max_route: int = 4 * 2**10
    max_pending: int = 1024
    stream_window: int = 32
    write_buffer: int = 4 * 2**20
    ping_interval: float = 20
    ping_timeout: float = 20
    close_timeout: float = 10

    def __post_init__(self) -> None:
        for name in ("ping_interval", "ping_timeout", "close_timeout"):
            value = getattr(self, name)
            is_number = isinstance(value, (int, float)) and not isinstance(value, bool)
            if not (is_number and 0 < value < math.inf):
                raise ValueError(f"{name} must be a positive finite number, not {value!r}")
