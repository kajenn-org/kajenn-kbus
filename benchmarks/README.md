# Stream benchmark

Version: 0.1 · Last Updated: 2026-12-26 · Status: 🔴 DA REVISIONARE

Measures one stream transfer over `unix://` and `wss://` through the public
API, to compare two revisions of `kbus` on the same machine. It states numbers,
not gains: a difference counts only when the min-max ranges of the two
revisions are apart over several repeats on one runner.

## What changes between the revisions

Baseline `3c911f093a7ba1475c32c4563ae6d95f30f1a152` (main) sends one `credit`
message with `n: 1` for every message the application consumes, before handing
the message over. The candidate gathers them:

- the consumer sends what is owed itself when the inbox runs empty or when a
  quarter of the window (at least one) is owed;
- otherwise a task of the stream sends it as soon as the consumer yields to the
  event loop, whatever the consumer waits for next. The task repeats after each
  write until nothing is owed.

Credits are gathered only while the consumer takes queued messages without
yielding. A consumer that awaits anything between two messages gives the
credit back on the next event-loop turn, about as early as the baseline. Which
workloads gather enough to matter is a question for the measurements.

### Threshold: from half to a quarter of the window

Run 51950019360 (commit `da1940b`, threshold half the window, 5 repeats, 80
samples) measured 7 configurations ahead of the baseline. One was behind with
min-max ranges apart: `wss`, `burst`, payload 64, window 32, pause 1 ms. That
configuration went from 17573 to 15206 msg/s (medians), while CPU per message
went down from 56.8 to 33.6 µs.

Hypothesis, not verified: both ends share one event loop. A write to a
WebSocket can suspend the writer; a write to a unix socket that is not full
does not. With the baseline, each `credit` the consumer writes on `wss` can
hand the loop to the sender, which then refills the window while the backlog
is drained. With half the window as threshold, the consumer drains 16 queued
messages without writing, so without suspending, and the sender stays idle
meanwhile. Less CPU but less overlap, hence fewer messages per second. On
`unix` the baseline's writes do not suspend either, so neither threshold
changes the overlap there.

Variant under measurement: a quarter of the window (8 for the default 32,
`max(1, stream_window // 4)`). The consumer writes, and so may suspend, every
8 queued messages instead of 16. The cost is twice the `credit` frames on a
backlog compared with half the window, and still a quarter of the baseline's.
Windows below 8 give a threshold of 1: every message is credited at once, as
in the baseline, and the deferred task is never needed.

Limit: if the hypothesis is wrong, the quarter changes the frame count but not
the regression. The next run decides. A threshold is kept only if `wss burst
64` is no longer behind the baseline with ranges apart, and the other
configurations do not fall behind. Otherwise the candidate goes back to half
the window, or the change is dropped: that is the owner's decision.

Wire v1 is unchanged: `credit` with any `n >= 1` is what `Stream.receive`
already accepts. No public name changes.

Backpressure: the sender still holds at most the smaller window in flight. The
candidate gives credit back later, never earlier, so messages in flight can only
be fewer.

Liveness: a receiver that takes one message out of a full window and then waits
for the peer's next send, without iterating again, gets it. The credit leaves
from the stream's task (`tests/core/test_stream_flow.py`,
`test_consuming_one_message_of_a_full_window_lets_the_peer_send_again`, on
pipe, unix and ws, also passing on the baseline).

Close, errors, cancellation: nothing is sent once the stream is finished or the
peer has closed its direction. A credit taken for sending leaves the owed count
before the write, so none is sent twice. A cancelled consumer does not cancel the
task, so the credit it owes still goes out. A dropped connection ends the task
quietly (`LinkLost`). The task is not awaited by `Connection.close()`; once the
transport is closed its write fails with `LinkLost` and it ends.

## Tests

- Contract tests, public API, must pass on baseline and candidate:
  `tests/core/test_stream_flow.py` (pipe, unix, ws) and
  `tests/dispatcher/test_stream_relay_flow.py` (inproc, unix, ws).
- Implementation tests, candidate only: `tests/core/test_core_credit.py`, a
  hand-written wire v1 peer on a unix socket. They check batched credits
  (for a full backlog: windows 2 and 4 credit each message, 8 → `n: 2`, 16 →
  `n: 4`, 32 → `n: 8`), the deferred credit of a
  waiting or cancelled consumer, no credit after an abort, and a sender that
  honours a peer crediting one message at a time.

## Running locally

```bash
pip install ".[test]"
python -I benchmarks/streams.py --transport unix --out /tmp/samples.jsonl
python -I benchmarks/streams.py --transport wss --scenario burst --out /tmp/samples.jsonl
python -I benchmarks/summarize.py /tmp/samples.jsonl --baseline local --candidate local
```

`-I` keeps the checkout out of `sys.path`: the installed `kbus` is the one
measured. Options: `--messages`, `--payload` (bytes), `--window`, `--scenario`
(`fast` consumes as messages arrive, `burst` pauses `--pause` seconds every
`--window` messages), `--warmup`, `--label`, `--revision`, `--repeat`.

Each line of the output file records elapsed and CPU time, messages per second,
MiB per second, CPU µs per message, frames written by each end by kind, the
credit frames of the consumer, the peak RSS of the process, and the versions of
Python, kbus and websockets.

## In GitHub Actions

`.github/workflows/bench-streams.yml` runs on pushes to
`perf/kbus-python-streams` only, on a GitHub-hosted `ubuntu-latest`, with
`contents: read` and no secrets. It installs baseline and candidate in two
virtual environments, runs the whole suite on the candidate, runs the
candidate's suite on the baseline library except `tests/core/test_core_credit.py`
(any failure stops the job), then the benchmark interleaved:
`REPEATS` × payloads (`64`, `16384`) × transports × scenarios × revisions, the
revision order alternating at each repeat. The artifact
`bench-streams-<sha>` (7 days) holds `samples.jsonl`, `summary.md`,
`environment.txt`, `pip-freeze-*.txt`, pytest logs and JUnit XML,
`timings.txt` and `space-bytes.txt`.

## Limits of the measurement

- One shared runner: noisy neighbours and CPU model vary between runs. Compare
  only revisions measured in the same job.
- Both ends live in one process and one event loop: CPU time covers both, and
  the numbers are not those of two machines.
- `wss://` runs on loopback with a throwaway authority (`trustme`, certificate
  for `127.0.0.1`, port chosen by the system): TLS cost is measured, network
  latency is not. WebSocket compression is off, `max_size` is the header plus
  `max_frame` plus `max_meta`, and `write_limit` is `write_buffer`, as in
  `kbus.core.transports.ws_options`. A `--payload` above `max_frame` (16 MiB by
  default) less the meta fails with `FrameTooLarge`.
- The frame counter wraps `transport.write` on both ends; it costs the same on
  both revisions but is not zero.
- `max_rss_kib` comes from `getrusage`: KiB on Linux, bytes on macOS.
- Streams relayed by a `Dispatcher` and calls are not measured.
