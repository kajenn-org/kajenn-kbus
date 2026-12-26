# Stream benchmark

Version: 0.2 · Last Updated: 2026-12-26

Measures one stream transfer over `unix://` and `wss://` through the public
API, to compare revisions of `kbus` on the same machine. It states numbers,
not gains: a difference counts only when the min-max ranges of two revisions
are apart over the repeats of one run on one runner.

## Revisions compared

| label | commit | credit schedule |
|---|---|---|
| `control` | `3c911f093a7ba1475c32c4563ae6d95f30f1a152` (main, 0.2.0) | one `credit` with `n: 1` per consumed message, before the message is handed over |
| `half` | `da1940b92ae39c59b0c24c10d112b9e56b95a115` | batched, threshold half the window, deferred task |
| `quarter` | `d87df48e820efa273c078b0953afc383ac1d6975` | batched, threshold a quarter of the window, deferred task |

Batched schedule (`half` and `quarter`, `src/kbus/core/stream.py`):

- the consumer sends what is owed itself when the inbox runs empty or when the
  threshold is reached (`max(1, stream_window // 4)` for `quarter`);
- otherwise a task of the stream sends it as soon as the consumer yields to the
  event loop, whatever the consumer waits for next. The task repeats after each
  write until nothing is owed.

Credits are gathered only while the consumer takes queued messages without
yielding. A consumer that awaits anything between two messages gives the
credit back on the next event-loop turn.

Wire v1 is unchanged: `credit` with any `n >= 1` is what `Stream.receive`
already accepts. No public name changes.

Backpressure: the sender still holds at most the smaller window in flight. A
batched schedule gives credit back later, never earlier, so messages in flight
can only be fewer.

Liveness: a receiver that takes one message out of a full window and then waits
for the peer's next send, without iterating again, gets it: the credit leaves
from the stream's task.

Task lifecycle: nothing is sent once the stream is finished or the peer has
closed its direction. A credit taken for sending leaves the owed count before
the write, so none is sent twice. A cancelled consumer does not cancel the
task, so the credit it owes still goes out. `Connection.close()` does not await
the task. Once the transport is closed, the task's write fails with `LinkLost`,
which the task absorbs, and the task ends without an error reaching the loop.

## Results so far, run by run

Runs on different runners are not comparable with one another: each row below
compares revisions inside one run.

1. Run 51950019360, `da1940b` (half) against control, 5 repeats, 80 samples.
   7 configurations ahead. One behind with ranges apart: `wss`, `burst`,
   payload 64, window 32, from 17573 to 15206 msg/s (−13.5 %), while CPU per
   message went from 56.8 to 33.6 µs.
2. Run on `04be120` (quarter) against control, on another runner: 382 tests
   passed, 14 skipped. All 8 configurations faster, +14.7 % to +61.9 % msg/s,
   CPU per message −24.3 % to −39.3 %; `wss burst 64` +24.8 %.
3. Confirmation run (this workflow): control, half and quarter on one runner,
   balanced order, explicit comparison of the three. Pending.

Hypothesis for the `half` regression, not verified: both ends share one event
loop. A write to a WebSocket can suspend the writer; a write to a unix socket
that is not full does not. The control's per-message `credit` writes on `wss`
hand the loop to the sender, which refills the window while the backlog is
drained. With half the window as threshold, the consumer drains 16 queued
messages without writing, so without suspending, and the sender waits. A
quarter halves that stretch. Run 3 tests the hypothesis only indirectly:
`quarter` ahead of `half` on `wss burst 64` is consistent with it, not a proof.

## Evaluation criterion

Fixed before run 3, applied to every configuration, without exceptions:

1. Tests: the whole suite green on `quarter`; the contract suite (all of it
   except `tests/core/test_core_credit.py`) green on `control` and `half`;
   cross-revision streams between `control` and `quarter` green in both
   directions over unix and ws. Any failure stops the evaluation.
2. `quarter / control`, msg/s: each configuration is ahead (ranges apart,
   higher), behind (ranges apart, lower) or not separated (overlap). Every
   configuration behind is a regression and is reported with its numbers.
3. `quarter / control`, CPU µs per message: same three outcomes; a CPU
   increase with ranges apart is reported too.
4. `quarter / half`: shows the effect of the threshold. `wss burst 64` must not
   be behind `control` for `quarter` to be retained over `half`.
5. Verdict for the owner: `quarter` is proposed for merge only if criterion 1
   holds and no configuration is behind `control` in msg/s. A configuration
   that overlaps is not counted as a gain. Otherwise the run is reported as it
   is and the owner decides.

## Tests

- Contract tests, public API, must pass on all three revisions:
  `tests/core/test_stream_flow.py` (pipe, unix, ws) and
  `tests/dispatcher/test_stream_relay_flow.py` (inproc, unix, ws), with the
  rest of the suite.
- Implementation tests, candidate only: `tests/core/test_core_credit.py`, a
  hand-written wire v1 peer on a unix socket. They check batched credits (for a
  full backlog: windows 2 and 4 credit each message, 8 → `n: 2`, 16 → `n: 4`,
  32 → `n: 8`), the deferred credit of a waiting or cancelled consumer, a
  pending credit task that ends quietly when the transport drops, no credit
  after an abort, and a sender that honours a peer crediting one message at a
  time.
- Cross-revision: `benchmarks/interop.py`, one process per revision, each side
  serving once, over unix and ws.

## Running locally

```bash
pip install ".[test]"
python -I benchmarks/streams.py --transport unix --out /tmp/samples.jsonl
python -I benchmarks/streams.py --transport wss --scenario burst --out /tmp/samples.jsonl
python -I benchmarks/summarize.py /tmp/samples.jsonl
```

`-I` keeps the checkout out of `sys.path`: the installed `kbus` is the one
measured. Options: `--messages`, `--payload` (bytes), `--window`, `--scenario`
(`fast` consumes as messages arrive, `burst` pauses `--pause` seconds every
`--window` messages), `--warmup`, `--label`, `--revision`, `--repeat`.
`summarize.py --compare A:B` (repeatable) adds a table of A over B.

Each line of the output file records elapsed and CPU time, messages per second,
MiB per second, CPU µs per message, frames written by each end by kind, the
credit frames of the consumer, the peak RSS of the process, and the versions of
Python, kbus and websockets.

## In GitHub Actions

The [isolated benchmark](https://github.com/kajenn-org/kajenn-kbus/actions/runs/51952355860) runs on pushes to
`perf/kbus-python-streams` only, on a GitHub-hosted `ubuntu-latest`, with
`contents: read` and no secrets. It installs the three revisions in three
virtual environments. Then it runs the tests (criterion 1) and the
cross-revision streams. Last comes the benchmark: 6 repeats × payloads (`64`,
`16384`) × transports × scenarios × 3 revisions, 144 samples. Repeat *r* uses
order *r* mod 6 of the six orders of the three revisions, so each revision runs
first, second and third twice. `benchmarks/streams.py` is the same file for all
three: the candidate's.

The artifact `bench-streams-<sha>` (7 days) holds `samples.jsonl`,
`summary.md` (with `quarter/control`, `quarter/half`, `half/control`),
`orders.txt`, `interop.txt`, `environment.txt`, `pip-freeze-*.txt`, pytest
logs and JUnit XML, `timings.txt` and `space-bytes.txt`.

## Limits of the measurement

- One shared runner: noisy neighbours and CPU model vary between runs. Compare
  only revisions measured in the same job.
- Both ends live in one process and one event loop: CPU time covers both, and
  the numbers are not those of two machines. The hypothesis above depends on
  this setup; two processes may behave differently.
- `wss://` runs on loopback with a throwaway authority (`trustme`, certificate
  for `127.0.0.1`, port chosen by the system): TLS cost is measured, network
  latency is not. WebSocket compression is off, `max_size` is the header plus
  `max_frame` plus `max_meta`, and `write_limit` is `write_buffer`, as in
  `kbus.core.transports.ws_options`. A `--payload` above `max_frame` (16 MiB by
  default) less the meta fails with `FrameTooLarge`.
- One window (32) and one pause (1 ms) are measured. Other windows, and
  consumers that yield between messages, are not.
- The frame counter wraps `transport.write` on both ends; it costs the same on
  every revision but is not zero.
- `max_rss_kib` comes from `getrusage`: KiB on Linux, bytes on macOS.
- Streams relayed by a `Dispatcher` and calls are not measured.
