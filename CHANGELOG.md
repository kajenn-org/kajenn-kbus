# Changelog

All notable changes to kajenn-kbus are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.2.1] — 2026-12-26

### Changed

- A stream gives back the credit for consumed messages in batches. One
  `credit` message goes out when the inbox runs empty, or when a quarter of
  `stream_window` (at least one) is owed. Otherwise a task of the stream sends
  what is owed as soon as the consumer yields to the event loop. The wire
  format (v1), the API and the window bound are unchanged. A peer on 0.2.0
  works with this version in both directions. With a `stream_window` below 8
  every message is credited at once, as before. Measurements and evaluation
  criterion: `benchmarks/README.md`.

### Added

- `benchmarks/`: a stream benchmark over `unix://` and `wss://` through the
  public API, and a summary comparing revisions measured on one machine.

## [0.2.0] — 2026-12-25

### Changed

- **Breaking:** `connection_id` is a reserved key of `meta`. An application
  that sets it gets a `ValueError`: give that key another name (#5).

### Added

- Each connection of a member has an identifier that is never used again. The
  dispatcher writes it in `meta["connection_id"]`, next to `from`. It does not
  go across a link (#5).
- `Dispatcher.connection_id(name)` gives the identifier of the current
  connection of a name (#5).
- `Dispatcher.disconnect(name, connection_id)` expels a member only if its
  connection is still that one. The name is free when the method returns (#5).
- An `on_disconnect` hook with a `connection_id` parameter gets the identifier
  of the connection that ended. Hooks with two parameters do not change (#5).
- `Connection.abort()` drops a connection without a wait (#5).

### Fixed

- A cancelled `Member.connect` or `Member.close` drops its connection. Before,
  a timeout around `connect` left the name in use (#5).
- `LinkLost` does not replace a cancellation when the connection drops at the
  same time (#5).
- A unix socket closes after 10 seconds when the peer does not read. Before,
  the close did not end (#5).
- The goodbye of an old connection does not release the name of the next one
  (#5).
