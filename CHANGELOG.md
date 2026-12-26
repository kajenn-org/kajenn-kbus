# Changelog

All notable changes to kajenn-kbus are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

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
