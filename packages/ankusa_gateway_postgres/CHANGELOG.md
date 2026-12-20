# Changelog

All notable changes to `ankusa_gateway_postgres` are documented here. Format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); this project
follows [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- `Ankusa.Gateway.Postgres.Source`, the `table` authorizer's Postgres source:
  the operator's query (snapshot, with an optional `version_query`, which must
  change on every write to every table the query reads, deletes included, and
  is trusted for `stale_after_ms` at most; one that returns
  anything but one row of one column is logged and reloads the table) or
  `lookup_query` (one query per cache miss, request data as bound parameters),
  in a read-only transaction whose whole-hold budget for a snapshot load is
  the snapshot's load deadline, over TLS unless the host is loopback.
