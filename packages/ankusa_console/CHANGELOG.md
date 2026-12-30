# Changelog

All notable changes to the Ankusa console are documented here. It is the
`jamescarr/ankusa-console` Docker image, tagged `ankusa_console-vX.Y.Z`
([`docs/releasing.md`](../../docs/releasing.md)).

## [Unreleased]

### Added

- The package: a Phoenix LiveView app on port 4005 that answers `GET /health`
  with its status and version, and its image.
- Configuration from `ANKUSA_CONSOLE_*` environment variables, checked at boot:
  a bad one prints `config error: <message>` and exits 78; an https
  `ANKUSA_CONSOLE_URL` redirects plain requests to https and sets HSTS.
