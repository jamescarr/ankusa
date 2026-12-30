#!/bin/sh
# Container entrypoint of jamescarr/ankusa-console. POSIX sh (busybox ash on
# Alpine), no bashisms.
#
#   start         run the console (the default CMD)
#   check-config  check the environment and exit 0, or print the error and exit 78
#   version       print the console's version
#   healthcheck   exit 0 when the console answers GET /health, the image's HEALTHCHECK
#   remote        an IEx shell attached to the running node (loopback distribution)
#   rpc EXPR      evaluate EXPR inside the running node and print what it prints
#
# Anything else is executed as-is, so `docker run jamescarr/ankusa-console sh` works.
set -e

case "${1:-start}" in
  start) exec /opt/ankusa-console/bin/ankusa_console start ;;
  check-config) exec /opt/ankusa-console/bin/ankusa_console eval 'AnkusaConsole.CLI.check_config()' ;;
  version) exec /opt/ankusa-console/bin/ankusa_console eval 'AnkusaConsole.CLI.version()' ;;
  # Plain HTTP on the console's own port: the redirect to https an https
  # ANKUSA_CONSOLE_URL turns on leaves 127.0.0.1 alone.
  healthcheck) exec curl -fsS "http://127.0.0.1:${ANKUSA_CONSOLE_PORT:-4005}/health" >/dev/null ;;
  remote) exec /opt/ankusa-console/bin/ankusa_console remote ;;
  rpc) shift; exec /opt/ankusa-console/bin/ankusa_console rpc "$@" ;;
  *) exec "$@" ;;
esac
