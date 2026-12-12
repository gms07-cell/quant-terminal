#!/bin/zsh
set -eu
TERMINAL_DIR="${0:A:h}"
exec "$TERMINAL_DIR/../.venv/bin/python" "$TERMINAL_DIR/launcher.py" --stop
