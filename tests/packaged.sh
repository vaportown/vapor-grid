#!/usr/bin/env bash
# Run the same package checks on every host. The Actions fixture uses Unix tools.
set -euo pipefail

cp "target/$TARGET/release/vapor-grid$1" "$ASSET"
"./$ASSET" --version
# These suites share the executable and use separate checkouts and queues.
actions=
if [[ "$RUNNER_OS" != Windows ]]; then
  (python -ISB tests/actions.py "$ASSET" && echo "Actions tests finished after $SECONDS s.") &
  actions=$!
fi
failed=0
python -ISB tests/native.py "$ASSET" || failed=1
python -ISB tests/batch.py "$ASSET" || failed=1
python -ISB tests/dispatch.py "$ASSET" || failed=1
echo "Native, batch, and dispatch tests finished after $SECONDS s."
if [[ -n "$actions" ]]; then
  wait "$actions" || failed=1
fi
exit "$failed"
