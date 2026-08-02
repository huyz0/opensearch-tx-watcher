#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Shared preflight for the cluster harnesses.
#
# These harnesses all bind 9200+/9300+, so back-to-back runs, or two harnesses at once, collide. The
# failure is worse than a clean crash: a leftover node from the previous run answers the health
# check, the new run reports "cluster formed", and then the node that could not bind dies and leaves
# the replica unassigned. The probe then measures a cluster that is not the one it configured.
#
# So: kill anything still running out of this work directory, then refuse to start unless the ports
# are actually free.

# Kills nodes from a previous run of this harness, identified by their work directory rather than by
# name, so it can never touch an unrelated OpenSearch on the machine.
kill_stale_nodes() {
  local work_dir=$1
  local pids
  pids=$(pgrep -f "opensearch.path.home=$work_dir" 2>/dev/null || true)
  if [[ -n "$pids" ]]; then
    echo "killing leftover nodes from a previous run: $(echo "$pids" | tr '\n' ' ')"
    # shellcheck disable=SC2086
    kill -9 $pids 2>/dev/null || true
    sleep 3
  fi
}

# Fails loudly rather than letting the run proceed against a half-formed cluster.
require_free_ports() {
  local busy=()
  for port in "$@"; do
    if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
      exec 3<&- 3>&- 2>/dev/null || true
      busy+=("$port")
    fi
  done
  if [[ ${#busy[@]} -gt 0 ]]; then
    printf '\nFAILED: ports already in use: %s\n' "${busy[*]}" >&2
    printf 'Something else is bound to them. Stop it, or set WORK_DIR and the port base and rerun.\n' >&2
    exit 1
  fi
}
