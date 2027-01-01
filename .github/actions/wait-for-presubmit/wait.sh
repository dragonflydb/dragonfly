#!/usr/bin/env bash
# Usage: wait.sh CHECK_NAME...
# Waits until all the named checks pass on commit HEAD_SHA of REPO. Fails if one of them fails.
set -euo pipefail

INTERVAL=${INTERVAL:-10}
TIMEOUT=${TIMEOUT:-900}

while true; do
  waiting=()

  # A name can have several runs, for example after the pull request was edited. The newest one counts.
  if runs=$(gh api --paginate "repos/$REPO/commits/$HEAD_SHA/check-runs?per_page=100" \
    --jq '.check_runs[] | select(.app.slug == "github-actions") | [.id, .name, .status, .conclusion] | @tsv'); then
    for name in "$@"; do
      state=$(awk -F'\t' -v name="$name" '
        $2 == name && $1 + 0 > id { id = $1 + 0; state = $3 == "completed" ? $4 : $3 }
        END { print id ? state : "missing" }' <<< "$runs")
      case "$state" in
        success) ;;

        # A cancelled run is normally replaced by a newer one.
        missing | queued | in_progress | waiting | pending | requested | cancelled)
          waiting+=("$name ($state)")
          ;;
        *)
          echo "::error title=Presubmit failed::'$name' ended with '$state', so the rest of the CI is skipped. Fix it and push again."
          exit 1
          ;;
      esac
    done
  else
    waiting=("GitHub API error")
  fi

  if ((${#waiting[@]} == 0)); then
    echo "Passed: $*"
    exit 0
  fi
  if ((SECONDS >= TIMEOUT)); then
    echo "::error title=Presubmit did not finish::Still waiting for: ${waiting[*]}. If a check is missing, see the comment at the top of presubmit.yml."
    exit 1
  fi
  echo "Waiting for: ${waiting[*]}"
  sleep "$INTERVAL"
done
