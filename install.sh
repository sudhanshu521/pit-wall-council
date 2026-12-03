#!/usr/bin/env bash
# Pit Wall Council installer.
# Run AFTER `uv run deploy` (lab 2, Agentic Pit Decisions) has finished in the
# quickstart-streamhouse checkout, and BEFORE starting `uv run f1-race`.
#
#   ./install.sh /path/to/quickstart-streamhouse
#
# It (1) adds the Chief Strategist panel to the Pit Wall dashboard and
# (2) creates every Flink table and agent through the lab's own `f1-sql` runner,
# which reads the credential card `uv run deploy` wrote. No Console steps needed.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
QS="${1:-}"
if [[ -z "$QS" || ! -f "$QS/pyproject.toml" ]]; then
  echo "Usage: $0 /path/to/quickstart-streamhouse" >&2
  exit 1
fi
if [[ ! -f "$QS/tmp/agentic-pit-decisions-card.env" ]]; then
  echo "No credential card found. Run 'uv run deploy' (choose lab 2) in $QS first." >&2
  exit 1
fi

cd "$QS"

echo "==> 1/3 Adding the Chief Strategist panel to the Pit Wall dashboard"
if git apply --check "$HERE/pitwall-chief-panel.patch" 2>/dev/null; then
  git apply "$HERE/pitwall-chief-panel.patch"
  echo "    patch applied"
elif git apply --reverse --check "$HERE/pitwall-chief-panel.patch" 2>/dev/null; then
  echo "    already applied, skipping"
else
  echo "    patch does not apply; check out commit 65ebf3db of quickstart-streamhouse" >&2
  exit 1
fi

echo "==> 2/3 Creating the base lab: car_state, pit_strategy_agent, pit_decisions"
uv run f1-sql --file "$HERE/0_base_lab.sql"

echo "==> 3/3 Creating Pit Wall Council: undercut agent, race context, chief strategist"
uv run f1-sql --file "$HERE/undercut_radar.sql"

cat <<'EOF'

Done. All Flink statements are running. Now, in two terminals inside quickstart-streamhouse:

  uv run f1-race       # the simulated race (20 s per lap, ~20 min per race)
  uv run f1-pitwall    # dashboard at http://localhost:8001

Rival pit stops start around lap 10 (~3-4 minutes in); the tire anomaly is at lap 24.
The Chief Strategist panel at the bottom of the dashboard fills in as they happen.
EOF
