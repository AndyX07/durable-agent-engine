#!/usr/bin/env sh
# Submits a scripted run and prints its ID. No model key needed: the workers'
# playbook model follows the script in the goal, so the run costs nothing and
# takes the same path every time.
#
# The root writes a plan and spawns three subtasks: one writes notes, one sends
# a notification, and one writes notes and opens a ticket on the tickets MCP
# server. Then the root lists the files and tickets, notifies once more and
# answers.
# SCALE stretches every model turn, to leave time to kill a worker mid-run.
#
#   scripts/demo-run.sh             # turns of 2-12 s
#   SCALE=3 scripts/demo-run.sh     # turns of 6-36 s
set -eu
scale=${SCALE:-1}
coordinator=${COORDINATOR_URL:-http://localhost:8080}

seconds() { echo "$(($1 * scale))s"; }

# child LABEL SECONDS SAY TOOL_CALLS_JSON DONE
child() {
  printf '{"model_tier":"flash","playbook":{"label":"%s","turns":[{"sleep":"%s","say":"%s","tools":[%s]},{"sleep":"%s","say":"%s","result":"%s: done"}]}}' \
    "$1" "$(seconds "$2")" "$3" "$4" "$(seconds 2)" "$5" "$1"
}

playbook=$(printf '{"label":"Research report on durable execution","turns":[%s,{"spawn":[%s,%s,%s]},%s,%s]}' \
  "{\"sleep\":\"$(seconds 2)\",\"say\":\"Planning the report: three parts, one subtask for each.\",\"tools\":[{\"name\":\"write_file\",\"args\":{\"path\":\"plan.md\",\"content\":\"three parts\"}}]}" \
  "$(child 'Gather sources' 8 'Looking for papers and docs on durable execution and noting what each one covers.' \
    '{"name":"write_file","args":{"path":"notes/sources.md","content":"sources"}}' 'Sources noted.')" \
  "$(child 'Summarise prior art' 12 'Summarising how Temporal, Hatchet and DBOS keep work alive through crashes.' \
    '{"name":"notify","args":{"message":"summary ready"}}' 'Summary sent.')" \
  "$(child 'Check the claims' 6 'Checking each claim in the plan against the sources.' \
    '{"name":"write_file","args":{"path":"notes/claims.md","content":"claims"}},{"name":"tickets__create_ticket","args":{"title":"Claim 3 has no source","body":"See notes/claims.md."}}' \
    'Claims checked, and a ticket opened for the one without a source.')" \
  "{\"sleep\":\"$(seconds 2)\",\"say\":\"All three parts are in. Listing the notes and open tickets, and letting the reader know.\",\"tools\":[{\"name\":\"list_files\"},{\"name\":\"tickets__list_tickets\"},{\"name\":\"notify\",\"args\":{\"message\":\"report ready\"}}]}" \
  '{"result":"Scripted demo: wrote plan.md, collected notes from three subtasks, opened a ticket, and sent a notification."}')

# The goal is the playbook as a JSON string, so its quotes are escaped once more.
goal=$(printf 'playbook:%s' "$playbook" | sed 's/\\/\\\\/g; s/"/\\"/g')
curl -sSf -X POST "$coordinator/runs" -H 'Content-Type: application/json' -d "{\"goal\":\"$goal\"}" |
  sed 's/.*"run_id":"\([^"]*\)".*/\1/'
