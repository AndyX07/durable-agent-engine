# Submits a scripted run and prints its ID. No model key needed: the workers'
# playbook model follows the script in the goal, so the run costs nothing and
# takes the same path every time. (PowerShell version of scripts/demo-run.sh.)
#
# The root writes a plan and spawns three subtasks: one writes notes, one sends
# a notification, and one writes notes and opens a ticket on the tickets MCP
# server. Then the root lists the files and tickets, notifies once more and
# answers.
# -Scale stretches every model turn, to leave time to kill a worker mid-run.
#
#   .\scripts\demo-run.ps1              # turns of 2-12 s
#   .\scripts\demo-run.ps1 -Scale 3     # turns of 6-36 s
param([int]$Scale = 1, [string]$Coordinator = 'http://localhost:8080')

function Child($label, $seconds, $say, $tools, $done) {
  $turns = @(@{ sleep = "$($seconds * $Scale)s"; say = $say; tools = @($tools) },
             @{ sleep = "$(2 * $Scale)s"; say = $done; result = "${label}: done" })
  @{ model_tier = 'flash'; playbook = @{ label = $label; turns = $turns } }
}

$playbook = @{
  label = 'Research report on durable execution'
  turns = @(
    @{ sleep = "$(2 * $Scale)s"; say = 'Planning the report: three parts, one subtask for each.'
       tools = @(@{ name = 'write_file'; args = @{ path = 'plan.md'; content = 'three parts' } }) },
    @{ spawn = @(
        (Child 'Gather sources' 8 'Looking for papers and docs on durable execution and noting what each one covers.' `
          @{ name = 'write_file'; args = @{ path = 'notes/sources.md'; content = 'sources' } } 'Sources noted.'),
        (Child 'Summarise prior art' 12 'Summarising how Temporal, Hatchet and DBOS keep work alive through crashes.' `
          @{ name = 'notify'; args = @{ message = 'summary ready' } } 'Summary sent.'),
        (Child 'Check the claims' 6 'Checking each claim in the plan against the sources.' `
          @(@{ name = 'write_file'; args = @{ path = 'notes/claims.md'; content = 'claims' } },
            @{ name = 'tickets__create_ticket'; args = @{ title = 'Claim 3 has no source'; body = 'See notes/claims.md.' } }) `
          'Claims checked, and a ticket opened for the one without a source.')
      ) },
    @{ sleep = "$(2 * $Scale)s"; say = 'All three parts are in. Listing the notes and open tickets, and letting the reader know.'
       tools = @(@{ name = 'list_files' }, @{ name = 'tickets__list_tickets' }, @{ name = 'notify'; args = @{ message = 'report ready' } }) },
    @{ result = 'Scripted demo: wrote plan.md, collected notes from three subtasks, opened a ticket, and sent a notification.' }
  )
}
$goal = 'playbook:' + ($playbook | ConvertTo-Json -Depth 12 -Compress)
(Invoke-RestMethod -Method Post -Uri "$Coordinator/runs" -ContentType 'application/json' -Body (@{ goal = $goal } | ConvertTo-Json -Compress)).run_id
