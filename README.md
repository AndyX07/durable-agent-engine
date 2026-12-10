# Durable Agent Engine

A Go engine for running LLM agents that can split their work into subtasks. Any process can
crash at any point and the run still finishes, without repeating anything it already did to
the outside world.

![A finished run in which one worker was killed partway through](docs/run-after-kill.png)

This is the web page for a finished demo run. The four workers are along the top, each with a
Kill button. In the middle is the run's tree of tasks, coloured by the worker that ran each
one, and on the right is the history of the selected task. At the bottom is every side effect
the run had, including a ticket it opened through an MCP server.

During this run, worker-2 was killed right after it sent a notification for the "Summarise
prior art" task:

1. The task still finished, on worker-1, on its second attempt.
2. Once worker-2's lease ran out, worker-1 took the task over and replayed the two steps
   worker-2 had already done from the journal, instead of doing them again.
3. The notification shows up once, sent by worker-2. The retry didn't send it a second time.

## What it does

You give it a goal. A worker runs an agent loop against DeepSeek, and on each turn the model
can answer, call a tool (write a file, send a notification, or anything an MCP server offers), or
spawn subtasks. Subtasks go to
other workers, and when they've all finished the parent picks up again with their results.

It's built with Go, Postgres, RabbitMQ and Redis, plus a small React page for watching runs
live and killing workers.

## What it guarantees

These four are checked after every chaos test:

1. Every run finishes (completed, failed or cancelled), no matter how many processes die
   along the way.
2. Every tool call happens at most once. The one exception is a tool that says it's safe to
   repeat, like writing a file: if its worker died halfway through, another worker may run it
   again. The page labels that case "taken over" instead of hiding it.
3. No task gets stuck. An unfinished task always has either a worker holding it or a message
   on its way to one.
4. Only one worker can finish a given attempt of a task. A worker that lost its task, for
   example because it froze for too long, can't write over the one that replaced it.

## How it works

Postgres is the source of truth. RabbitMQ carries tasks to the workers and results back, and
Redis handles rate limits on model calls and live token streaming. If RabbitMQ or Redis goes
down, work slows down but nothing is lost.

A handful of ideas do most of the work.

**Leases.** A worker claims a task with a conditional update that only succeeds if the task
is still pending, then keeps renewing a lease while it works. If the worker dies, the lease
runs out and the coordinator queues the task again with a new attempt number. Heartbeats,
journal writes and results all check that number, which is how an old worker gets locked out.

**The outbox.** When the coordinator changes a task's state, it writes the message that needs
to go out in the same transaction, and a separate loop publishes it. A crash can never leave a
state change without its message, or a message without its state change.

**The journal.** Every step a task takes (model call, tool call, spawn) is recorded along with
its result. A retried task runs its loop from the start, but every finished step comes back
from the journal instead of running again. Model answers are recorded too, so the retry takes
exactly the same path, and finished turns cost no tokens.

**The ledger.** The journal has one gap. It writes a step's request before running it and the
result after, so if a worker dies in between, nobody can tell whether the tool ran. The ledger
closes that gap: a worker claims each tool call in a table before running it. A retry that
finds a finished claim reuses its result. If it finds a claim with no result and the worker
behind it is gone, it only runs the tool again if the tool is safe to repeat. Otherwise the
task fails rather than risk sending the same notification twice.

**Spawning.** When the model spawns subtasks, the parent waits and its spawn step stays open in
the journal. The last child to finish fills that step in with everyone's answers and queues
the parent again. The parent replays up to the spawn, reads the answers and keeps going,
without spawning anything twice.

You can also cancel a run. Nothing is sent to the workers: each one finds out at its next
heartbeat, the same way a worker that lost its lease does.

## Running it

Requirements: Docker, Go 1.25 and Node 24.

```sh
cp deploy/.env.example deploy/.env    # then set DEEPSEEK_API_KEY in it

cd deploy
docker compose up -d --build

cd ../web
npm ci
npm run dev      # http://localhost:5173
```

Type a goal into the New run box on the page and press Start run, or submit one from the
terminal, which waits for the run to finish and prints its answer:

```sh
go run ./cmd/agentctl run "Compare three approaches to rate limiting and recommend one"
```

### Running a demo run

A demo run shows a task surviving its worker being killed, and needs no model key. Empty
`DEEPSEEK_API_KEY` in `deploy/.env`, then start the stack with the demo file, which adds a Kill
button for each worker and shortens leases to 10 seconds:

```sh
cd deploy
docker compose -f docker-compose.yml -f docker-compose.demo.yml up -d --build
```

Submit the scripted run from the repo root, then open it on the page:

```sh
scripts/demo-run.sh            # .\scripts\demo-run.ps1 on Windows
SCALE=3 scripts/demo-run.sh    # slower turns, so there's time to kill a worker
```

Press Kill on a worker that's holding a task. The task moves to another worker when the lease
runs out, and Docker restarts the worker you killed.

The main endpoints:

| Endpoint | What it does |
|---|---|
| `POST /runs` | Submit a goal |
| `GET /runs/{id}` | Get a run's status and answer |
| `GET /runs/{id}/events` | Stream the run's events live |
| `GET /runs/{id}/effects` | List the run's tool calls from the ledger |
| `GET /runs/{id}/files` | List the files the run wrote; `/files/{path}` reads one |
| `POST /runs/{id}/cancel` | Cancel a run |

## Using MCP tools

Workers can also use the tools of any MCP server. Each server's tools show up to the model next
to the built-in ones, named after the server, like `tickets__create_ticket`, and their calls go
through the same journal and ledger, so a crash doesn't repeat them either.

The stack comes with one server, a small ticket tracker that stands in for a real one. The demo
run opens a ticket on it, and you can see everything it has received at
http://localhost:8091/tickets.

The servers are listed in `deploy/mcp.json`. To add one, list it there and recreate the workers,
which also makes them read any new token in `deploy/.env`:

```json
{
  "servers": [
    { "name": "tickets", "url": "http://mcp-tickets:8091/mcp" },
    {
      "name": "tracker",
      "url": "https://tracker.example.com/mcp",
      "headers": { "Authorization": "Bearer ${TRACKER_TOKEN}" },
      "idempotent": ["search"]
    }
  ]
}
```

```sh
cd deploy
docker compose up -d --force-recreate worker-1 worker-2 worker-3 worker-4
```

`${TRACKER_TOKEN}` is read from `deploy/.env`, so tokens stay out of the file. Each call times out
after `TOOL_TIMEOUT_SECONDS` (60 by default), and a server can set a shorter `timeout_seconds`.

When a worker starts, it waits for any server that isn't up yet. If a server turns its token
down instead, the worker stops with an error that names the server and the header to check.

Whether a tool is safe to repeat comes from the server's annotations. A tool marked read-only or
idempotent may be run again if its worker died mid-call; any other tool never is, and its task
fails instead. Annotations are only hints, so `idempotent` and `not_idempotent` in the file
override them for the tools you name.

Two limits. Only servers reachable over HTTP work, not ones that run as a local process (stdio).
And a crash replays the engine's record of each call, not the server's own memory, so a server
that keeps state in memory, like an open browser page, loses it when a task moves to another
worker.

## Tests

```sh
go test ./...    # integration tests also need DATABASE_URL, RABBITMQ_URL and REDIS_URL
cd web && npm test
scripts/chaos.sh # the chaos suite, in a Linux container (scripts\chaos.ps1 on Windows)
```

The integration tests share a database with the Compose stack, so stop the coordinator and
workers first, or a live worker will grab the tests' tasks.
