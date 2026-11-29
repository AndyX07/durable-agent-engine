# Durable Agent Engine

A Go engine for running LLM agents that can split their work into subtasks. Any process can
crash at any point and the run still finishes, without repeating anything it already did to
the outside world.

![A finished run in which one worker was killed partway through](docs/run-after-kill.png)

This is the web page for a finished demo run. The four workers are along the top, each with a
Kill button. In the middle is the run's tree of tasks, coloured by the worker that ran each
one, and on the right is the history of the selected task. At the bottom is every side effect
the run had.

During this run, worker-2 was killed right after it sent a notification for the "Summarise
prior art" task:

1. The task still finished, on worker-3, on its second attempt.
2. Once worker-2's lease ran out, worker-3 took the task over and replayed the two steps
   worker-2 had already done from the journal, instead of doing them again.
3. The notification shows up once, sent by worker-2. The retry didn't send it a second time.

## What it does

You give it a goal. A worker runs an agent loop against DeepSeek, and on each turn the model
can answer, call a tool (write a file, send a notification), or spawn subtasks. Subtasks go to
other workers, and when they've all finished the parent picks up again with their results.
Tasks can nest up to four levels deep.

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
cp deploy/.env.example deploy/.env

cd deploy
docker compose -f docker-compose.yml -f docker-compose.demo.yml up -d --build

cd ../web
npm ci
npm run dev      # http://localhost:5173
```

Then submit a scripted run from the repo root:

```sh
scripts/demo-run.sh            # .\scripts\demo-run.ps1 on Windows
SCALE=3 scripts/demo-run.sh    # slower turns, so there's time to kill a worker
```

Open the run on the page and press Kill on a worker that's holding a subtask. Its task moves
to another worker when the lease runs out (10 seconds in the demo setup), and Docker restarts
the worker you killed.

With a DeepSeek key set, real goals work too, and spend tokens:

```sh
go run ./cmd/agentctl run "Compare three approaches to rate limiting and recommend one"
```

The main endpoints:

| Endpoint | What it does |
|---|---|
| `POST /runs` | Submit a goal |
| `GET /runs/{id}` | Get a run's status and answer |
| `GET /runs/{id}/events` | Stream the run's events live |
| `GET /runs/{id}/effects` | List the run's tool calls from the ledger |
| `POST /runs/{id}/cancel` | Cancel a run |

The rest are listed in `cmd/coordinator/main.go`.

## Tests

```sh
go test ./...    # integration tests also need DATABASE_URL, RABBITMQ_URL and REDIS_URL
cd web && npm test
scripts/chaos.sh # the chaos suite, in a Linux container (scripts\chaos.ps1 on Windows)
```

The integration tests share a database with the Compose stack, so stop the coordinator and
workers first, or a live worker will grab the tests' tasks.
