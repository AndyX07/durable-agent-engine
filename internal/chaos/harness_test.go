//go:build chaos

package chaos

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/crashpoint"
	"github.com/AndyX07/durable-agent-engine/internal/notifier"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// Timings are seconds, not the production minutes: a suite that waits out
// real leases is a suite nobody runs. They keep production's ratios — the
// heartbeat well under the lease, stuck-pending at twice the lease, and the
// claim takeover after the tool timeout.
var chaosTimings = map[string]string{
	"LEASE_SECONDS":           "4",
	"HEARTBEAT_SECONDS":       "1",
	"STUCK_PENDING_SECONDS":   "8",
	"SEM_TTL_SECONDS":         "4",
	"TOOL_TIMEOUT_SECONDS":    "2",
	"CLAIM_RECLAIM_SECONDS":   "3",
	"REAPER_INTERVAL_SECONDS": "1",
	"MAX_ATTEMPTS":            "3",
	"MAX_DEPTH":               "3",
	"MAX_CHILDREN":            "5",
	"MAX_TURNS":               "12",
	"RUN_TOKEN_BUDGET":        "200000",
	"EST_TOKENS_PER_TASK":     "100",
}

const (
	chaosDatabase = "dae_chaos"
	chaosVhost    = "dae-chaos"
	// orphanGrace is how long a task may sit between owners before I3 calls it
	// orphaned: stuck-pending plus two reaper passes plus slack.
	orphanGrace = 12 * time.Second
)

var binaries struct {
	once sync.Once
	dir  string
	err  error
}

func moduleRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	require.NoError(t, err)
	return root
}

// buildBinaries compiles the real coordinator and worker once per test run.
func buildBinaries(t *testing.T) string {
	t.Helper()
	binaries.once.Do(func() {
		binaries.dir, binaries.err = os.MkdirTemp("", "dae-chaos-bin")
		if binaries.err != nil {
			return
		}
		for _, name := range []string{"coordinator", "worker"} {
			cmd := exec.Command("go", "build", "-o", filepath.Join(binaries.dir, name), "./cmd/"+name)
			cmd.Dir = moduleRoot(t)
			if output, err := cmd.CombinedOutput(); err != nil {
				binaries.err = fmt.Errorf("build %s: %v\n%s", name, err, output)
				return
			}
		}
	})
	require.NoError(t, binaries.err)
	return binaries.dir
}

func requireEnv(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Fatalf("%s is required for the chaos suite (see scripts/chaos.sh)", name)
	}
	return value
}

// harness is one scenario's private copy of the system.
type harness struct {
	t         *testing.T
	ctx       context.Context
	db        *pgxpool.Pool
	baseEnv   map[string]string
	bin       string
	httpAddr  string
	witness   *notifier.Server
	witnessAt *httptest.Server
	tickets   *ticketsServer
	models    *modelWitness
	redis     *redis.Client
	rabbitURL string
	// The processes reach RabbitMQ and Redis through these, so a scenario can
	// cut them off; the harness itself connects directly.
	rabbitProxy *faultProxy
	redisProxy  *faultProxy
	// stayDown names processes that are not restarted after a crash, for
	// scenarios that need a component to stay gone.
	stayDown map[string]bool

	mu        sync.Mutex
	processes map[string]*process
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	ctx := context.Background()
	h := &harness{t: t, ctx: ctx, bin: buildBinaries(t), processes: map[string]*process{}, stayDown: map[string]bool{}}

	databaseURL := freshDatabase(t, requireEnv(t, "CHAOS_POSTGRES_URL"))
	db, err := pgxpool.New(ctx, databaseURL)
	require.NoError(t, err)
	t.Cleanup(db.Close)
	h.db = db

	rabbitURL := freshVhost(t, requireEnv(t, "CHAOS_RABBITMQ_URL"), requireEnv(t, "CHAOS_RABBITMQ_API"))
	h.rabbitURL = rabbitURL
	redisURL := requireEnv(t, "CHAOS_REDIS_URL")
	h.rabbitProxy = newFaultProxy(t, hostOf(t, rabbitURL))
	h.redisProxy = newFaultProxy(t, hostOf(t, redisURL))
	options, err := redis.ParseURL(redisURL)
	require.NoError(t, err)
	client := redis.NewClient(options)
	require.NoError(t, client.FlushDB(ctx).Err())
	h.redis = client
	t.Cleanup(func() { _ = client.Close() })

	h.witness = &notifier.Server{}
	h.witnessAt = httptest.NewServer(h.witness.Handler())
	t.Cleanup(h.witnessAt.Close)
	h.models = newModelWitness(t)
	// Workers offer the tickets server's tools, as they do under Compose.
	h.tickets = newTicketsServer(t)
	mcpConfig := filepath.Join(t.TempDir(), "mcp.json")
	require.NoError(t, os.WriteFile(mcpConfig,
		[]byte(fmt.Sprintf(`{"servers":[{"name":"tickets","url":"%s/mcp"}]}`, h.tickets.url())), 0o600))

	h.httpAddr = freeAddress(t)
	h.baseEnv = map[string]string{
		"DATABASE_URL":         databaseURL,
		"RABBITMQ_URL":         h.rabbitProxy.via(t, rabbitURL),
		"REDIS_URL":            h.redisProxy.via(t, redisURL),
		"WORKSPACE_ROOT":       t.TempDir(),
		"NOTIFY_URL":           h.witnessAt.URL + "/notify",
		"MCP_CONFIG":           mcpConfig,
		"PLAYBOOK_WITNESS_URL": h.models.url,
		"HTTP_ADDR":            h.httpAddr,
		"DEEPSEEK_API_KEY":     "", // the playbook model, never a real one
		"WORKER_TIERS":         "flash,pro",
	}
	for key, value := range chaosTimings {
		h.baseEnv[key] = value
	}
	t.Cleanup(h.stopAll)
	return h
}

// freshDatabase recreates dae_chaos and applies every migration to it.
func freshDatabase(t *testing.T, adminURL string) string {
	t.Helper()
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, adminURL)
	require.NoError(t, err)
	defer admin.Close()
	_, err = admin.Exec(ctx, `DROP DATABASE IF EXISTS `+chaosDatabase+` WITH (FORCE)`)
	require.NoError(t, err)
	_, err = admin.Exec(ctx, `CREATE DATABASE `+chaosDatabase)
	require.NoError(t, err)

	parsed, err := url.Parse(adminURL)
	require.NoError(t, err)
	parsed.Path = "/" + chaosDatabase
	databaseURL := parsed.String()
	db, err := pgxpool.New(ctx, databaseURL)
	require.NoError(t, err)
	defer db.Close()
	migrations, err := filepath.Glob(filepath.Join(moduleRoot(t), "migrations", "*.up.sql"))
	require.NoError(t, err)
	sort.Strings(migrations)
	for _, migration := range migrations {
		statements, err := os.ReadFile(migration)
		require.NoError(t, err)
		_, err = db.Exec(ctx, string(statements))
		require.NoError(t, err, "apply %s", filepath.Base(migration))
	}
	return databaseURL
}

// freshVhost recreates a RabbitMQ virtual host, so queues and leftover
// messages from earlier scenarios — and the dev stack — never mix in.
func freshVhost(t *testing.T, amqpURL, apiURL string) string {
	t.Helper()
	call := func(method, path, body string) {
		request, err := http.NewRequest(method, strings.TrimRight(apiURL, "/")+path, strings.NewReader(body))
		require.NoError(t, err)
		request.Header.Set("Content-Type", "application/json")
		if parsed, err := url.Parse(apiURL); err == nil && parsed.User != nil {
			password, _ := parsed.User.Password()
			request.SetBasicAuth(parsed.User.Username(), password)
		} else {
			request.SetBasicAuth("guest", "guest")
		}
		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		defer response.Body.Close()
		if response.StatusCode >= 300 && !(method == http.MethodDelete && response.StatusCode == http.StatusNotFound) {
			detail, _ := io.ReadAll(response.Body)
			t.Fatalf("RabbitMQ API %s %s: %s %s", method, path, response.Status, detail)
		}
	}
	call(http.MethodDelete, "/api/vhosts/"+chaosVhost, "")
	call(http.MethodPut, "/api/vhosts/"+chaosVhost, "")
	call(http.MethodPut, "/api/permissions/"+chaosVhost+"/guest", `{"configure":".*","write":".*","read":".*"}`)
	return strings.TrimRight(amqpURL, "/") + "/" + chaosVhost
}

func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	return listener.Addr().String()
}

// process is one supervised binary. Like Compose's restart: on-failure, a
// process that crashes is started again — without its crash point, which has
// done its job.
type process struct {
	name     string
	binary   string
	env      map[string]string
	crashAt  string
	stayDown bool

	mu      sync.Mutex
	cmd     *exec.Cmd
	crashes int
	stopped bool
	logs    bytes.Buffer
	exited  chan struct{}
}

func (h *harness) start(name, binary, crashAt string, extra map[string]string) *process {
	env := map[string]string{}
	for key, value := range h.baseEnv {
		env[key] = value
	}
	for key, value := range extra {
		env[key] = value
	}
	p := &process{name: name, binary: filepath.Join(h.bin, binary), env: env, crashAt: crashAt, stayDown: h.stayDown[name]}
	h.mu.Lock()
	h.processes[name] = p
	h.mu.Unlock()
	p.launch(h.t)
	return p
}

// startCoordinator starts the coordinator and waits until it serves HTTP.
func (h *harness) startCoordinator(crashAt string) *process {
	return h.startCoordinatorWith(crashAt, nil)
}

// startCoordinatorWith starts the coordinator with extra settings, such as a
// fault switch, and waits until it serves HTTP.
func (h *harness) startCoordinatorWith(crashAt string, extra map[string]string) *process {
	p := h.start("coordinator", "coordinator", crashAt, extra)
	h.eventually(15*time.Second, "coordinator to serve HTTP", func() bool {
		response, err := http.Get("http://" + h.httpAddr + "/cluster")
		if err != nil {
			return false
		}
		response.Body.Close()
		return response.StatusCode == http.StatusOK
	})
	return p
}

// startWorker starts a worker and waits for its first heartbeat.
func (h *harness) startWorker(name, crashAt string) *process {
	return h.startWorkerWith(name, crashAt, nil)
}

// startWorkerWith starts a worker with extra settings, such as a stop point or
// a smaller semaphore, and waits for its first heartbeat.
func (h *harness) startWorkerWith(name, crashAt string, extra map[string]string) *process {
	env := map[string]string{"WORKER_ID": name}
	for key, value := range extra {
		env[key] = value
	}
	p := h.start(name, "worker", crashAt, env)
	h.eventually(15*time.Second, name+" to heartbeat", func() bool {
		var alive bool
		err := h.db.QueryRow(h.ctx, `SELECT EXISTS (SELECT 1 FROM workers WHERE id = $1 AND last_heartbeat > now() - interval '5 seconds')`, name).Scan(&alive)
		return err == nil && alive
	})
	return p
}

func (p *process) launch(t *testing.T) {
	p.mu.Lock()
	defer p.mu.Unlock()
	env := []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.TempDir()}
	for key, value := range p.env {
		env = append(env, key+"="+value)
	}
	if p.crashAt != "" {
		env = append(env, "DAE_CRASH_AT="+p.crashAt)
	}
	cmd := exec.Command(p.binary)
	cmd.Env = env
	cmd.Stdout = &prefixWriter{process: p}
	cmd.Stderr = cmd.Stdout
	require.NoError(t, cmd.Start(), "start %s", p.name)
	p.cmd = cmd
	exited := make(chan struct{})
	p.exited = exited
	go p.supervise(t, cmd, exited)
}

func (p *process) supervise(t *testing.T, cmd *exec.Cmd, exited chan struct{}) {
	err := cmd.Wait()
	close(exited)
	p.mu.Lock()
	stopped := p.stopped
	p.mu.Unlock()
	if stopped {
		return
	}
	// A crash point exits with 137; a kill by signal reports -1.
	var exit *exec.ExitError
	if !errors.As(err, &exit) || (exit.ExitCode() != crashpoint.ExitCode && exit.ExitCode() != -1) {
		// Only crash points and kills are expected; anything else is a bug.
		p.write(fmt.Sprintf("!!! %s exited unexpectedly: %v\n", p.name, err))
		t.Errorf("%s exited unexpectedly: %v", p.name, err)
		return
	}
	p.mu.Lock()
	p.crashes++
	p.crashAt = "" // restarted processes run clean
	stayDown := p.stayDown
	p.mu.Unlock()
	if stayDown {
		return
	}
	time.Sleep(200 * time.Millisecond)
	p.launch(t)
}

// kill SIGKILLs the process; the supervisor restarts it.
func (p *process) kill() {
	p.mu.Lock()
	cmd := p.cmd
	p.mu.Unlock()
	_ = cmd.Process.Kill()
}

func (p *process) crashCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.crashes
}

func (p *process) stop() {
	p.mu.Lock()
	p.stopped = true
	cmd, exited := p.cmd, p.exited
	p.mu.Unlock()
	if cmd == nil || cmd.Process == nil {
		return
	}
	_ = cmd.Process.Signal(os.Interrupt)
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		<-exited
	}
}

func (h *harness) stopAll() {
	h.mu.Lock()
	processes := make([]*process, 0, len(h.processes))
	for _, p := range h.processes {
		processes = append(processes, p)
	}
	h.mu.Unlock()
	for _, p := range processes {
		p.stop()
	}
	if h.t.Failed() {
		for _, p := range processes {
			h.t.Logf("---- %s output (last 60 lines) ----\n%s", p.name, p.tail(60))
		}
	}
}

func (p *process) write(text string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.logs.WriteString(text)
}

func (p *process) tail(lines int) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	all := strings.Split(strings.TrimRight(p.logs.String(), "\n"), "\n")
	if len(all) > lines {
		all = all[len(all)-lines:]
	}
	return strings.Join(all, "\n")
}

type prefixWriter struct{ process *process }

func (w *prefixWriter) Write(data []byte) (int, error) {
	w.process.write(string(data))
	return len(data), nil
}

// submit starts a run through the coordinator's public API.
func (h *harness) submit(goal string) string {
	h.t.Helper()
	body, err := json.Marshal(map[string]string{"goal": goal})
	require.NoError(h.t, err)
	response, err := http.Post("http://"+h.httpAddr+"/runs", "application/json", bytes.NewReader(body))
	require.NoError(h.t, err)
	defer response.Body.Close()
	require.Equal(h.t, http.StatusCreated, response.StatusCode)
	var created struct {
		RunID string `json:"run_id"`
	}
	require.NoError(h.t, json.NewDecoder(response.Body).Decode(&created))
	return created.RunID
}

// awaitFinished waits for the run to end, checking I3 every second on the
// way: a run that stops making progress fails here, with the orphan named,
// rather than at the timeout.
func (h *harness) awaitFinished(runID string, timeout time.Duration) string {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	lastOrphanCheck := time.Now()
	for {
		var status string
		require.NoError(h.t, h.db.QueryRow(h.ctx, `SELECT status FROM runs WHERE id = $1`, runID).Scan(&status))
		if status == "completed" || status == "failed" || status == "cancelled" {
			return status
		}
		if time.Since(lastOrphanCheck) >= time.Second {
			require.NoError(h.t, NoOrphans(h.ctx, h.db, runID, orphanGrace))
			lastOrphanCheck = time.Now()
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("run %s still %s after %s", runID, status, timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// checkInvariants asserts all four invariants; every scenario ends with it.
func (h *harness) checkInvariants(runID string) {
	h.t.Helper()
	require.NoError(h.t, TerminalConvergence(h.ctx, h.db, runID), "I1 terminal convergence")
	require.NoError(h.t, NoDuplicateEffects(h.deliveries(runID)), "I2 no duplicate effects")
	require.NoError(h.t, NoOrphans(h.ctx, h.db, runID, 0), "I3 no orphans")
	require.NoError(h.t, SingleOwnership(h.ctx, h.db, runID), "I4 single ownership")
}

func (h *harness) deliveries(runID string) []notifier.Delivery {
	h.t.Helper()
	response, err := http.Get(h.witnessAt.URL + "/deliveries?run_id=" + runID)
	require.NoError(h.t, err)
	defer response.Body.Close()
	var body struct {
		Deliveries []notifier.Delivery `json:"deliveries"`
	}
	require.NoError(h.t, json.NewDecoder(response.Body).Decode(&body))
	return body.Deliveries
}

func (h *harness) eventually(timeout time.Duration, what string, condition func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for !condition() {
		if time.Now().After(deadline) {
			h.t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
