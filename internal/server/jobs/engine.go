//go:build linux

package jobs

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs/jobdb"
)

type EngineConfig struct {
	Owner              string
	LeaseDuration      time.Duration
	PollInterval       time.Duration
	CancelPollInterval time.Duration
	MaxConcurrent      int
}

type Engine struct {
	db                 *jobdb.Store
	owner              string
	leaseDuration      time.Duration
	pollInterval       time.Duration
	cancelPollInterval time.Duration
	slots              chan struct{}
	wake               chan struct{}

	runnersMu sync.RWMutex
	runners   map[string]map[string]Workflow
	current   map[string]string
	running   sync.Map

	claimMu  sync.Mutex
	draining atomic.Bool
	activeWg sync.WaitGroup

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// boundTasks tracks the latest task bound to each execution so the
	// engine can manage its lifetime: retries keep it alive (the UPID is
	// recorded in job history), terminal outcomes close it.
	boundTasks sync.Map
}

type Workflow func(*WorkflowContext) error

type Activity func(context.Context, ActivityInfo) (json.RawMessage, error)

type ActivityInfo struct {
	Execution        jobdb.Execution
	Name             string
	IdempotencyKey   string
	ResumeCheckpoint json.RawMessage
	checkpoint       func(context.Context, json.RawMessage) error
}

type WorkflowContext struct {
	Context   context.Context
	Execution jobdb.Execution
	db        *jobdb.Store
	engine    *Engine
	position  int
}

type RetryableError struct {
	Err   error
	Delay time.Duration
}

func (e *RetryableError) Error() string {
	return e.Err.Error()
}

func (e *RetryableError) Unwrap() error {
	return e.Err
}

type nonRetryableError struct {
	err error
}

func (e nonRetryableError) Error() string {
	return e.err.Error()
}

func (e nonRetryableError) Unwrap() error {
	return e.err
}

func NonRetryable(err error) error {
	if err == nil {
		return nil
	}
	return nonRetryableError{err: err}
}

func NewEngine(db *jobdb.Store, config EngineConfig) (*Engine, error) {
	if db == nil {
		return nil, errors.New("workflow database is required")
	}
	if config.MaxConcurrent < 1 {
		return nil, errors.New("workflow max concurrency must be positive")
	}
	if config.LeaseDuration <= 0 {
		config.LeaseDuration = time.Minute
	}
	if config.PollInterval <= 0 {
		config.PollInterval = time.Second
	}
	if config.PollInterval >= config.LeaseDuration {
		return nil, errors.New("workflow poll interval must be shorter than the lease duration")
	}
	if config.CancelPollInterval <= 0 {
		config.CancelPollInterval = time.Second
	}
	if config.Owner == "" {
		hostname, err := os.Hostname()
		if err != nil {
			return nil, fmt.Errorf("getting workflow engine hostname: %w", err)
		}
		config.Owner = fmt.Sprintf("%s:%d", hostname, os.Getpid())
	}
	return &Engine{
		db:                 db,
		owner:              config.Owner,
		leaseDuration:      config.LeaseDuration,
		pollInterval:       config.PollInterval,
		cancelPollInterval: config.CancelPollInterval,
		slots:              make(chan struct{}, config.MaxConcurrent),
		wake:               make(chan struct{}, 1),
		runners:            make(map[string]map[string]Workflow),
		current:            make(map[string]string),
	}, nil
}

func (e *Engine) Register(kind string, workflow Workflow) error {
	return e.RegisterVersion(kind, "1", workflow)
}

func (e *Engine) RegisterVersion(kind, version string, workflow Workflow) error {
	if kind == "" || version == "" || workflow == nil {
		return errors.New("workflow kind, version, and runner are required")
	}
	e.runnersMu.Lock()
	defer e.runnersMu.Unlock()
	if e.ctx != nil {
		return errors.New("cannot register a workflow after the engine starts")
	}
	if e.runners[kind] == nil {
		e.runners[kind] = make(map[string]Workflow)
	}
	if _, exists := e.runners[kind][version]; exists {
		return fmt.Errorf("workflow %q version %q is already registered", kind, version)
	}
	e.runners[kind][version] = workflow
	e.current[kind] = version
	return nil
}

func RegisterDatabaseAwareVersions[TDef, TInput any](
	engine *Engine,
	kind string,
	load func(string) (TDef, error),
	run func(*WorkflowContext, TDef, TInput, bool) error,
) error {
	register := func(version string, databaseAware bool) error {
		return engine.RegisterVersion(kind, version, func(w *WorkflowContext) error {
			var input TInput
			if err := json.Unmarshal(w.Execution.Payload, &input); err != nil {
				return NonRetryable(fmt.Errorf("decoding %s workflow input: %w", kind, err))
			}
			def, err := load(w.Execution.DefinitionID)
			if err != nil {
				return NonRetryable(fmt.Errorf("getting %s workflow definition: %w", kind, err))
			}
			return run(w, def, input, databaseAware)
		})
	}
	if err := register("1", false); err != nil {
		return err
	}
	return register("2", true)
}

func (e *Engine) Start(ctx context.Context) error {
	e.runnersMu.Lock()
	defer e.runnersMu.Unlock()
	if e.ctx != nil {
		return errors.New("workflow engine already started")
	}
	e.ctx, e.cancel = context.WithCancel(ctx)
	e.wg.Go(e.run)
	return nil
}

func (e *Engine) Close() {
	if e.cancel == nil {
		return
	}
	e.cancel()
	e.running.Range(func(_, value any) bool {
		if cancel, ok := value.(context.CancelFunc); ok {
			cancel()
		}
		return true
	})
	e.wg.Wait()
}

// PauseClaiming stops this engine from claiming new executions while allowing
// already claimed executions to finish and renew their leases.
func (e *Engine) PauseClaiming() {
	e.claimMu.Lock()
	e.draining.Store(true)
	e.claimMu.Unlock()
}

// ResumeClaiming re-enables claiming after a failed reload rollback.
func (e *Engine) ResumeClaiming() {
	e.claimMu.Lock()
	e.draining.Store(false)
	e.claimMu.Unlock()
	e.signal()
}

// IsDraining reports whether the engine is paused for drain.
func (e *Engine) IsDraining() bool {
	return e.draining.Load()
}

// ActiveCount returns the number of currently executing workflows in this engine.
func (e *Engine) ActiveCount() int {
	count := 0
	e.running.Range(func(_, _ any) bool {
		count++
		return true
	})
	return count
}

// WaitActive blocks until all actively running executions in this engine finish
// or ctx is canceled.
func (e *Engine) WaitActive(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		e.activeWg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// BoundTaskUPIDs returns the UPIDs of worker tasks currently bound to active
// executions in this engine.
func (e *Engine) BoundTaskUPIDs() map[string]bool {
	upids := make(map[string]bool)
	e.running.Range(func(execIDAny, _ any) bool {
		execID, ok := execIDAny.(string)
		if !ok {
			return true
		}
		if v, ok := e.boundTasks.Load(execID); ok {
			if u, ok := v.(interface{ UPID() string }); ok {
				if upid := u.UPID(); upid != "" {
					upids[upid] = true
				}
			}
		}
		return true
	})
	return upids
}

func (e *Engine) Submit(ctx context.Context, request jobdb.SubmitRequest) (jobdb.Execution, bool, error) {
	e.runnersMu.RLock()
	version, registered := e.current[request.Kind]
	e.runnersMu.RUnlock()
	if !registered {
		return jobdb.Execution{}, false, fmt.Errorf("workflow %q is not registered", request.Kind)
	}
	if request.ID == "" {
		id, err := NewExecutionID()
		if err != nil {
			return jobdb.Execution{}, false, err
		}
		request.ID = id
	}
	if request.RunAt.IsZero() {
		request.RunAt = time.Now()
	}
	request.WorkflowVersion = version
	execution, created, err := e.db.Submit(ctx, request)
	if err != nil {
		return jobdb.Execution{}, false, err
	}
	if created {
		e.signal()
	}
	return execution, created, nil
}

func (e *Engine) Cancel(ctx context.Context, id string) (jobdb.Execution, error) {
	execution, err := e.db.Cancel(ctx, id, time.Now())
	if err != nil {
		return jobdb.Execution{}, err
	}
	if value, ok := e.running.Load(id); ok {
		if cancel, ok := value.(context.CancelFunc); ok {
			cancel()
		}
	}
	e.signal()
	return execution, nil
}

func (e *Engine) CancelDefinition(ctx context.Context, kind, definitionID string) (jobdb.Execution, error) {
	execution, err := e.db.GetActiveExecution(ctx, kind, definitionID)
	if err != nil {
		return jobdb.Execution{}, err
	}
	return e.Cancel(ctx, execution.ID)
}

func (e *Engine) Get(ctx context.Context, id string) (jobdb.Execution, error) {
	return e.db.GetExecution(ctx, id)
}

func (e *Engine) GetByDedupeKey(ctx context.Context, dedupeKey string) (jobdb.Execution, error) {
	return e.db.GetExecutionByDedupeKey(ctx, dedupeKey)
}

func (e *Engine) ListExecutions(ctx context.Context, filter jobdb.ListExecutionsFilter) ([]jobdb.Execution, error) {
	return e.db.ListExecutions(ctx, filter)
}

func (e *Engine) ExecutionUPID(ctx context.Context, executionID string) (string, error) {
	return e.db.ExecutionUPID(ctx, executionID)
}

func (e *Engine) ActiveDefinitions(ctx context.Context, kind string) (map[string]bool, error) {
	return e.db.ActiveDefinitionIDs(ctx, kind)
}

func (e *Engine) ActiveExecution(ctx context.Context, kind, definitionID string) (jobdb.Execution, error) {
	return e.db.GetActiveExecution(ctx, kind, definitionID)
}

func (e *Engine) Events(ctx context.Context, id string) ([]jobdb.Event, error) {
	return e.db.ListEvents(ctx, id)
}

func (w *WorkflowContext) Activity(name string, input json.RawMessage, activity Activity) (json.RawMessage, error) {
	return w.activity(w.Context, name, input, activity)
}

func (w *WorkflowContext) Step(name string, step func(context.Context) error) error {
	if step == nil {
		return errors.New("workflow step is required")
	}
	_, err := w.Activity(name, json.RawMessage(`{}`), func(ctx context.Context, _ ActivityInfo) (json.RawMessage, error) {
		if err := step(ctx); err != nil {
			return nil, err
		}
		return json.RawMessage(`{}`), nil
	})
	return err
}

// Finalize runs the durable finalizer after cancellation.
func (w *WorkflowContext) Finalize(finalizer func(context.Context) error) error {
	if finalizer == nil {
		return errors.New("workflow finalizer is required")
	}
	_, err := w.activityAt(context.WithoutCancel(w.Context), jobdb.FinalizePosition, "finalize", json.RawMessage(`{}`), func(ctx context.Context, _ ActivityInfo) (json.RawMessage, error) {
		if err := finalizer(ctx); err != nil {
			return nil, err
		}
		return json.RawMessage(`{}`), nil
	})
	return err
}

func (w *WorkflowContext) activity(ctx context.Context, name string, input json.RawMessage, activity Activity) (json.RawMessage, error) {
	if activity == nil {
		return nil, errors.New("workflow activity is required")
	}
	w.position++
	return w.activityAt(ctx, w.position, name, input, activity)
}

func (w *WorkflowContext) activityAt(ctx context.Context, position int, name string, input json.RawMessage, activity Activity) (json.RawMessage, error) {
	if activity == nil {
		return nil, errors.New("workflow activity is required")
	}
	canonicalInput, err := canonicalJSON(input)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(canonicalInput)
	record, completed, err := w.db.StartActivity(ctx, w.Execution.ID, w.Execution.LeaseOwner, w.Execution.Attempt, position, name, hex.EncodeToString(hash[:]), time.Now())
	if err != nil {
		return nil, err
	}
	if completed {
		return record.Result, nil
	}
	info := ActivityInfo{
		Execution:        w.Execution,
		Name:             name,
		IdempotencyKey:   w.Execution.ID + ":" + name,
		ResumeCheckpoint: record.Checkpoint,
		checkpoint: func(ctx context.Context, value json.RawMessage) error {
			return w.db.CheckpointActivity(ctx, w.Execution.ID, w.Execution.LeaseOwner, w.Execution.Attempt, name, value)
		},
	}
	result, err := activity(ctx, info)
	recordCtx, cancelRecord := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancelRecord()
	if err != nil {
		if retryErr := w.db.FailActivity(recordCtx, w.Execution.ID, w.Execution.LeaseOwner, w.Execution.Attempt, name, err.Error()); retryErr != nil {
			return nil, fmt.Errorf("recording workflow activity failure: %w", retryErr)
		}
		return nil, err
	}
	if err := w.db.CompleteActivity(recordCtx, w.Execution.ID, w.Execution.LeaseOwner, w.Execution.Attempt, name, result, time.Now()); err != nil {
		return nil, err
	}
	return result, nil
}

func (i ActivityInfo) Checkpoint(ctx context.Context, value json.RawMessage) error {
	if i.checkpoint == nil {
		return errors.New("activity checkpoint is unavailable")
	}
	return i.checkpoint(ctx, value)
}

// Invalidate un-completes a completed activity so the next attempt
// re-runs it instead of replaying its result.
func (w *WorkflowContext) Invalidate(name string) error {
	return w.db.InvalidateActivity(w.Context, w.Execution.ID, w.Execution.LeaseOwner, w.Execution.Attempt, name)
}

func (w *WorkflowContext) ExecutionID() string {
	return w.Execution.ID
}

func (w *WorkflowContext) FinalAttempt() bool {
	return IsFinalAttempt(w.Execution)
}

// IsFinalAttempt reports whether the running attempt is the
// execution's last, so failure finalization can run exactly once.
func IsFinalAttempt(execution jobdb.Execution) bool {
	return execution.Attempt >= execution.MaxAttempts
}

func (e *Engine) run() {
	ticker := time.NewTicker(e.pollInterval)
	defer ticker.Stop()
	for {
		if !e.dispatch() {
			return
		}
		select {
		case <-e.ctx.Done():
			return
		case <-e.wake:
		case <-ticker.C:
		}
	}
}

func (e *Engine) dispatch() bool {
	for {
		e.claimMu.Lock()
		if e.draining.Load() {
			e.claimMu.Unlock()
			return true
		}
		select {
		case <-e.ctx.Done():
			e.claimMu.Unlock()
			return false
		case e.slots <- struct{}{}:
		default:
			e.claimMu.Unlock()
			return true
		}

		execution, claimed, err := e.db.Claim(e.ctx, e.owner, time.Now(), time.Now().Add(e.leaseDuration))
		if err != nil {
			<-e.slots
			e.claimMu.Unlock()
			log.Error(err, "workflow engine claim failed")
			return true
		}
		if !claimed {
			<-e.slots
			e.claimMu.Unlock()
			return true
		}
		e.activeWg.Add(1)
		e.claimMu.Unlock()

		e.wg.Go(func() {
			defer e.activeWg.Done()
			defer func() { <-e.slots }()
			e.runExecution(execution)
		})
	}
}

func (e *Engine) runExecution(execution jobdb.Execution) {
	e.runnersMu.RLock()
	workflow := e.runners[execution.Kind][execution.WorkflowVersion]
	e.runnersMu.RUnlock()
	if workflow == nil {
		e.finish(execution, NonRetryable(fmt.Errorf("workflow %q version %q is not registered", execution.Kind, execution.WorkflowVersion)))
		return
	}

	ctx, cancel := context.WithCancel(e.ctx)
	ctx = e.withAbortBinder(ctx, execution.ID)
	e.running.Store(execution.ID, cancel)
	defer func() {
		e.running.Delete(execution.ID)
		cancel()
	}()

	workflowContext := &WorkflowContext{Context: ctx, Execution: execution, db: e.db, engine: e}
	done := make(chan error, 1)
	go func() {
		done <- workflow(workflowContext)
	}()

	heartbeat := time.NewTicker(e.leaseDuration / 3)
	defer heartbeat.Stop()
	cancelPoll := time.NewTicker(e.cancelPollInterval)
	defer cancelPoll.Stop()
	canceledByPoll := false
	for {
		select {
		case err := <-done:
			if err == nil {
				if replayErr := e.db.EnsureReplayComplete(e.ctx, execution.ID, e.owner, execution.Attempt, workflowContext.position); replayErr != nil {
					err = NonRetryable(fmt.Errorf("validating workflow replay: %w", replayErr))
				}
			}
			e.finish(execution, err)
			return
		case <-heartbeat.C:
			if err := e.db.RenewLease(e.ctx, execution.ID, e.owner, execution.Attempt, time.Now().Add(e.leaseDuration)); err != nil {
				cancel()
				log.Error(err, "workflow engine lease renewal failed", "executionID", execution.ID)
			}
		case <-cancelPoll.C:
			if !canceledByPoll {
				if cur, err := e.db.GetExecution(e.ctx, execution.ID); err == nil && cur.CancelRequested {
					canceledByPoll = true
					cancel()
				}
			}
		case <-e.ctx.Done():
			cancel()
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
				log.Error(err, "workflow stopped with error during shutdown", "executionID", execution.ID)
			}
			return
		}
	}
}

func (e *Engine) finish(execution jobdb.Execution, runErr error) {
	current, err := e.lookupExecutionWithRetry(execution.ID)
	if err != nil {
		if e.ctx.Err() != nil {
			log.Warn("workflow engine shutting down, leaving execution to lease expiry", "executionID", execution.ID, "error", err)
			return
		}
		log.Error(err, "workflow engine state lookup failed after retries", "executionID", execution.ID)
	} else {
		execution = current
	}
	if execution.CancelRequested {
		runErr = nil
	} else if errors.Is(runErr, context.Canceled) || errors.Is(runErr, context.DeadlineExceeded) {
		return
	}
	if runErr == nil {
		state := jobdb.StateSucceeded
		if execution.CancelRequested {
			state = jobdb.StateCanceled
		}
		if err := e.db.Finish(e.ctx, execution.ID, e.owner, execution.Attempt, state, time.Now(), ""); err != nil {
			log.Error(err, "workflow engine completion failed", "executionID", execution.ID)
		}
		e.closeBoundTask(execution.ID)
		return
	}

	var nonRetryable nonRetryableError
	if errors.As(runErr, &nonRetryable) || execution.Attempt >= execution.MaxAttempts {
		if err := e.db.Finish(e.ctx, execution.ID, e.owner, execution.Attempt, jobdb.StateFailed, time.Now(), runErr.Error()); err != nil {
			log.Error(err, "workflow engine failure completion failed", "executionID", execution.ID)
		}
		e.closeBoundTask(execution.ID)
		return
	}

	delay := retryDelay(execution, runErr)
	if err := e.db.Finish(e.ctx, execution.ID, e.owner, execution.Attempt, jobdb.StatePending, time.Now().Add(delay), runErr.Error()); err != nil {
		log.Error(err, "workflow engine retry scheduling failed", "executionID", execution.ID)
		return
	}
	e.noteRetry(execution, delay, runErr)
	e.signal()
}

func (e *Engine) lookupExecutionWithRetry(id string) (jobdb.Execution, error) {
	backoff := []time.Duration{200 * time.Millisecond, 500 * time.Millisecond, time.Second}
	var lastErr error
	for attempt := 0; ; attempt++ {
		execution, err := e.db.GetExecution(e.ctx, id)
		if err == nil {
			return execution, nil
		}
		lastErr = err
		if attempt == len(backoff) {
			return jobdb.Execution{}, lastErr
		}
		t := time.NewTimer(backoff[attempt])
		select {
		case <-t.C:
		case <-e.ctx.Done():
			t.Stop()
			return jobdb.Execution{}, e.ctx.Err()
		}
	}
}

// closeBoundTask closes the execution's bound task (queued placeholder)
// once the execution reaches a terminal state. Real worker tasks do not
// implement Close and are left to their own lifecycle.
func (e *Engine) closeBoundTask(executionID string) {
	v, ok := e.boundTasks.LoadAndDelete(executionID)
	if !ok {
		return
	}
	if closer, ok := v.(interface{ Close() }); ok {
		closer.Close()
	}
}

// noteRetry records the failed attempt on the execution's bound queued task
// so the task log and live state show why the job is waiting to retry.
func (e *Engine) noteRetry(execution jobdb.Execution, delay time.Duration, runErr error) {
	v, ok := e.boundTasks.Load(execution.ID)
	if !ok {
		return
	}
	setter, ok := v.(interface{ SetState(string) })
	if !ok {
		return
	}
	msg := runErr.Error()
	if len(msg) > 300 {
		msg = msg[:300] + "..."
	}
	setter.SetState(fmt.Sprintf("RETRYING: attempt %d/%d failed: %s; retrying in %s", execution.Attempt, execution.MaxAttempts, msg, delay.Round(time.Second)))
}

func retryDelay(execution jobdb.Execution, err error) time.Duration {
	delay := execution.RetryInitialDelay
	var retryable *RetryableError
	if errors.As(err, &retryable) && retryable.Delay > 0 {
		delay = retryable.Delay
	}
	if delay > execution.RetryMaxDelay {
		return execution.RetryMaxDelay
	}
	for attempt := 1; attempt < execution.Attempt; attempt++ {
		if delay >= execution.RetryMaxDelay/2 {
			return execution.RetryMaxDelay
		}
		delay *= 2
	}
	return delay
}

func canonicalJSON(value json.RawMessage) ([]byte, error) {
	if !json.Valid(value) {
		return nil, errors.New("workflow activity input must be valid JSON")
	}
	var decoded any
	if err := json.Unmarshal(value, &decoded); err != nil {
		return nil, fmt.Errorf("decoding workflow activity input: %w", err)
	}
	return json.Marshal(decoded)
}

func NewExecutionID() (string, error) {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", fmt.Errorf("generating workflow execution ID: %w", err)
	}
	return hex.EncodeToString(bytes[:]), nil
}

func (e *Engine) signal() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}
