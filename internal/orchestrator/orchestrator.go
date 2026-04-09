package orchestrator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/robinfai/codex-task-pusher/internal/acp"
	"github.com/robinfai/codex-task-pusher/internal/analyzer"
)

type ExitCode int

const (
	ExitCompleted  ExitCode = 0
	ExitRuntime    ExitCode = 1
	ExitNeedsHuman ExitCode = 2
)

type RunnerFactory func(raw io.Writer) (acp.Runner, error)

type InteractiveInput interface {
	PendingMessages() []string
}

type StaticInput struct {
	Messages []string
}

func (s *StaticInput) PendingMessages() []string {
	out := append([]string(nil), s.Messages...)
	s.Messages = nil
	return out
}

type EventKind string

const (
	EventRunStarted          EventKind = "run_started"
	EventRoundStarted        EventKind = "round_started"
	EventWorkerStarted       EventKind = "worker_started"
	EventWorkerMessageDelta  EventKind = "worker_message_delta"
	EventUserMessageQueued   EventKind = "user_message_queued"
	EventWorkerTurnCompleted EventKind = "worker_turn_completed"
	EventAnalyzerStarted     EventKind = "analyzer_started"
	EventAnalyzerDecision    EventKind = "analyzer_decision"
	EventInteractiveDisabled EventKind = "interactive_disabled"
	EventQuitRequested       EventKind = "quit_requested"
	EventRunFinished         EventKind = "run_finished"
)

var workerMessageQuietPeriod = 150 * time.Millisecond

type Event struct {
	Kind              EventKind     `json:"kind"`
	RunID             string        `json:"run_id,omitempty"`
	Round             int           `json:"round,omitempty"`
	Phase             string        `json:"phase,omitempty"`
	Preview           string        `json:"preview,omitempty"`
	FullMessage       string        `json:"full_message,omitempty"`
	AssistantRole     string        `json:"assistant_role,omitempty"`
	Reason            string        `json:"reason,omitempty"`
	NextActionPreview string        `json:"next_action_preview,omitempty"`
	StateDir          string        `json:"state_dir,omitempty"`
	Elapsed           time.Duration `json:"elapsed,omitempty"`
	QueuedInputCount  int           `json:"queued_input_count,omitempty"`
	Message           string        `json:"message,omitempty"`
	StopReason        string        `json:"stop_reason,omitempty"`
	Decision          string        `json:"decision,omitempty"`
	Completed         bool          `json:"completed,omitempty"`
}

type Options struct {
	CWD              string
	Task             string
	Language         string
	MaxRounds        int
	StateDir         string
	WorkerSession    acp.SessionSettings
	AnalyzerSession  acp.SessionSettings
	WorkerFactory    RunnerFactory
	AnalyzerFactory  RunnerFactory
	InteractiveInput InteractiveInput
	EventSink        func(Event)
}

type Result struct {
	ExitCode  ExitCode
	Completed bool
	Summary   string
	Rounds    int
	RunID     string
	RunDir    string
}

type persistedRunResult struct {
	ExitCode          ExitCode `json:"exit_code"`
	Completed         bool     `json:"completed"`
	Summary           string   `json:"summary"`
	Rounds            int      `json:"rounds"`
	RunID             string   `json:"run_id"`
	RunDir            string   `json:"run_dir"`
	Decision          string   `json:"decision,omitempty"`
	TerminationReason string   `json:"termination_reason"`
	Error             string   `json:"error,omitempty"`
}

type runMetadata struct {
	RunID     string              `json:"run_id"`
	CWD       string              `json:"cwd"`
	Task      string              `json:"task"`
	MaxRounds int                 `json:"max_rounds"`
	StartedAt time.Time           `json:"started_at"`
	Worker    acp.SessionSettings `json:"worker"`
	Analyzer  acp.SessionSettings `json:"analyzer"`
}

var (
	newRunIDFunc  = newRunID
	mkdirAllFunc  = os.MkdirAll
	writeJSONFunc = writeJSON
	tempDirFunc   = os.TempDir
)

type workerUpdateSubscriber interface {
	SubscribeSessionUpdates(sessionID string) (cancel func(), updates <-chan acp.SessionUpdate)
}

func Run(ctx context.Context, opts Options) (Result, error) {
	if opts.MaxRounds <= 0 {
		opts.MaxRounds = 12
	}

	effectiveStateDir := opts.StateDir
	if effectiveStateDir == "" && opts.CWD != "" {
		effectiveStateDir = filepath.Join(opts.CWD, ".codex-task-pusher", "runs")
	}

	bootstrapRunID := newBootstrapRunID()
	failBootstrap := func(runID, preferredRunDir, termination string, err error) (Result, error) {
		artifactRunID := runID
		if artifactRunID == "" {
			artifactRunID = bootstrapRunID
		}

		candidateDirs := uniquePaths(
			preferredRunDir,
			joinIfBase(effectiveStateDir, "bootstrap-failures", artifactRunID),
			joinIfBase(opts.CWD, ".codex-task-pusher", "bootstrap-failures", artifactRunID),
			filepath.Join(tempDirFunc(), "codex-task-pusher", "bootstrap-failures", artifactRunID),
		)

		result := Result{
			ExitCode:  ExitRuntime,
			Completed: false,
			Summary:   err.Error(),
			Rounds:    0,
			RunID:     artifactRunID,
		}

		var attemptFailures []string
		for _, dir := range candidateDirs {
			if dir == "" {
				continue
			}
			if mkErr := mkdirAllFunc(dir, 0o755); mkErr != nil {
				attemptFailures = append(attemptFailures, fmt.Sprintf("mkdir %s: %v", dir, mkErr))
				continue
			}

			resultPath := filepath.Join(dir, "result.json")
			attemptResult := result
			persisted, writeErr := writePersistedRunResult(resultPath, artifactRunID, dir, attemptResult, termination, "", err)
			if writeErr == nil {
				result = persisted
				emit(opts.EventSink, Event{
					Kind:      EventRunFinished,
					RunID:     result.RunID,
					Phase:     "finished",
					Preview:   promptPreview(result.Summary),
					StateDir:  result.RunDir,
					Message:   promptPreview(result.Summary),
					Completed: false,
				})
				return result, err
			}
			attemptFailures = append(attemptFailures, fmt.Sprintf("write %s: %v", resultPath, writeErr))
		}

		emit(opts.EventSink, Event{
			Kind:      EventRunFinished,
			RunID:     result.RunID,
			Phase:     "finished",
			Preview:   promptPreview(result.Summary),
			Message:   promptPreview(result.Summary),
			Completed: false,
		})
		if len(attemptFailures) > 0 {
			return result, fmt.Errorf("%w; additionally failed to write final result across bootstrap candidates: %s", err, strings.Join(attemptFailures, "; "))
		}
		return result, err
	}

	if opts.CWD == "" {
		return failBootstrap("", "", "bootstrap_validation_cwd", fmt.Errorf("cwd is required"))
	}
	if opts.Task == "" {
		return failBootstrap("", "", "bootstrap_validation_task", fmt.Errorf("task is required"))
	}
	opts.StateDir = effectiveStateDir
	if opts.WorkerFactory == nil || opts.AnalyzerFactory == nil {
		return failBootstrap("", "", "bootstrap_validation_factories", fmt.Errorf("worker and analyzer factories are required"))
	}

	runID, err := newRunIDFunc()
	if err != nil {
		return failBootstrap("", "", "bootstrap_run_id", fmt.Errorf("create run id: %w", err))
	}
	runDir := filepath.Join(opts.StateDir, runID)
	roundsDir := filepath.Join(runDir, "rounds")
	resultPath := filepath.Join(runDir, "result.json")
	if err := mkdirAllFunc(roundsDir, 0o755); err != nil {
		return failBootstrap(runID, runDir, "bootstrap_state_scaffolding", fmt.Errorf("create state dir: %w", err))
	}

	meta := runMetadata{
		RunID:     runID,
		CWD:       opts.CWD,
		Task:      opts.Task,
		MaxRounds: opts.MaxRounds,
		StartedAt: time.Now().UTC(),
		Worker:    opts.WorkerSession,
		Analyzer:  opts.AnalyzerSession,
	}
	if err := writeJSONFunc(filepath.Join(runDir, "metadata.json"), meta); err != nil {
		return failBootstrap(runID, runDir, "bootstrap_metadata", fmt.Errorf("write metadata: %w", err))
	}
	runStarted := newProgressEvent(EventRunStarted, runID, 0, "starting", promptPreview(opts.Task), runDir, meta.StartedAt, 0)
	runStarted.Message = fmt.Sprintf("run started in %s", opts.CWD)
	emit(opts.EventSink, runStarted)
	persistResult := func(result Result, termination, decision string, runErr error) (Result, error) {
		return writePersistedRunResult(resultPath, runID, runDir, result, termination, decision, runErr)
	}
	failRun := func(round int, err error) (Result, error) {
		result := Result{
			ExitCode:  ExitRuntime,
			Completed: false,
			Summary:   err.Error(),
			Rounds:    round,
			RunID:     runID,
			RunDir:    runDir,
		}
		persisted, persistErr := persistResult(result, "runtime_error", "", err)
		result = persisted
		finished := newProgressEvent(EventRunFinished, runID, round, "finished", promptPreview(result.Summary), result.RunDir, meta.StartedAt, queuedInputCount(opts.InteractiveInput))
		finished.Message = promptPreview(result.Summary)
		finished.Completed = false
		emit(opts.EventSink, finished)
		if persistErr != nil {
			return result, fmt.Errorf("%w; additionally failed to write final result: %v", err, persistErr)
		}
		return result, err
	}

	workerRaw, err := os.Create(filepath.Join(runDir, "worker.stream.ndjson"))
	if err != nil {
		return failRun(0, fmt.Errorf("create worker stream: %w", err))
	}
	defer workerRaw.Close()

	worker, err := opts.WorkerFactory(workerRaw)
	if err != nil {
		return failRun(0, fmt.Errorf("start worker runner: %w", err))
	}
	defer worker.Close()

	if _, err := worker.Initialize(ctx); err != nil {
		return failRun(0, fmt.Errorf("initialize worker runner: %w", err))
	}
	workerSession, err := worker.NewSession(ctx, acp.NewSessionParams{CWD: opts.CWD})
	if err != nil {
		return failRun(0, fmt.Errorf("new worker session: %w", err))
	}
	defer worker.CloseSession(context.Background(), workerSession.ID)

	if err := acp.ApplySessionSettings(ctx, worker, *workerSession, opts.WorkerSession); err != nil {
		return failRun(0, fmt.Errorf("configure worker session: %w", err))
	}

	nextPrompt := opts.Task
	lastContinuePrompt := ""

	for round := 1; round <= opts.MaxRounds; round++ {
		promptText := nextPrompt
		queuedMessages := 0
		if opts.InteractiveInput != nil {
			messages := opts.InteractiveInput.PendingMessages()
			queuedMessages = len(messages)
			for _, message := range messages {
				event := newProgressEvent(EventUserMessageQueued, runID, round, "input", promptPreview(message), runDir, meta.StartedAt, queuedMessages)
				event.Message = message
				emit(opts.EventSink, event)
			}
			promptText = mergePromptWithUserMessages(promptText, messages)
		}
		roundStarted := newProgressEvent(EventRoundStarted, runID, round, "worker", promptPreview(promptText), runDir, meta.StartedAt, queuedMessages)
		roundStarted.Message = promptPreview(promptText)
		emit(opts.EventSink, roundStarted)
		workerStarted := newProgressEvent(EventWorkerStarted, runID, round, "worker", promptPreview(promptText), runDir, meta.StartedAt, queuedMessages)
		workerStarted.Message = promptPreview(promptText)
		emit(opts.EventSink, workerStarted)

		emitWorkerDelta := func(text string) {
			event := newProgressEvent(EventWorkerMessageDelta, runID, round, "worker", promptPreview(text), runDir, meta.StartedAt, queuedInputCount(opts.InteractiveInput))
			event.Message = text
			event.AssistantRole = "worker"
			emit(opts.EventSink, event)
		}

		workerTurn, err := promptWorkerWithStreaming(ctx, worker, workerSession.ID, promptText, emitWorkerDelta)
		if err != nil {
			return failRun(round, fmt.Errorf("worker prompt round %d: %w", round, err))
		}
		workerCompleted := newProgressEvent(EventWorkerTurnCompleted, runID, round, "worker", promptPreview(workerTurn.FinalText), runDir, meta.StartedAt, queuedInputCount(opts.InteractiveInput))
		workerCompleted.StopReason = workerTurn.StopReason
		workerCompleted.Message = promptPreview(workerTurn.FinalText)
		workerCompleted.FullMessage = workerTurn.FinalText
		workerCompleted.AssistantRole = "worker"
		emit(opts.EventSink, workerCompleted)
		if err := writeJSONFunc(filepath.Join(roundsDir, fmt.Sprintf("round-%02d-worker-turn.json", round)), workerTurn); err != nil {
			return failRun(round, fmt.Errorf("write worker turn round %d: %w", round, err))
		}

		analyzerRawPath := filepath.Join(roundsDir, fmt.Sprintf("round-%02d-analyzer.stream.ndjson", round))
		analyzerRaw, err := os.Create(analyzerRawPath)
		if err != nil {
			return failRun(round, fmt.Errorf("create analyzer stream round %d: %w", round, err))
		}

		analyzerRunner, err := opts.AnalyzerFactory(analyzerRaw)
		if err != nil {
			analyzerRaw.Close()
			return failRun(round, fmt.Errorf("start analyzer runner round %d: %w", round, err))
		}

		if _, err := analyzerRunner.Initialize(ctx); err != nil {
			analyzerRaw.Close()
			analyzerRunner.Close()
			return failRun(round, fmt.Errorf("initialize analyzer runner round %d: %w", round, err))
		}
		analyzerSession, err := analyzerRunner.NewSession(ctx, acp.NewSessionParams{CWD: opts.CWD})
		if err != nil {
			analyzerRaw.Close()
			analyzerRunner.Close()
			return failRun(round, fmt.Errorf("new analyzer session round %d: %w", round, err))
		}

		if err := acp.ApplySessionSettings(ctx, analyzerRunner, *analyzerSession, opts.AnalyzerSession); err != nil {
			_ = analyzerRunner.CloseSession(context.Background(), analyzerSession.ID)
			analyzerRaw.Close()
			analyzerRunner.Close()
			return failRun(round, fmt.Errorf("configure analyzer session round %d: %w", round, err))
		}

		analyzerInput := analyzer.RoundInput{
			OriginalTask:    opts.Task,
			Round:           round,
			WorkerResponse:  workerTurn.FinalText,
			StopReason:      workerTurn.StopReason,
			CWD:             opts.CWD,
			Language:        opts.Language,
			LastUsage:       workerTurn.Usage,
			ToolCallSummary: summarizeToolCalls(workerTurn.ToolCalls),
		}

		analyzerPrompt := analyzer.BuildPrompt(analyzerInput)
		analyzerStarted := newProgressEvent(EventAnalyzerStarted, runID, round, "analyzer", promptPreview(workerTurn.FinalText), runDir, meta.StartedAt, queuedInputCount(opts.InteractiveInput))
		analyzerStarted.Message = promptPreview(workerTurn.FinalText)
		emit(opts.EventSink, analyzerStarted)
		analyzerTurn, err := analyzerRunner.Prompt(ctx, analyzerSession.ID, []acp.ContentBlock{{Type: "text", Text: analyzerPrompt}})
		_ = analyzerRunner.CloseSession(context.Background(), analyzerSession.ID)
		analyzerRaw.Close()
		analyzerRunner.Close()
		if err != nil {
			return failRun(round, fmt.Errorf("analyzer prompt round %d: %w", round, err))
		}
		analyzerTurnPath := filepath.Join(roundsDir, fmt.Sprintf("round-%02d-analyzer-turn.json", round))
		if err := writeJSONFunc(analyzerTurnPath, analyzerTurn); err != nil {
			return failRun(round, fmt.Errorf("write analyzer turn round %d: %w", round, err))
		}

		decision, recoveredStop, err := resolveAnalyzerDecision(ctx, opts, round, roundsDir, analyzerInput, analyzerTurnPath, analyzerTurn)
		if err != nil {
			return failRun(round, err)
		}
		if err := writeJSONFunc(filepath.Join(roundsDir, fmt.Sprintf("round-%02d-decision.json", round)), decision); err != nil {
			return failRun(round, fmt.Errorf("write analyzer decision round %d: %w", round, err))
		}
		analyzerDecision := newProgressEvent(EventAnalyzerDecision, runID, round, "analyzer", promptPreview(decision.Reason), runDir, meta.StartedAt, queuedInputCount(opts.InteractiveInput))
		analyzerDecision.Decision = decision.Decision
		analyzerDecision.Completed = decision.Completed
		analyzerDecision.Reason = promptPreview(decision.Reason)
		analyzerDecision.NextActionPreview = promptPreview(decision.NextPrompt)
		analyzerDecision.Message = promptPreview(decision.Reason)
		analyzerDecision.FullMessage = analyzerTurn.FinalText
		analyzerDecision.AssistantRole = "analyzer"
		emit(opts.EventSink, analyzerDecision)

		if decision.Decision == analyzer.DecisionStop {
			result := Result{
				ExitCode:  exitCodeFromCompletion(decision.Completed),
				Completed: decision.Completed,
				Summary:   decision.FinalSummary,
				Rounds:    round,
				RunID:     runID,
				RunDir:    runDir,
			}
			termination := "analyzer_stop"
			if recoveredStop {
				termination = "analyzer_invalid_decision"
			}
			result, err = persistResult(result, termination, decision.Decision, nil)
			if err != nil {
				return result, err
			}
			finished := newProgressEvent(EventRunFinished, runID, round, "finished", promptPreview(decision.FinalSummary), result.RunDir, meta.StartedAt, queuedInputCount(opts.InteractiveInput))
			finished.Decision = decision.Decision
			finished.Completed = decision.Completed
			finished.Message = promptPreview(decision.FinalSummary)
			emit(opts.EventSink, finished)
			return result, nil
		}

		if quitRequested(opts.InteractiveInput) {
			result := Result{
				ExitCode:  ExitNeedsHuman,
				Completed: false,
				Summary:   "quit requested; stopped after the current round",
				Rounds:    round,
				RunID:     runID,
				RunDir:    runDir,
			}
			result, err = persistResult(result, "quit_requested", decision.Decision, nil)
			if err != nil {
				return result, err
			}
			finished := newProgressEvent(EventRunFinished, runID, round, "finished", promptPreview(result.Summary), result.RunDir, meta.StartedAt, queuedInputCount(opts.InteractiveInput))
			finished.Decision = decision.Decision
			finished.Completed = false
			finished.Message = result.Summary
			emit(opts.EventSink, finished)
			return result, nil
		}

		if lastContinuePrompt != "" && decision.NextPrompt == lastContinuePrompt {
			result := Result{
				ExitCode:  ExitNeedsHuman,
				Completed: false,
				Summary:   "analyzer repeated the same next_prompt in consecutive rounds",
				Rounds:    round,
				RunID:     runID,
				RunDir:    runDir,
			}
			result, err = persistResult(result, "repeated_next_prompt", decision.Decision, nil)
			if err != nil {
				return result, err
			}
			finished := newProgressEvent(EventRunFinished, runID, round, "finished", promptPreview(result.Summary), result.RunDir, meta.StartedAt, queuedInputCount(opts.InteractiveInput))
			finished.Completed = false
			finished.Message = result.Summary
			emit(opts.EventSink, finished)
			return result, nil
		}

		lastContinuePrompt = decision.NextPrompt
		nextPrompt = decision.NextPrompt

		if round == opts.MaxRounds {
			result := Result{
				ExitCode:  ExitNeedsHuman,
				Completed: false,
				Summary:   fmt.Sprintf("reached max rounds (%d)", opts.MaxRounds),
				Rounds:    round,
				RunID:     runID,
				RunDir:    runDir,
			}
			result, err = persistResult(result, "max_rounds", decision.Decision, nil)
			if err != nil {
				return result, err
			}
			finished := newProgressEvent(EventRunFinished, runID, round, "finished", promptPreview(result.Summary), result.RunDir, meta.StartedAt, queuedInputCount(opts.InteractiveInput))
			finished.Completed = false
			finished.Message = result.Summary
			emit(opts.EventSink, finished)
			return result, nil
		}
	}

	result := Result{
		ExitCode:  ExitNeedsHuman,
		Completed: false,
		Summary:   "stopped without a final analyzer decision",
		RunID:     runID,
		RunDir:    runDir,
	}
	result, err = persistResult(result, "no_final_decision", "", nil)
	if err != nil {
		return result, err
	}
	finished := newProgressEvent(EventRunFinished, runID, 0, "finished", promptPreview(result.Summary), result.RunDir, meta.StartedAt, queuedInputCount(opts.InteractiveInput))
	finished.Completed = false
	finished.Message = result.Summary
	emit(opts.EventSink, finished)
	return result, nil
}

func summarizeToolCalls(toolCalls []acp.ToolCallRecord) []analyzer.ToolCallSummary {
	summary := make([]analyzer.ToolCallSummary, 0, len(toolCalls))
	for _, tool := range toolCalls {
		summary = append(summary, analyzer.ToolCallSummary{
			Title:   tool.Title,
			Status:  tool.Status,
			Details: tool.Details,
		})
	}
	return summary
}

func promptWorkerWithStreaming(
	ctx context.Context,
	worker acp.Runner,
	sessionID string,
	promptText string,
	emitDelta func(string),
) (*acp.TurnResult, error) {
	subscriber, ok := worker.(workerUpdateSubscriber)
	if !ok {
		return worker.Prompt(ctx, sessionID, []acp.ContentBlock{{Type: "text", Text: promptText}})
	}

	cancelSub, updates := subscriber.SubscribeSessionUpdates(sessionID)
	defer cancelSub()

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		relayWorkerMessageDeltas(stop, updates, emitDelta)
	}()

	turn, err := worker.Prompt(ctx, sessionID, []acp.ContentBlock{{Type: "text", Text: promptText}})
	close(stop)
	<-done
	return turn, err
}

func relayWorkerMessageDeltas(stop <-chan struct{}, updates <-chan acp.SessionUpdate, emit func(string)) {
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	var timerC <-chan time.Time
	var pending strings.Builder

	stopTimer := func() {
		if timerC == nil {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timerC = nil
	}

	flush := func() {
		text := strings.TrimSuffix(pending.String(), "\r")
		if strings.TrimSpace(text) != "" {
			emit(text)
		}
		pending.Reset()
		stopTimer()
	}

	schedule := func() {
		if pending.Len() == 0 {
			stopTimer()
			return
		}
		stopTimer()
		timer.Reset(workerMessageQuietPeriod)
		timerC = timer.C
	}

	handleUpdate := func(update acp.SessionUpdate) {
		chunk, ok := acp.ExtractTextChunk(update.Payload)
		if !ok {
			return
		}
		pending.WriteString(chunk)
		for {
			current := pending.String()
			idx := strings.IndexByte(current, '\n')
			if idx < 0 {
				schedule()
				return
			}

			line := strings.TrimSuffix(current[:idx], "\r")
			if strings.TrimSpace(line) != "" {
				emit(line)
			}
			pending.Reset()
			pending.WriteString(current[idx+1:])
		}
	}

	for {
		select {
		case <-stop:
			for {
				select {
				case update := <-updates:
					handleUpdate(update)
				default:
					flush()
					return
				}
			}
		case update := <-updates:
			handleUpdate(update)
		case <-timerC:
			flush()
		}
	}
}

func resolveAnalyzerDecision(ctx context.Context, opts Options, round int, roundsDir string, input analyzer.RoundInput, analyzerTurnPath string, analyzerTurn *acp.TurnResult) (analyzer.Decision, bool, error) {
	decision, err := analyzer.ParseDecision(analyzerTurn.FinalText)
	if err == nil {
		return decision, false, nil
	}

	retryTurnPath := filepath.Join(roundsDir, fmt.Sprintf("round-%02d-analyzer-retry-turn.json", round))
	retryRawPath := filepath.Join(roundsDir, fmt.Sprintf("round-%02d-analyzer-retry.stream.ndjson", round))
	retryPrompt := analyzer.BuildRetryPrompt(analyzer.RetryInput{
		OriginalTask:   input.OriginalTask,
		Round:          input.Round,
		ParseError:     err.Error(),
		PreviousOutput: analyzerTurn.FinalText,
	})

	retryTurn, retryErr := runAnalyzerTurn(ctx, opts, retryRawPath, retryPrompt)
	if retryErr != nil {
		return buildAnalyzerRecoveryStopDecision(analyzerTurnPath, "", analyzerTurn.FinalText, err, "", retryErr), true, nil
	}
	if err := writeJSONFunc(retryTurnPath, retryTurn); err != nil {
		return analyzer.Decision{}, false, fmt.Errorf("write analyzer retry turn round %d: %w", round, err)
	}

	retryDecision, retryParseErr := analyzer.ParseDecision(retryTurn.FinalText)
	if retryParseErr == nil {
		return retryDecision, false, nil
	}

	return buildAnalyzerRecoveryStopDecision(analyzerTurnPath, retryTurnPath, analyzerTurn.FinalText, err, retryTurn.FinalText, retryParseErr), true, nil
}

func runAnalyzerTurn(ctx context.Context, opts Options, rawPath, prompt string) (*acp.TurnResult, error) {
	raw, err := os.Create(rawPath)
	if err != nil {
		return nil, fmt.Errorf("create analyzer stream: %w", err)
	}
	defer raw.Close()

	runner, err := opts.AnalyzerFactory(raw)
	if err != nil {
		return nil, fmt.Errorf("start analyzer runner: %w", err)
	}
	defer runner.Close()

	if _, err := runner.Initialize(ctx); err != nil {
		return nil, fmt.Errorf("initialize analyzer runner: %w", err)
	}

	session, err := runner.NewSession(ctx, acp.NewSessionParams{CWD: opts.CWD})
	if err != nil {
		return nil, fmt.Errorf("new analyzer session: %w", err)
	}
	defer runner.CloseSession(context.Background(), session.ID)

	if err := acp.ApplySessionSettings(ctx, runner, *session, opts.AnalyzerSession); err != nil {
		return nil, fmt.Errorf("configure analyzer session: %w", err)
	}

	turn, err := runner.Prompt(ctx, session.ID, []acp.ContentBlock{{Type: "text", Text: prompt}})
	if err != nil {
		return nil, fmt.Errorf("analyzer prompt: %w", err)
	}

	return turn, nil
}

func buildAnalyzerRecoveryStopDecision(initialPath, retryPath, initialOutput string, initialErr error, retryOutput string, retryErr error) analyzer.Decision {
	reason := "analyzer returned invalid decision after retry"
	summary := fmt.Sprintf("analyzer returned invalid decision and the run was stopped for human review; original output: %s", initialPath)
	if retryPath != "" {
		summary += fmt.Sprintf("; retry output: %s", retryPath)
	}
	if initialErr != nil {
		summary += fmt.Sprintf("; initial parse error: %s", initialErr)
	}
	if retryErr != nil {
		summary += fmt.Sprintf("; retry failure: %s", retryErr)
	}
	if latest := promptPreview(retryOutput); latest != "" {
		summary += fmt.Sprintf("; latest analyzer output: %s", latest)
	} else if original := promptPreview(initialOutput); original != "" {
		summary += fmt.Sprintf("; original analyzer output: %s", original)
	}

	return analyzer.Decision{
		Decision:     analyzer.DecisionStop,
		Completed:    false,
		Reason:       reason,
		NextPrompt:   "",
		FinalSummary: summary,
	}
}

func writePersistedRunResult(path, runID, runDir string, result Result, termination, decision string, runErr error) (Result, error) {
	if result.RunID == "" {
		result.RunID = runID
	}
	if result.RunDir == "" {
		result.RunDir = runDir
	}

	record := persistedRunResult{
		ExitCode:          result.ExitCode,
		Completed:         result.Completed,
		Summary:           result.Summary,
		Rounds:            result.Rounds,
		RunID:             result.RunID,
		RunDir:            result.RunDir,
		Decision:          decision,
		TerminationReason: termination,
	}
	if runErr != nil {
		record.Error = runErr.Error()
	}

	if err := writeJSONFunc(path, record); err != nil {
		return result, fmt.Errorf("write final result: %w", err)
	}
	return result, nil
}

func exitCodeFromCompletion(completed bool) ExitCode {
	if completed {
		return ExitCompleted
	}
	return ExitNeedsHuman
}

func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o644)
}

func newRunID() (string, error) {
	var raw [4]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s-%s", time.Now().UTC().Format("20060102T150405Z"), hex.EncodeToString(raw[:])), nil
}

func newBootstrapRunID() string {
	return fmt.Sprintf("bootstrap-%d", time.Now().UTC().UnixNano())
}

func uniquePaths(paths ...string) []string {
	var unique []string
	seen := make(map[string]struct{}, len(paths))
	for _, path := range paths {
		if path == "" {
			continue
		}
		if _, ok := seen[path]; ok {
			continue
		}
		seen[path] = struct{}{}
		unique = append(unique, path)
	}
	return unique
}

func joinIfBase(base string, elems ...string) string {
	if base == "" {
		return ""
	}
	parts := append([]string{base}, elems...)
	return filepath.Join(parts...)
}

func emit(sink func(Event), event Event) {
	if sink != nil {
		sink(event)
	}
}

func newProgressEvent(kind EventKind, runID string, round int, phase, preview, stateDir string, startedAt time.Time, queuedInputCount int) Event {
	return Event{
		Kind:             kind,
		RunID:            runID,
		Round:            round,
		Phase:            phase,
		Preview:          preview,
		StateDir:         stateDir,
		Elapsed:          elapsedSince(startedAt),
		QueuedInputCount: queuedInputCount,
	}
}

func elapsedSince(startedAt time.Time) time.Duration {
	if startedAt.IsZero() {
		return 0
	}
	return time.Since(startedAt)
}

type queueAwareInput interface {
	QueuedCount() int
}

type quitSignalInput interface {
	QuitRequested() bool
}

func queuedInputCount(input InteractiveInput) int {
	if input == nil {
		return 0
	}
	if aware, ok := input.(queueAwareInput); ok {
		return aware.QueuedCount()
	}
	return 0
}

func quitRequested(input InteractiveInput) bool {
	if input == nil {
		return false
	}
	if aware, ok := input.(quitSignalInput); ok {
		return aware.QuitRequested()
	}
	return false
}

func mergePromptWithUserMessages(prompt string, messages []string) string {
	if len(messages) == 0 {
		return prompt
	}
	merged := prompt + "\n\n[User supplemental messages for the main agent]\n"
	for _, message := range messages {
		merged += "- " + message + "\n"
	}
	return merged
}

func promptPreview(text string) string {
	const max = 160

	singleLine := strings.Join(strings.Fields(strings.ReplaceAll(text, "\u00a0", " ")), " ")
	runes := []rune(singleLine)
	if len(runes) <= max {
		return singleLine
	}
	return string(runes[:max-3]) + "..."
}
