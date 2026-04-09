package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/robinfai/codex-task-pusher/internal/acp"
	"github.com/robinfai/codex-task-pusher/internal/analyzer"
)

type savedRunResult struct {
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

type fakeRunnerFactory struct {
	runners []*fakeRunner
	index   int
}

func (f *fakeRunnerFactory) New(raw io.Writer) (acp.Runner, error) {
	if f.index >= len(f.runners) {
		return nil, fmt.Errorf("no fake runner left at index %d", f.index)
	}

	runner := f.runners[f.index]
	f.index++
	runner.raw = raw
	return runner, nil
}

type fakeRunner struct {
	session     acp.SessionInfo
	turns       []acp.TurnResult
	prompts     []string
	configCalls []string
	modeCalls   []string
	raw         io.Writer
	promptErr   error

	streamedUpdates []scriptedSessionUpdate

	subMu     sync.Mutex
	nextSubID int
	subs      map[int]chan acp.SessionUpdate
}

type scriptedSessionUpdate struct {
	After  time.Duration
	Update acp.SessionUpdate
}

type scriptedInput struct {
	batches [][]string
	index   int
}

func (s *scriptedInput) PendingMessages() []string {
	if s.index >= len(s.batches) {
		return nil
	}
	out := append([]string(nil), s.batches[s.index]...)
	s.index++
	return out
}

type quitAwareInput struct {
	batches       [][]string
	index         int
	quitRequested bool
}

func (q *quitAwareInput) PendingMessages() []string {
	if q.index >= len(q.batches) {
		return nil
	}
	out := append([]string(nil), q.batches[q.index]...)
	q.index++
	return out
}

func (q *quitAwareInput) QuitRequested() bool {
	return q.quitRequested
}

func (q *quitAwareInput) QueuedCount() int {
	if q.index >= len(q.batches) {
		return 0
	}
	return len(q.batches[q.index])
}

func (f *fakeRunner) Initialize(ctx context.Context) (*acp.InitializeResult, error) {
	return &acp.InitializeResult{}, nil
}

func (f *fakeRunner) NewSession(ctx context.Context, req acp.NewSessionParams) (*acp.SessionInfo, error) {
	if f.raw != nil {
		_, _ = io.WriteString(f.raw, `{"method":"session/new"}`+"\n")
	}
	return &f.session, nil
}

func (f *fakeRunner) SetConfigOption(ctx context.Context, sessionID, configID, value string) error {
	f.configCalls = append(f.configCalls, configID+"="+value)
	return nil
}

func (f *fakeRunner) SetMode(ctx context.Context, sessionID, mode string) error {
	f.modeCalls = append(f.modeCalls, mode)
	return nil
}

func (f *fakeRunner) Prompt(ctx context.Context, sessionID string, prompt []acp.ContentBlock) (*acp.TurnResult, error) {
	if len(prompt) != 1 {
		return nil, fmt.Errorf("prompt blocks = %d, want 1", len(prompt))
	}

	f.prompts = append(f.prompts, prompt[0].Text)
	if f.raw != nil {
		_, _ = io.WriteString(f.raw, `{"method":"session/prompt"}`+"\n")
	}

	for _, scripted := range f.streamedUpdates {
		if scripted.After > 0 {
			time.Sleep(scripted.After)
		}
		f.publishStreamUpdate(scripted.Update)
	}

	if f.promptErr != nil {
		return nil, f.promptErr
	}

	if len(f.turns) == 0 {
		return nil, fmt.Errorf("no prompt result scripted")
	}

	turn := f.turns[0]
	f.turns = f.turns[1:]
	return &turn, nil
}

func (f *fakeRunner) CloseSession(ctx context.Context, sessionID string) error {
	return nil
}

func (f *fakeRunner) Close() error {
	return nil
}

func (f *fakeRunner) SubscribeSessionUpdates(sessionID string) (func(), <-chan acp.SessionUpdate) {
	f.subMu.Lock()
	defer f.subMu.Unlock()

	f.nextSubID++
	id := f.nextSubID
	ch := make(chan acp.SessionUpdate, len(f.streamedUpdates)+1)
	if f.subs == nil {
		f.subs = make(map[int]chan acp.SessionUpdate)
	}
	f.subs[id] = ch
	return func() {
		f.subMu.Lock()
		delete(f.subs, id)
		f.subMu.Unlock()
	}, ch
}

func (f *fakeRunner) publishStreamUpdate(update acp.SessionUpdate) {
	f.subMu.Lock()
	targets := make([]chan acp.SessionUpdate, 0, len(f.subs))
	for _, ch := range f.subs {
		targets = append(targets, ch)
	}
	f.subMu.Unlock()

	for _, ch := range targets {
		ch <- update
	}
}

func textChunkUpdate(sessionID, text string) acp.SessionUpdate {
	return acp.SessionUpdate{
		SessionID: sessionID,
		Payload: acp.SessionUpdatePayload{
			Name:    "agent_message_chunk",
			Content: json.RawMessage(fmt.Sprintf(`{"type":"text","text":%q}`, text)),
		},
	}
}

func TestRunContinuesUntilAnalyzerStopsCompleted(t *testing.T) {
	t.Parallel()

	stateDir := t.TempDir()

	workerFactory := &fakeRunnerFactory{
		runners: []*fakeRunner{
			{
				session: acp.SessionInfo{ID: "worker", ConfigOptions: []acp.ConfigOption{{ID: "mode"}}},
				turns: []acp.TurnResult{
					{SessionID: "worker", FinalText: "Still working on ACP transport.", StopReason: "end_turn"},
					{SessionID: "worker", FinalText: "Wired the run command, need final polish.", StopReason: "end_turn"},
					{SessionID: "worker", FinalText: "All done.", StopReason: "end_turn"},
				},
			},
		},
	}

	analyzerFactory := &fakeRunnerFactory{
		runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "analyzer-1", ConfigOptions: []acp.ConfigOption{{ID: "mode"}}}, turns: []acp.TurnResult{{FinalText: `{"decision":"continue","completed":false,"reason":"Need the next implementation slice.","next_prompt":"Implement the run command wiring.","final_summary":""}`, StopReason: "end_turn"}}},
			{session: acp.SessionInfo{ID: "analyzer-2", ConfigOptions: []acp.ConfigOption{{ID: "mode"}}}, turns: []acp.TurnResult{{FinalText: `{"decision":"continue","completed":false,"reason":"One more polish step remains.","next_prompt":"Finish state persistence and exit codes.","final_summary":""}`, StopReason: "end_turn"}}},
			{session: acp.SessionInfo{ID: "analyzer-3", ConfigOptions: []acp.ConfigOption{{ID: "mode"}}}, turns: []acp.TurnResult{{FinalText: `{"decision":"stop","completed":true,"reason":"The task is complete.","next_prompt":"","final_summary":"CLI, ACP orchestration, and persistence are implemented."}`, StopReason: "end_turn"}}},
		},
	}

	result, err := Run(context.Background(), Options{
		CWD:             "/tmp/project",
		Task:            "Build the task pusher.",
		MaxRounds:       5,
		StateDir:        stateDir,
		WorkerSession:   acp.SessionSettings{Mode: "auto"},
		AnalyzerSession: acp.SessionSettings{Mode: "read-only"},
		WorkerFactory:   workerFactory.New,
		AnalyzerFactory: analyzerFactory.New,
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	if result.ExitCode != ExitCompleted {
		t.Fatalf("exit code = %d, want %d", result.ExitCode, ExitCompleted)
	}

	if result.Rounds != 3 {
		t.Fatalf("rounds = %d, want 3", result.Rounds)
	}

	if got, want := workerFactory.runners[0].prompts, []string{
		"Build the task pusher.",
		"Implement the run command wiring.",
		"Finish state persistence and exit codes.",
	}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("worker prompts = %v, want %v", got, want)
	}

	decisionFile := filepath.Join(result.RunDir, "rounds", "round-03-decision.json")
	raw, err := os.ReadFile(decisionFile)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", decisionFile, err)
	}

	var decision struct {
		Completed bool `json:"completed"`
	}
	if err := json.Unmarshal(raw, &decision); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if !decision.Completed {
		t.Fatalf("decision completed = false, want true")
	}

	saved := loadSavedRunResult(t, result.RunDir)
	assertSavedRunResult(t, saved, result, "analyzer_stop", analyzer.DecisionStop, "")
}

func TestRunEmitsWorkerStreamingDeltaEvents(t *testing.T) {
	t.Parallel()

	originalQuietPeriod := workerMessageQuietPeriod
	workerMessageQuietPeriod = 10 * time.Millisecond
	t.Cleanup(func() {
		workerMessageQuietPeriod = originalQuietPeriod
	})

	var events []Event
	worker := &fakeRunner{
		session: acp.SessionInfo{ID: "worker"},
		streamedUpdates: []scriptedSessionUpdate{
			{Update: textChunkUpdate("worker", "Inspecting orchestrator event flow\n")},
			{After: 20 * time.Millisecond, Update: textChunkUpdate("worker", "Wiring quiet-window flush")},
		},
		turns: []acp.TurnResult{
			{SessionID: "worker", FinalText: "Inspecting orchestrator event flow\nWiring quiet-window flush", StopReason: "end_turn"},
		},
	}

	_, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		MaxRounds: 1,
		StateDir:  t.TempDir(),
		EventSink: func(event Event) {
			events = append(events, event)
		},
		WorkerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{worker}}).New,
		AnalyzerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "analyzer"}, turns: []acp.TurnResult{{FinalText: `{"decision":"stop","completed":true,"reason":"Done.","next_prompt":"","final_summary":"Finished."}`, StopReason: "end_turn"}}},
		}}).New,
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	var got []EventKind
	for _, event := range events {
		got = append(got, event.Kind)
	}
	want := []EventKind{
		EventRunStarted,
		EventRoundStarted,
		EventWorkerStarted,
		EventWorkerMessageDelta,
		EventWorkerMessageDelta,
		EventWorkerTurnCompleted,
		EventAnalyzerStarted,
		EventAnalyzerDecision,
		EventRunFinished,
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("event order = %v, want %v", got, want)
	}

	var deltas []Event
	for _, event := range events {
		if event.Kind == EventWorkerMessageDelta {
			deltas = append(deltas, event)
		}
	}
	if len(deltas) != 2 {
		t.Fatalf("delta count = %d, want 2", len(deltas))
	}
	if deltas[0].Message != "Inspecting orchestrator event flow" {
		t.Fatalf("first delta = %q", deltas[0].Message)
	}
	if deltas[1].Message != "Wiring quiet-window flush" {
		t.Fatalf("second delta = %q", deltas[1].Message)
	}

	workerCompleted := findEvent(t, events, EventWorkerTurnCompleted)
	if workerCompleted.FullMessage != "Inspecting orchestrator event flow\nWiring quiet-window flush" {
		t.Fatalf("worker full message = %q", workerCompleted.FullMessage)
	}
}

func TestRunFlushesWorkerStreamingBufferOnPromptError(t *testing.T) {
	t.Parallel()

	originalQuietPeriod := workerMessageQuietPeriod
	workerMessageQuietPeriod = time.Hour
	t.Cleanup(func() {
		workerMessageQuietPeriod = originalQuietPeriod
	})

	var events []Event
	_, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		MaxRounds: 1,
		StateDir:  t.TempDir(),
		EventSink: func(event Event) {
			events = append(events, event)
		},
		WorkerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{
				session: acp.SessionInfo{ID: "worker"},
				streamedUpdates: []scriptedSessionUpdate{
					{Update: textChunkUpdate("worker", "partial worker line")},
				},
				promptErr: fmt.Errorf("prompt failed"),
			},
		}}).New,
		AnalyzerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "analyzer"}},
		}}).New,
	})
	if err == nil {
		t.Fatal("Run succeeded, want error")
	}

	var delta Event
	for _, event := range events {
		if event.Kind == EventWorkerMessageDelta {
			delta = event
		}
	}
	if delta.Message != "partial worker line" {
		t.Fatalf("delta message = %q, want flushed partial worker line", delta.Message)
	}
}

func TestRunStopsIncompleteWhenAnalyzerSaysStop(t *testing.T) {
	t.Parallel()

	result, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		MaxRounds: 3,
		StateDir:  t.TempDir(),
		WorkerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "worker"}, turns: []acp.TurnResult{{FinalText: "Blocked on auth.", StopReason: "end_turn"}}},
		}}).New,
		AnalyzerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "analyzer"}, turns: []acp.TurnResult{{FinalText: `{"decision":"stop","completed":false,"reason":"Needs human help.","next_prompt":"","final_summary":"Codex needs manual intervention."}`, StopReason: "end_turn"}}},
		}}).New,
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	if result.ExitCode != ExitNeedsHuman {
		t.Fatalf("exit code = %d, want %d", result.ExitCode, ExitNeedsHuman)
	}

	saved := loadSavedRunResult(t, result.RunDir)
	assertSavedRunResult(t, saved, result, "analyzer_stop", analyzer.DecisionStop, "")
}

func TestRunRetriesInvalidAnalyzerDecisionOnce(t *testing.T) {
	t.Parallel()

	stateDir := t.TempDir()
	analyzerFactory := &fakeRunnerFactory{runners: []*fakeRunner{
		{session: acp.SessionInfo{ID: "analyzer-1"}, turns: []acp.TurnResult{{FinalText: `not-json`, StopReason: "end_turn"}}},
		{session: acp.SessionInfo{ID: "analyzer-2"}, turns: []acp.TurnResult{{FinalText: `{"decision":"stop","completed":false,"reason":"retry succeeded","next_prompt":"","final_summary":"Stopped after analyzer retry."}`, StopReason: "end_turn"}}},
	}}

	result, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		MaxRounds: 3,
		StateDir:  stateDir,
		WorkerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "worker"}, turns: []acp.TurnResult{{FinalText: "Started work.", StopReason: "end_turn"}}},
		}}).New,
		AnalyzerFactory: analyzerFactory.New,
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	if result.ExitCode != ExitNeedsHuman {
		t.Fatalf("exit code = %d, want %d", result.ExitCode, ExitNeedsHuman)
	}
	if result.Summary != "Stopped after analyzer retry." {
		t.Fatalf("summary = %q", result.Summary)
	}

	raw, err := os.ReadFile(filepath.Join(result.RunDir, "rounds", "round-01-analyzer-turn.json"))
	if err != nil {
		t.Fatalf("ReadFile(analyzer turn): %v", err)
	}
	if !strings.Contains(string(raw), "not-json") {
		t.Fatalf("original analyzer output missing from saved turn: %s", raw)
	}

	retryRaw, err := os.ReadFile(filepath.Join(result.RunDir, "rounds", "round-01-analyzer-retry-turn.json"))
	if err != nil {
		t.Fatalf("ReadFile(analyzer retry turn): %v", err)
	}
	if !strings.Contains(string(retryRaw), "Stopped after analyzer retry.") {
		t.Fatalf("retry analyzer output missing from saved retry turn: %s", retryRaw)
	}

	if len(analyzerFactory.runners[1].prompts) != 1 {
		t.Fatalf("retry prompt count = %d, want 1", len(analyzerFactory.runners[1].prompts))
	}
	retryPrompt := analyzerFactory.runners[1].prompts[0]
	for _, want := range []string{"could not be parsed", "not-json"} {
		if !strings.Contains(retryPrompt, want) {
			t.Fatalf("retry prompt missing %q\n%s", want, retryPrompt)
		}
	}

	saved := loadSavedRunResult(t, result.RunDir)
	assertSavedRunResult(t, saved, result, "analyzer_stop", analyzer.DecisionStop, "")
}

func TestRunStopsGracefullyWhenAnalyzerRetryIsStillInvalid(t *testing.T) {
	t.Parallel()

	stateDir := t.TempDir()

	result, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		MaxRounds: 3,
		StateDir:  stateDir,
		WorkerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "worker"}, turns: []acp.TurnResult{{FinalText: "Started work.", StopReason: "end_turn"}}},
		}}).New,
		AnalyzerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "analyzer-1"}, turns: []acp.TurnResult{{FinalText: `not-json`, StopReason: "end_turn"}}},
			{session: acp.SessionInfo{ID: "analyzer-2"}, turns: []acp.TurnResult{{FinalText: `{"decision":"continue","completed":false,"reason":"","next_prompt":"","final_summary":""}`, StopReason: "end_turn"}}},
		}}).New,
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	if result.ExitCode != ExitNeedsHuman {
		t.Fatalf("exit code = %d, want %d", result.ExitCode, ExitNeedsHuman)
	}
	if result.Completed {
		t.Fatal("completed = true, want false")
	}
	for _, want := range []string{"analyzer returned invalid decision", "round-01-analyzer-turn.json", "round-01-analyzer-retry-turn.json"} {
		if !strings.Contains(result.Summary, want) {
			t.Fatalf("summary = %q, want mention of %q", result.Summary, want)
		}
	}

	decisionRaw, err := os.ReadFile(filepath.Join(result.RunDir, "rounds", "round-01-decision.json"))
	if err != nil {
		t.Fatalf("ReadFile(decision): %v", err)
	}
	if !strings.Contains(string(decisionRaw), `"decision": "stop"`) {
		t.Fatalf("decision file = %s, want synthesized stop decision", decisionRaw)
	}

	saved := loadSavedRunResult(t, result.RunDir)
	assertSavedRunResult(t, saved, result, "analyzer_invalid_decision", analyzer.DecisionStop, "")
}

func TestRunStopsAtMaxRounds(t *testing.T) {
	t.Parallel()

	result, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		MaxRounds: 2,
		StateDir:  t.TempDir(),
		WorkerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "worker"}, turns: []acp.TurnResult{
				{FinalText: "Round one.", StopReason: "end_turn"},
				{FinalText: "Round two.", StopReason: "end_turn"},
			}},
		}}).New,
		AnalyzerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "analyzer-1"}, turns: []acp.TurnResult{{FinalText: `{"decision":"continue","completed":false,"reason":"Keep going.","next_prompt":"Continue.","final_summary":""}`, StopReason: "end_turn"}}},
			{session: acp.SessionInfo{ID: "analyzer-2"}, turns: []acp.TurnResult{{FinalText: `{"decision":"continue","completed":false,"reason":"Still not done.","next_prompt":"Continue again.","final_summary":""}`, StopReason: "end_turn"}}},
		}}).New,
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	if result.ExitCode != ExitNeedsHuman {
		t.Fatalf("exit code = %d, want %d", result.ExitCode, ExitNeedsHuman)
	}

	saved := loadSavedRunResult(t, result.RunDir)
	assertSavedRunResult(t, saved, result, "max_rounds", analyzer.DecisionContinue, "")
}

func TestRunStopsOnRepeatedNextPrompt(t *testing.T) {
	t.Parallel()

	workerFactory := &fakeRunnerFactory{runners: []*fakeRunner{
		{session: acp.SessionInfo{ID: "worker"}, turns: []acp.TurnResult{
			{FinalText: "Round one.", StopReason: "end_turn"},
			{FinalText: "Round two.", StopReason: "end_turn"},
		}},
	}}

	result, err := Run(context.Background(), Options{
		CWD:           "/tmp/project",
		Task:          "Build the task pusher.",
		MaxRounds:     5,
		StateDir:      t.TempDir(),
		WorkerFactory: workerFactory.New,
		AnalyzerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "analyzer-1"}, turns: []acp.TurnResult{{FinalText: `{"decision":"continue","completed":false,"reason":"Retry the same direction.","next_prompt":"Keep pushing the same task.","final_summary":""}`, StopReason: "end_turn"}}},
			{session: acp.SessionInfo{ID: "analyzer-2"}, turns: []acp.TurnResult{{FinalText: `{"decision":"continue","completed":false,"reason":"It is looping.","next_prompt":"Keep pushing the same task.","final_summary":""}`, StopReason: "end_turn"}}},
		}}).New,
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	if result.ExitCode != ExitNeedsHuman {
		t.Fatalf("exit code = %d, want %d", result.ExitCode, ExitNeedsHuman)
	}

	if len(workerFactory.runners[0].prompts) != 2 {
		t.Fatalf("worker prompts = %d, want 2", len(workerFactory.runners[0].prompts))
	}

	saved := loadSavedRunResult(t, result.RunDir)
	assertSavedRunResult(t, saved, result, "repeated_next_prompt", analyzer.DecisionContinue, "")
}

func TestRunIncludesQueuedUserMessagesInNextWorkerPrompt(t *testing.T) {
	t.Parallel()

	workerFactory := &fakeRunnerFactory{runners: []*fakeRunner{
		{session: acp.SessionInfo{ID: "worker"}, turns: []acp.TurnResult{
			{FinalText: "Round one.", StopReason: "end_turn"},
			{FinalText: "Round two.", StopReason: "end_turn"},
		}},
	}}

	result, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		MaxRounds: 3,
		StateDir:  t.TempDir(),
		InteractiveInput: &scriptedInput{
			batches: [][]string{
				nil,
				{"请主agent优先检查 TAPD 父子单据关系"},
			},
		},
		WorkerFactory: workerFactory.New,
		AnalyzerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "analyzer-1"}, turns: []acp.TurnResult{{FinalText: `{"decision":"continue","completed":false,"reason":"Need another pass.","next_prompt":"Continue the implementation.","final_summary":""}`, StopReason: "end_turn"}}},
			{session: acp.SessionInfo{ID: "analyzer-2"}, turns: []acp.TurnResult{{FinalText: `{"decision":"stop","completed":true,"reason":"Done.","next_prompt":"","final_summary":"Finished."}`, StopReason: "end_turn"}}},
		}}).New,
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	if result.ExitCode != ExitCompleted {
		t.Fatalf("exit code = %d, want %d", result.ExitCode, ExitCompleted)
	}

	if len(workerFactory.runners[0].prompts) != 2 {
		t.Fatalf("worker prompts = %d, want 2", len(workerFactory.runners[0].prompts))
	}

	secondPrompt := workerFactory.runners[0].prompts[1]
	if want := "请主agent优先检查 TAPD 父子单据关系"; !contains(secondPrompt, want) {
		t.Fatalf("second prompt missing queued user message %q\n%s", want, secondPrompt)
	}
	if want := "Continue the implementation."; !contains(secondPrompt, want) {
		t.Fatalf("second prompt missing analyzer continuation %q\n%s", want, secondPrompt)
	}
}

func TestRunReportsProgressEvents(t *testing.T) {
	t.Parallel()

	var events []Event
	result, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		MaxRounds: 2,
		StateDir:  t.TempDir(),
		EventSink: func(event Event) {
			events = append(events, event)
		},
		WorkerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "worker"}, turns: []acp.TurnResult{{FinalText: "Done", StopReason: "end_turn"}}},
		}}).New,
		AnalyzerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "analyzer"}, turns: []acp.TurnResult{{FinalText: `{"decision":"stop","completed":true,"reason":"Done.","next_prompt":"","final_summary":"Finished."}`, StopReason: "end_turn"}}},
		}}).New,
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if result.ExitCode != ExitCompleted {
		t.Fatalf("exit code = %d, want %d", result.ExitCode, ExitCompleted)
	}

	var kinds []EventKind
	for _, event := range events {
		kinds = append(kinds, event.Kind)
	}

	if got, want := kinds, []EventKind{
		EventRunStarted,
		EventRoundStarted,
		EventWorkerStarted,
		EventWorkerTurnCompleted,
		EventAnalyzerStarted,
		EventAnalyzerDecision,
		EventRunFinished,
	}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("event order = %v, want %v", got, want)
	}
}

func TestRunIncludesAssistantMessagesInProgressEvents(t *testing.T) {
	t.Parallel()

	workerMessage := "Implemented the worker output.\nStill polishing the analyzer path."
	analyzerMessage := `{"decision":"continue","completed":false,"reason":"Need one more pass.","next_prompt":"Polish the live renderer.","final_summary":""}`

	var events []Event
	_, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		Language:  "en",
		MaxRounds: 1,
		StateDir:  t.TempDir(),
		EventSink: func(event Event) {
			events = append(events, event)
		},
		WorkerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{
				session: acp.SessionInfo{ID: "worker"},
				turns:   []acp.TurnResult{{FinalText: workerMessage, StopReason: "end_turn"}},
			},
		}}).New,
		AnalyzerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{
				session: acp.SessionInfo{ID: "analyzer"},
				turns:   []acp.TurnResult{{FinalText: analyzerMessage, StopReason: "end_turn"}},
			},
		}}).New,
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	workerCompleted := findEvent(t, events, EventWorkerTurnCompleted)
	if workerCompleted.AssistantRole != "worker" {
		t.Fatalf("worker assistant role = %q, want worker", workerCompleted.AssistantRole)
	}
	if workerCompleted.FullMessage != workerMessage {
		t.Fatalf("worker full message = %q, want %q", workerCompleted.FullMessage, workerMessage)
	}

	analyzerDecision := findEvent(t, events, EventAnalyzerDecision)
	if analyzerDecision.AssistantRole != "analyzer" {
		t.Fatalf("analyzer assistant role = %q, want analyzer", analyzerDecision.AssistantRole)
	}
	if analyzerDecision.FullMessage != analyzerMessage {
		t.Fatalf("analyzer full message = %q, want %q", analyzerDecision.FullMessage, analyzerMessage)
	}
	if analyzerDecision.Decision != analyzer.DecisionContinue {
		t.Fatalf("analyzer decision = %q, want %q", analyzerDecision.Decision, analyzer.DecisionContinue)
	}
	if analyzerDecision.NextActionPreview != "Polish the live renderer." {
		t.Fatalf("analyzer next action = %q", analyzerDecision.NextActionPreview)
	}
}

func TestRunPopulatesStructuredProgressEventFields(t *testing.T) {
	t.Parallel()

	var events []Event
	result, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		Language:  "en",
		MaxRounds: 1,
		StateDir:  t.TempDir(),
		EventSink: func(event Event) {
			events = append(events, event)
		},
		WorkerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{
				session: acp.SessionInfo{ID: "worker"},
				turns:   []acp.TurnResult{{FinalText: "Done", StopReason: "end_turn"}},
			},
		}}).New,
		AnalyzerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{
				session: acp.SessionInfo{ID: "analyzer"},
				turns:   []acp.TurnResult{{FinalText: `{"decision":"stop","completed":true,"reason":"Done.","next_prompt":"","final_summary":"Finished."}`, StopReason: "end_turn"}},
			},
		}}).New,
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	runStarted := findEvent(t, events, EventRunStarted)
	if runStarted.StateDir != result.RunDir {
		t.Fatalf("run_started state_dir = %q, want %q", runStarted.StateDir, result.RunDir)
	}
	if runStarted.Phase != "starting" {
		t.Fatalf("run_started phase = %q, want starting", runStarted.Phase)
	}
	if runStarted.Preview != "Build the task pusher." {
		t.Fatalf("run_started preview = %q", runStarted.Preview)
	}

	workerStarted := findEvent(t, events, EventWorkerStarted)
	if workerStarted.Phase != "worker" {
		t.Fatalf("worker_started phase = %q, want worker", workerStarted.Phase)
	}
	if workerStarted.Preview != "Build the task pusher." {
		t.Fatalf("worker_started preview = %q", workerStarted.Preview)
	}
	if workerStarted.StateDir != result.RunDir {
		t.Fatalf("worker_started state_dir = %q, want %q", workerStarted.StateDir, result.RunDir)
	}

	analyzerStarted := findEvent(t, events, EventAnalyzerStarted)
	if analyzerStarted.Phase != "analyzer" {
		t.Fatalf("analyzer_started phase = %q, want analyzer", analyzerStarted.Phase)
	}
	if analyzerStarted.Preview != "Done" {
		t.Fatalf("analyzer_started preview = %q, want Done", analyzerStarted.Preview)
	}

	decision := findEvent(t, events, EventAnalyzerDecision)
	if decision.Reason != "Done." {
		t.Fatalf("analyzer_decision reason = %q, want Done.", decision.Reason)
	}
	if decision.NextActionPreview != "" {
		t.Fatalf("analyzer_decision next_action_preview = %q, want empty", decision.NextActionPreview)
	}
	if decision.Phase != "analyzer" {
		t.Fatalf("analyzer_decision phase = %q, want analyzer", decision.Phase)
	}
	if decision.StateDir != result.RunDir {
		t.Fatalf("analyzer_decision state_dir = %q, want %q", decision.StateDir, result.RunDir)
	}

	finished := findEvent(t, events, EventRunFinished)
	if !finished.Completed {
		t.Fatal("run_finished completed = false, want true")
	}
	if finished.Phase != "finished" {
		t.Fatalf("run_finished phase = %q, want finished", finished.Phase)
	}
	if finished.StateDir != result.RunDir {
		t.Fatalf("run_finished state_dir = %q, want %q", finished.StateDir, result.RunDir)
	}
}

func findEvent(t *testing.T, events []Event, kind EventKind) Event {
	t.Helper()

	for _, event := range events {
		if event.Kind == kind {
			return event
		}
	}

	t.Fatalf("missing event kind %q in %#v", kind, events)
	return Event{}
}

func TestRunPassesLanguageConstraintToAnalyzerPrompt(t *testing.T) {
	t.Parallel()

	analyzerFactory := &fakeRunnerFactory{runners: []*fakeRunner{
		{
			session: acp.SessionInfo{ID: "analyzer"},
			turns: []acp.TurnResult{
				{FinalText: `{"decision":"stop","completed":true,"reason":"完成。","next_prompt":"","final_summary":"已完成。"}`, StopReason: "end_turn"},
			},
		},
	}}

	result, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "请完成终端展示优化。",
		Language:  "zh",
		MaxRounds: 1,
		StateDir:  t.TempDir(),
		WorkerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{
				session: acp.SessionInfo{ID: "worker"},
				turns:   []acp.TurnResult{{FinalText: "已完成主要实现。", StopReason: "end_turn"}},
			},
		}}).New,
		AnalyzerFactory: analyzerFactory.New,
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if result.ExitCode != ExitCompleted {
		t.Fatalf("exit code = %d, want %d", result.ExitCode, ExitCompleted)
	}

	if len(analyzerFactory.runners[0].prompts) != 1 {
		t.Fatalf("analyzer prompt count = %d, want 1", len(analyzerFactory.runners[0].prompts))
	}

	prompt := analyzerFactory.runners[0].prompts[0]
	want := "reason, next_prompt, and final_summary must be written in Chinese"
	if !strings.Contains(prompt, want) {
		t.Fatalf("analyzer prompt missing %q\n%s", want, prompt)
	}
}

func TestRunStopsAfterQuitRequestAtEndOfCurrentRound(t *testing.T) {
	t.Parallel()

	result, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		MaxRounds: 3,
		StateDir:  t.TempDir(),
		InteractiveInput: &quitAwareInput{
			quitRequested: true,
		},
		WorkerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{
				session: acp.SessionInfo{ID: "worker"},
				turns:   []acp.TurnResult{{FinalText: "Finished the current round.", StopReason: "end_turn"}},
			},
		}}).New,
		AnalyzerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{
				session: acp.SessionInfo{ID: "analyzer"},
				turns:   []acp.TurnResult{{FinalText: `{"decision":"continue","completed":false,"reason":"Another step remains.","next_prompt":"Continue with cleanup.","final_summary":""}`, StopReason: "end_turn"}},
			},
		}}).New,
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	if result.ExitCode != ExitNeedsHuman {
		t.Fatalf("exit code = %d, want %d", result.ExitCode, ExitNeedsHuman)
	}
	if result.Rounds != 1 {
		t.Fatalf("rounds = %d, want 1", result.Rounds)
	}
	if !strings.Contains(result.Summary, "quit requested") {
		t.Fatalf("summary = %q, want quit message", result.Summary)
	}

	saved := loadSavedRunResult(t, result.RunDir)
	assertSavedRunResult(t, saved, result, "quit_requested", analyzer.DecisionContinue, "")
}

func TestPromptPreviewIsRuneSafeAndSingleLine(t *testing.T) {
	t.Parallel()

	input := strings.Repeat("🙂你", 100) + "\n继续"
	got := promptPreview(input)

	if strings.Contains(got, "\n") {
		t.Fatalf("preview = %q, want single line", got)
	}
	if !utf8.ValidString(got) {
		t.Fatalf("preview = %q, want valid UTF-8", got)
	}
	if strings.Contains(got, "�") {
		t.Fatalf("preview = %q, should not contain replacement rune", got)
	}
	if !strings.HasSuffix(got, "...") {
		t.Fatalf("preview = %q, want ellipsis", got)
	}
}

func TestRunReportsFinishedEventOnWorkerPromptError(t *testing.T) {
	t.Parallel()

	var events []Event
	result, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		MaxRounds: 2,
		StateDir:  t.TempDir(),
		EventSink: func(event Event) {
			events = append(events, event)
		},
		WorkerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "worker"}, promptErr: fmt.Errorf("prompt failed")},
		}}).New,
		AnalyzerFactory: (&fakeRunnerFactory{runners: []*fakeRunner{
			{session: acp.SessionInfo{ID: "analyzer"}},
		}}).New,
	})
	if err == nil {
		t.Fatal("Run succeeded, want error")
	}

	var finished *Event
	for i := range events {
		if events[i].Kind == EventRunFinished {
			finished = &events[i]
		}
	}
	if finished == nil {
		t.Fatalf("events = %#v, want run_finished event", events)
	}
	if !contains(finished.Message, "prompt failed") {
		t.Fatalf("run_finished message = %q, want prompt failure details", finished.Message)
	}

	saved := loadSavedRunResult(t, result.RunDir)
	assertSavedRunResult(t, saved, result, "runtime_error", "", "prompt failed")
}

func TestRunPersistsBootstrapFailureWhenStateScaffoldingFails(t *testing.T) {
	t.Parallel()

	stateRoot := filepath.Join(t.TempDir(), "state-root")
	if err := os.WriteFile(stateRoot, []byte("hi"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	result, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		MaxRounds: 2,
		StateDir:  stateRoot,
		WorkerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("WorkerFactory should not be called when state scaffolding fails")
			return nil, nil
		},
		AnalyzerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("AnalyzerFactory should not be called when state scaffolding fails")
			return nil, nil
		},
	})
	if err == nil {
		t.Fatal("Run succeeded, want error")
	}
	if result.RunID == "" {
		t.Fatal("result.RunID is empty, want bootstrap failure artifact")
	}
	if result.RunDir == "" {
		t.Fatal("result.RunDir is empty, want bootstrap failure artifact")
	}

	saved := loadSavedRunResult(t, result.RunDir)
	assertSavedRunResult(t, saved, result, "bootstrap_state_scaffolding", "", "create state dir")
}

func TestRunPersistsBootstrapFailureWhenRunIDCreationFails(t *testing.T) {
	originalNewRunID := newRunIDFunc
	newRunIDFunc = func() (string, error) {
		return "", fmt.Errorf("entropy unavailable")
	}
	t.Cleanup(func() {
		newRunIDFunc = originalNewRunID
	})

	result, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		MaxRounds: 2,
		StateDir:  t.TempDir(),
		WorkerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("WorkerFactory should not be called when run id creation fails")
			return nil, nil
		},
		AnalyzerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("AnalyzerFactory should not be called when run id creation fails")
			return nil, nil
		},
	})
	if err == nil {
		t.Fatal("Run succeeded, want error")
	}
	if result.RunID == "" {
		t.Fatal("result.RunID is empty, want bootstrap failure artifact")
	}
	if result.RunDir == "" {
		t.Fatal("result.RunDir is empty, want bootstrap failure artifact")
	}

	saved := loadSavedRunResult(t, result.RunDir)
	assertSavedRunResult(t, saved, result, "bootstrap_run_id", "", "create run id")
	if !strings.Contains(saved.Error, "entropy unavailable") {
		t.Fatalf("saved error = %q, want run id failure details", saved.Error)
	}
}

func TestRunPersistsBootstrapFailureWhenMetadataWriteFails(t *testing.T) {
	stateDir := t.TempDir()
	originalWriteJSON := writeJSONFunc
	writeJSONFunc = func(path string, value any) error {
		if filepath.Base(path) == "metadata.json" {
			return fmt.Errorf("disk full")
		}
		return originalWriteJSON(path, value)
	}
	t.Cleanup(func() {
		writeJSONFunc = originalWriteJSON
	})

	result, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		MaxRounds: 2,
		StateDir:  stateDir,
		WorkerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("WorkerFactory should not be called when metadata write fails")
			return nil, nil
		},
		AnalyzerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("AnalyzerFactory should not be called when metadata write fails")
			return nil, nil
		},
	})
	if err == nil {
		t.Fatal("Run succeeded, want error")
	}
	if result.RunID == "" {
		t.Fatal("result.RunID is empty, want bootstrap failure artifact")
	}
	if result.RunDir == "" {
		t.Fatal("result.RunDir is empty, want bootstrap failure artifact")
	}

	saved := loadSavedRunResult(t, result.RunDir)
	assertSavedRunResult(t, saved, result, "bootstrap_metadata", "", "write metadata")
	if !strings.Contains(saved.Error, "disk full") {
		t.Fatalf("saved error = %q, want metadata write failure details", saved.Error)
	}
}

func TestRunPersistsBootstrapFailureInTempDirWhenConfiguredFallbacksAreUnavailable(t *testing.T) {
	tempRoot := t.TempDir()
	stateDir := filepath.Join(t.TempDir(), "state-root")
	cwd := filepath.Join(t.TempDir(), "project")
	runID := "20260408T010203Z-deadbeef"

	originalNewRunID := newRunIDFunc
	originalMkdirAll := mkdirAllFunc
	originalTempDir := tempDirFunc
	newRunIDFunc = func() (string, error) {
		return runID, nil
	}
	tempDirFunc = func() string {
		return tempRoot
	}
	mkdirAllFunc = func(path string, perm os.FileMode) error {
		tempFallbackRoot := filepath.Join(tempRoot, "codex-task-pusher", "bootstrap-failures")
		if strings.HasPrefix(path, tempFallbackRoot) {
			return os.MkdirAll(path, perm)
		}
		return fmt.Errorf("permission denied for %s", path)
	}
	t.Cleanup(func() {
		newRunIDFunc = originalNewRunID
		mkdirAllFunc = originalMkdirAll
		tempDirFunc = originalTempDir
	})

	result, err := Run(context.Background(), Options{
		CWD:       cwd,
		Task:      "Build the task pusher.",
		MaxRounds: 2,
		StateDir:  stateDir,
		WorkerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("WorkerFactory should not be called when bootstrap persistence uses temp fallback")
			return nil, nil
		},
		AnalyzerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("AnalyzerFactory should not be called when bootstrap persistence uses temp fallback")
			return nil, nil
		},
	})
	if err == nil {
		t.Fatal("Run succeeded, want error")
	}

	wantRunDir := filepath.Join(tempRoot, "codex-task-pusher", "bootstrap-failures", runID)
	if result.RunDir != wantRunDir {
		t.Fatalf("result.RunDir = %q, want %q", result.RunDir, wantRunDir)
	}

	saved := loadSavedRunResult(t, result.RunDir)
	assertSavedRunResult(t, saved, result, "bootstrap_state_scaffolding", "", "create state dir")
}

func TestRunPersistsBootstrapFailureWhenCWDIsMissing(t *testing.T) {
	t.Parallel()

	result, err := Run(context.Background(), Options{
		Task:      "Build the task pusher.",
		MaxRounds: 2,
		StateDir:  t.TempDir(),
		WorkerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("WorkerFactory should not be called when cwd is missing")
			return nil, nil
		},
		AnalyzerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("AnalyzerFactory should not be called when cwd is missing")
			return nil, nil
		},
	})
	if err == nil {
		t.Fatal("Run succeeded, want error")
	}
	if result.RunID == "" {
		t.Fatal("result.RunID is empty, want bootstrap validation artifact")
	}
	if result.RunDir == "" {
		t.Fatal("result.RunDir is empty, want bootstrap validation artifact")
	}

	saved := loadSavedRunResult(t, result.RunDir)
	assertSavedRunResult(t, saved, result, "bootstrap_validation_cwd", "", "cwd is required")
}

func TestRunPersistsBootstrapFailureWhenTaskIsMissing(t *testing.T) {
	t.Parallel()

	result, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		MaxRounds: 2,
		StateDir:  t.TempDir(),
		WorkerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("WorkerFactory should not be called when task is missing")
			return nil, nil
		},
		AnalyzerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("AnalyzerFactory should not be called when task is missing")
			return nil, nil
		},
	})
	if err == nil {
		t.Fatal("Run succeeded, want error")
	}
	if result.RunID == "" {
		t.Fatal("result.RunID is empty, want bootstrap validation artifact")
	}
	if result.RunDir == "" {
		t.Fatal("result.RunDir is empty, want bootstrap validation artifact")
	}

	saved := loadSavedRunResult(t, result.RunDir)
	assertSavedRunResult(t, saved, result, "bootstrap_validation_task", "", "task is required")
}

func TestRunPersistsBootstrapFailureWhenFactoriesAreMissing(t *testing.T) {
	t.Parallel()

	result, err := Run(context.Background(), Options{
		CWD:       "/tmp/project",
		Task:      "Build the task pusher.",
		MaxRounds: 2,
		StateDir:  t.TempDir(),
	})
	if err == nil {
		t.Fatal("Run succeeded, want error")
	}
	if result.RunID == "" {
		t.Fatal("result.RunID is empty, want bootstrap validation artifact")
	}
	if result.RunDir == "" {
		t.Fatal("result.RunDir is empty, want bootstrap validation artifact")
	}

	saved := loadSavedRunResult(t, result.RunDir)
	assertSavedRunResult(t, saved, result, "bootstrap_validation_factories", "", "worker and analyzer factories are required")
}

func TestRunReportsAllBootstrapPersistenceAttemptFailures(t *testing.T) {
	stateDir := t.TempDir()
	cwd := t.TempDir()
	tempRoot := t.TempDir()

	originalWriteJSON := writeJSONFunc
	originalTempDir := tempDirFunc
	writeJSONFunc = func(path string, value any) error {
		if filepath.Base(path) == "result.json" {
			return fmt.Errorf("write blocked for %s", path)
		}
		return originalWriteJSON(path, value)
	}
	tempDirFunc = func() string {
		return tempRoot
	}
	t.Cleanup(func() {
		writeJSONFunc = originalWriteJSON
		tempDirFunc = originalTempDir
	})

	result, err := Run(context.Background(), Options{
		CWD:       cwd,
		MaxRounds: 2,
		StateDir:  stateDir,
		WorkerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("WorkerFactory should not be called when bootstrap validation fails")
			return nil, nil
		},
		AnalyzerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("AnalyzerFactory should not be called when bootstrap validation fails")
			return nil, nil
		},
	})
	if err == nil {
		t.Fatal("Run succeeded, want error")
	}
	if result.RunID == "" {
		t.Fatal("result.RunID is empty, want bootstrap failure run id")
	}

	expectedResultPaths := []string{
		filepath.Join(stateDir, "bootstrap-failures", result.RunID, "result.json"),
		filepath.Join(cwd, ".codex-task-pusher", "bootstrap-failures", result.RunID, "result.json"),
		filepath.Join(tempRoot, "codex-task-pusher", "bootstrap-failures", result.RunID, "result.json"),
	}
	for _, path := range expectedResultPaths {
		if !strings.Contains(err.Error(), path) {
			t.Fatalf("error = %q, want mention of %q", err, path)
		}
	}
}

func TestRunLeavesRunDirEmptyWhenAllBootstrapPersistenceAttemptsFail(t *testing.T) {
	stateDir := t.TempDir()
	cwd := t.TempDir()
	tempRoot := t.TempDir()

	originalWriteJSON := writeJSONFunc
	originalTempDir := tempDirFunc
	writeJSONFunc = func(path string, value any) error {
		if filepath.Base(path) == "result.json" {
			return fmt.Errorf("write blocked for %s", path)
		}
		return originalWriteJSON(path, value)
	}
	tempDirFunc = func() string {
		return tempRoot
	}
	t.Cleanup(func() {
		writeJSONFunc = originalWriteJSON
		tempDirFunc = originalTempDir
	})

	result, err := Run(context.Background(), Options{
		CWD:       cwd,
		MaxRounds: 2,
		StateDir:  stateDir,
		WorkerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("WorkerFactory should not be called when bootstrap validation fails")
			return nil, nil
		},
		AnalyzerFactory: func(raw io.Writer) (acp.Runner, error) {
			t.Fatal("AnalyzerFactory should not be called when bootstrap validation fails")
			return nil, nil
		},
	})
	if err == nil {
		t.Fatal("Run succeeded, want error")
	}
	if result.RunDir != "" {
		t.Fatalf("result.RunDir = %q, want empty when no bootstrap artifact was written", result.RunDir)
	}
}

func contains(s, substr string) bool {
	return strings.Contains(s, substr)
}

func loadSavedRunResult(t *testing.T, runDir string) savedRunResult {
	t.Helper()

	raw, err := os.ReadFile(filepath.Join(runDir, "result.json"))
	if err != nil {
		t.Fatalf("ReadFile(result.json): %v", err)
	}

	var saved savedRunResult
	if err := json.Unmarshal(raw, &saved); err != nil {
		t.Fatalf("json.Unmarshal(result.json): %v", err)
	}
	return saved
}

func assertSavedRunResult(t *testing.T, saved savedRunResult, result Result, termination, decision, errorContains string) {
	t.Helper()

	if saved.ExitCode != result.ExitCode {
		t.Fatalf("saved exit_code = %d, want %d", saved.ExitCode, result.ExitCode)
	}
	if saved.Completed != result.Completed {
		t.Fatalf("saved completed = %v, want %v", saved.Completed, result.Completed)
	}
	if saved.Summary != result.Summary {
		t.Fatalf("saved summary = %q, want %q", saved.Summary, result.Summary)
	}
	if saved.Rounds != result.Rounds {
		t.Fatalf("saved rounds = %d, want %d", saved.Rounds, result.Rounds)
	}
	if saved.RunID != result.RunID {
		t.Fatalf("saved run_id = %q, want %q", saved.RunID, result.RunID)
	}
	if saved.RunDir != result.RunDir {
		t.Fatalf("saved run_dir = %q, want %q", saved.RunDir, result.RunDir)
	}
	if saved.TerminationReason != termination {
		t.Fatalf("saved termination_reason = %q, want %q", saved.TerminationReason, termination)
	}
	if saved.Decision != decision {
		t.Fatalf("saved decision = %q, want %q", saved.Decision, decision)
	}
	if errorContains == "" {
		if saved.Error != "" {
			t.Fatalf("saved error = %q, want empty", saved.Error)
		}
		return
	}
	if !strings.Contains(saved.Error, errorContains) {
		t.Fatalf("saved error = %q, want mention of %q", saved.Error, errorContains)
	}
}
