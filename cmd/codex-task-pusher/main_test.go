package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/robinfai/codex-task-pusher/internal/acp"
	"github.com/robinfai/codex-task-pusher/internal/orchestrator"
)

type fakeInteractiveInput struct {
	messages []string
}

func (f *fakeInteractiveInput) PendingMessages() []string {
	out := append([]string(nil), f.messages...)
	f.messages = nil
	return out
}

type stubRunner struct{}

type errorReader struct {
	err error
}

func (r *errorReader) Read(p []byte) (int, error) {
	return 0, r.err
}

func (s *stubRunner) Initialize(ctx context.Context) (*acp.InitializeResult, error) {
	return &acp.InitializeResult{}, nil
}

func (s *stubRunner) NewSession(ctx context.Context, req acp.NewSessionParams) (*acp.SessionInfo, error) {
	return &acp.SessionInfo{ID: "stub"}, nil
}

func (s *stubRunner) SetConfigOption(ctx context.Context, sessionID, configID, value string) error {
	return nil
}

func (s *stubRunner) SetMode(ctx context.Context, sessionID, mode string) error {
	return nil
}

func (s *stubRunner) Prompt(ctx context.Context, sessionID string, prompt []acp.ContentBlock) (*acp.TurnResult, error) {
	return &acp.TurnResult{}, nil
}

func (s *stubRunner) CloseSession(ctx context.Context, sessionID string) error {
	return nil
}

func (s *stubRunner) Close() error {
	return nil
}

func TestRunMainReadsTaskFromStdinAndAppliesDefaults(t *testing.T) {
	t.Parallel()

	cwd := t.TempDir()
	var captured orchestrator.Options
	exitCode := runMain([]string{"run", "--cwd", cwd, "--task", "-"}, app{
		stdin:  strings.NewReader("Build the CLI orchestrator.\n"),
		stdout: io.Discard,
		stderr: io.Discard,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			captured = opts
			return orchestrator.Result{ExitCode: orchestrator.ExitCompleted, Summary: "done"}, nil
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			return acp.CommandSpec{Path: "/tmp/codex-acp"}, nil
		},
	})

	if exitCode != int(orchestrator.ExitCompleted) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitCompleted)
	}

	if captured.Task != "Build the CLI orchestrator." {
		t.Fatalf("task = %q", captured.Task)
	}

	if captured.StateDir != filepath.Join(cwd, ".codex-task-pusher", "runs") {
		t.Fatalf("state dir = %q", captured.StateDir)
	}

	if captured.WorkerSession.Mode != "auto" {
		t.Fatalf("worker mode = %q", captured.WorkerSession.Mode)
	}

	if captured.AnalyzerSession.Mode != "read-only" {
		t.Fatalf("analyzer mode = %q", captured.AnalyzerSession.Mode)
	}

	if captured.InteractiveInput != nil {
		t.Fatalf("interactive input should be disabled when --task=- consumes stdin")
	}
}

func TestRunMainPassesOptionalFlags(t *testing.T) {
	t.Parallel()

	cwd := t.TempDir()
	var captured orchestrator.Options
	exitCode := runMain([]string{
		"run",
		"--cwd", cwd,
		"--task", "Ship it",
		"--max-rounds", "7",
		"--worker-model", "gpt-5.4",
		"--analyzer-model", "gpt-5.4-mini",
		"--worker-reasoning", "high",
		"--analyzer-reasoning", "low",
		"--lang", "en",
	}, app{
		stdin:  strings.NewReader("ignored"),
		stdout: io.Discard,
		stderr: io.Discard,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			captured = opts
			return orchestrator.Result{ExitCode: orchestrator.ExitCompleted}, nil
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			return acp.CommandSpec{Path: "/tmp/codex-acp"}, nil
		},
	})

	if exitCode != int(orchestrator.ExitCompleted) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitCompleted)
	}

	if captured.MaxRounds != 7 {
		t.Fatalf("max rounds = %d, want 7", captured.MaxRounds)
	}

	if captured.WorkerSession.Model != "gpt-5.4" || captured.AnalyzerSession.Model != "gpt-5.4-mini" {
		t.Fatalf("models = %#v %#v", captured.WorkerSession, captured.AnalyzerSession)
	}

	if captured.WorkerSession.ReasoningEffort != "high" || captured.AnalyzerSession.ReasoningEffort != "low" {
		t.Fatalf("reasoning = %#v %#v", captured.WorkerSession, captured.AnalyzerSession)
	}

	if captured.Language != "en" {
		t.Fatalf("language = %q, want en", captured.Language)
	}
}

func TestRunMainResolvesAutoLanguageFromTask(t *testing.T) {
	t.Parallel()

	cwd := t.TempDir()
	var captured orchestrator.Options

	exitCode := runMain([]string{"run", "--cwd", cwd, "--task", "请继续完善终端体验"}, app{
		stdin:  strings.NewReader("ignored"),
		stdout: io.Discard,
		stderr: io.Discard,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			captured = opts
			return orchestrator.Result{ExitCode: orchestrator.ExitCompleted}, nil
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			return acp.CommandSpec{Path: "/tmp/codex-acp"}, nil
		},
	})

	if exitCode != int(orchestrator.ExitCompleted) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitCompleted)
	}

	if captured.Language != "zh" {
		t.Fatalf("language = %q, want zh", captured.Language)
	}
}

func TestRunMainRejectsUnsupportedLanguage(t *testing.T) {
	t.Parallel()

	var stderr bytes.Buffer
	ran := false

	exitCode := runMain([]string{"run", "--cwd", t.TempDir(), "--task", "Ship it", "--lang", "fr"}, app{
		stdin:  strings.NewReader("ignored"),
		stdout: io.Discard,
		stderr: &stderr,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			ran = true
			return orchestrator.Result{ExitCode: orchestrator.ExitCompleted}, nil
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			t.Fatal("resolveCommand should not be called for invalid language")
			return acp.CommandSpec{}, nil
		},
	})

	if exitCode != int(orchestrator.ExitRuntime) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitRuntime)
	}
	if ran {
		t.Fatal("run should not be called for invalid language")
	}
	if !strings.Contains(stderr.String(), "--lang must be one of auto, zh, en") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}

func TestRunMainReturnsOneOnRuntimeError(t *testing.T) {
	t.Parallel()

	exitCode := runMain([]string{"run", "--cwd", t.TempDir(), "--task", "Ship it"}, app{
		stdin:  strings.NewReader("ignored"),
		stdout: io.Discard,
		stderr: io.Discard,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			return orchestrator.Result{}, errors.New("boom")
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			return acp.CommandSpec{Path: "/tmp/codex-acp"}, nil
		},
	})

	if exitCode != int(orchestrator.ExitRuntime) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitRuntime)
	}
}

func TestRunMainRejectsWhitespaceOnlyTaskBeforeRunning(t *testing.T) {
	t.Parallel()

	var stderr bytes.Buffer
	ran := false

	exitCode := runMain([]string{"run", "--cwd", t.TempDir(), "--task", "   \n\t  "}, app{
		stdin:  strings.NewReader("ignored"),
		stdout: io.Discard,
		stderr: &stderr,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			ran = true
			return orchestrator.Result{ExitCode: orchestrator.ExitCompleted}, nil
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			t.Fatal("resolveCommand should not be called for invalid task")
			return acp.CommandSpec{}, nil
		},
	})

	if exitCode != int(orchestrator.ExitRuntime) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitRuntime)
	}
	if ran {
		t.Fatal("run should not be called for whitespace-only task")
	}
	if !strings.Contains(stderr.String(), "--task must not be empty") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}

func TestRunMainPrintsProgressEventsAndWiresInteractiveInput(t *testing.T) {
	t.Parallel()

	cwd := t.TempDir()
	var captured orchestrator.Options
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	input := &fakeInteractiveInput{messages: []string{"请补充给主agent"}}

	exitCode := runMain([]string{"run", "--cwd", cwd, "--task", "Ship it"}, app{
		stdin:  strings.NewReader("ignored"),
		stdout: &stdout,
		stderr: &stderr,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			captured = opts
			opts.EventSink(orchestrator.Event{Kind: orchestrator.EventRunStarted, RunID: "run-1", Phase: "starting", Preview: "Ship it"})
			opts.EventSink(orchestrator.Event{Kind: orchestrator.EventRoundStarted, RunID: "run-1", Round: 2, Phase: "worker", Preview: "Ship it"})
			opts.EventSink(orchestrator.Event{Kind: orchestrator.EventUserMessageQueued, RunID: "run-1", Round: 2, Message: "请补充给主agent"})
			opts.EventSink(orchestrator.Event{Kind: orchestrator.EventRunFinished, RunID: "run-1", Phase: "finished", Completed: true, Preview: "finished", StateDir: "/tmp/run-1"})
			return orchestrator.Result{ExitCode: orchestrator.ExitCompleted, Summary: "done"}, nil
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			return acp.CommandSpec{Path: "/tmp/codex-acp"}, nil
		},
		newInteractiveInput: func(r io.Reader, enabled bool, reportErr func(error)) orchestrator.InteractiveInput {
			if !enabled {
				t.Fatal("interactive input should be enabled")
			}
			if reportErr == nil {
				t.Fatal("interactive input error reporter should be provided")
			}
			return input
		},
	})

	if exitCode != int(orchestrator.ExitCompleted) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitCompleted)
	}

	if captured.InteractiveInput != input {
		t.Fatal("interactive input was not passed through")
	}

	logOutput := stderr.String()
	for _, want := range []string{"Round 2 started", "Queued input", "Run finished", "State dir: /tmp/run-1"} {
		if !strings.Contains(logOutput, want) {
			t.Fatalf("stderr missing %q\n%s", want, logOutput)
		}
	}
	for _, unwanted := range []string{"[run_started]", "[user_message_queued]", "[run_finished]"} {
		if strings.Contains(logOutput, unwanted) {
			t.Fatalf("stderr should not contain raw event marker %q\n%s", unwanted, logOutput)
		}
	}

	if !strings.Contains(stdout.String(), "done") {
		t.Fatalf("stdout missing final summary: %q", stdout.String())
	}
}

func TestRunMainFallsBackToPlainWhenLiveUIRequestedWithoutTTY(t *testing.T) {
	t.Parallel()

	var stderr bytes.Buffer

	exitCode := runMain([]string{"run", "--cwd", t.TempDir(), "--task", "Ship it", "--ui", "live"}, app{
		stdin:  strings.NewReader("ignored"),
		stdout: io.Discard,
		stderr: &stderr,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			opts.EventSink(orchestrator.Event{Kind: orchestrator.EventRunFinished, RunID: "run-1", Phase: "finished", Completed: true, Preview: "finished"})
			return orchestrator.Result{ExitCode: orchestrator.ExitCompleted}, nil
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			return acp.CommandSpec{Path: "/tmp/codex-acp"}, nil
		},
	})

	if exitCode != int(orchestrator.ExitCompleted) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitCompleted)
	}
	if !strings.Contains(stderr.String(), "warning") {
		t.Fatalf("stderr = %q, want live fallback warning", stderr.String())
	}
}

func TestRunMainUsesSameContextForRunAndACPClients(t *testing.T) {
	t.Parallel()

	cwd := t.TempDir()
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var gotRunCtx context.Context
	var startContexts []context.Context

	exitCode := runMain([]string{"run", "--cwd", cwd, "--task", "Ship it"}, app{
		stdin:  strings.NewReader("ignored"),
		stdout: io.Discard,
		stderr: io.Discard,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			gotRunCtx = ctx

			if _, err := opts.WorkerFactory(io.Discard); err != nil {
				t.Fatalf("WorkerFactory returned error: %v", err)
			}
			if _, err := opts.AnalyzerFactory(io.Discard); err != nil {
				t.Fatalf("AnalyzerFactory returned error: %v", err)
			}

			return orchestrator.Result{ExitCode: orchestrator.ExitCompleted}, nil
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			return acp.CommandSpec{Path: "/tmp/codex-acp"}, nil
		},
		startRunner: func(ctx context.Context, opts acp.ClientOptions) (acp.Runner, error) {
			startContexts = append(startContexts, ctx)
			return &stubRunner{}, nil
		},
		newRunContext: func() (context.Context, context.CancelFunc) {
			return runCtx, cancel
		},
	})

	if exitCode != int(orchestrator.ExitCompleted) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitCompleted)
	}

	if gotRunCtx == nil {
		t.Fatal("run context was nil")
	}

	if len(startContexts) != 2 {
		t.Fatalf("start context count = %d, want 2", len(startContexts))
	}

	if gotRunCtx != runCtx {
		t.Fatal("run did not receive injected context")
	}

	for i, got := range startContexts {
		if got != runCtx {
			t.Fatalf("start context %d = %#v, want injected run context", i, got)
		}
	}

	if reflect.ValueOf(gotRunCtx).Pointer() != reflect.ValueOf(startContexts[0]).Pointer() {
		t.Fatal("worker factory context was not the same value as run context")
	}
	if reflect.ValueOf(gotRunCtx).Pointer() != reflect.ValueOf(startContexts[1]).Pointer() {
		t.Fatal("analyzer factory context was not the same value as run context")
	}
}

func TestRunMainRejectsRelativeCWD(t *testing.T) {
	t.Parallel()

	var stderr bytes.Buffer
	ran := false

	exitCode := runMain([]string{"run", "--cwd", "relative/path", "--task", "Ship it"}, app{
		stdin:  strings.NewReader("ignored"),
		stdout: io.Discard,
		stderr: &stderr,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			ran = true
			return orchestrator.Result{ExitCode: orchestrator.ExitCompleted}, nil
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			t.Fatal("resolveCommand should not be called for invalid cwd")
			return acp.CommandSpec{}, nil
		},
	})

	if exitCode != int(orchestrator.ExitRuntime) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitRuntime)
	}
	if ran {
		t.Fatal("run should not be called for invalid cwd")
	}
	if !strings.Contains(stderr.String(), "--cwd must be an absolute path") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}

func TestRunMainRejectsMissingCWD(t *testing.T) {
	t.Parallel()

	var stderr bytes.Buffer
	ran := false
	missingPath := filepath.Join(t.TempDir(), "missing")

	exitCode := runMain([]string{"run", "--cwd", missingPath, "--task", "Ship it"}, app{
		stdin:  strings.NewReader("ignored"),
		stdout: io.Discard,
		stderr: &stderr,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			ran = true
			return orchestrator.Result{ExitCode: orchestrator.ExitCompleted}, nil
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			t.Fatal("resolveCommand should not be called for invalid cwd")
			return acp.CommandSpec{}, nil
		},
	})

	if exitCode != int(orchestrator.ExitRuntime) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitRuntime)
	}
	if ran {
		t.Fatal("run should not be called for invalid cwd")
	}
	if !strings.Contains(stderr.String(), "--cwd does not exist") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}

func TestRunMainRejectsFileCWD(t *testing.T) {
	t.Parallel()

	var stderr bytes.Buffer
	ran := false
	filePath := filepath.Join(t.TempDir(), "not-a-dir.txt")
	if err := os.WriteFile(filePath, []byte("hi"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	exitCode := runMain([]string{"run", "--cwd", filePath, "--task", "Ship it"}, app{
		stdin:  strings.NewReader("ignored"),
		stdout: io.Discard,
		stderr: &stderr,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			ran = true
			return orchestrator.Result{ExitCode: orchestrator.ExitCompleted}, nil
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			t.Fatal("resolveCommand should not be called for invalid cwd")
			return acp.CommandSpec{}, nil
		},
	})

	if exitCode != int(orchestrator.ExitRuntime) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitRuntime)
	}
	if ran {
		t.Fatal("run should not be called for invalid cwd")
	}
	if !strings.Contains(stderr.String(), "--cwd must be a directory") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}

func TestRunMainRejectsRelativeStateDir(t *testing.T) {
	t.Parallel()

	var stderr bytes.Buffer
	ran := false

	exitCode := runMain([]string{
		"run",
		"--cwd", t.TempDir(),
		"--task", "Ship it",
		"--state-dir", "relative/state",
	}, app{
		stdin:  strings.NewReader("ignored"),
		stdout: io.Discard,
		stderr: &stderr,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			ran = true
			return orchestrator.Result{ExitCode: orchestrator.ExitCompleted}, nil
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			t.Fatal("resolveCommand should not be called for invalid state dir")
			return acp.CommandSpec{}, nil
		},
	})

	if exitCode != int(orchestrator.ExitRuntime) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitRuntime)
	}
	if ran {
		t.Fatal("run should not be called for invalid state dir")
	}
	if !strings.Contains(stderr.String(), "--state-dir must be an absolute path") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}

func TestRunMainRejectsStateDirWhoseParentIsFile(t *testing.T) {
	t.Parallel()

	var stderr bytes.Buffer
	ran := false
	parentFile := filepath.Join(t.TempDir(), "state-root")
	if err := os.WriteFile(parentFile, []byte("hi"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	stateDir := filepath.Join(parentFile, "runs")

	exitCode := runMain([]string{
		"run",
		"--cwd", t.TempDir(),
		"--task", "Ship it",
		"--state-dir", stateDir,
	}, app{
		stdin:  strings.NewReader("ignored"),
		stdout: io.Discard,
		stderr: &stderr,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			ran = true
			return orchestrator.Result{ExitCode: orchestrator.ExitCompleted}, nil
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			t.Fatal("resolveCommand should not be called for invalid state dir")
			return acp.CommandSpec{}, nil
		},
	})

	if exitCode != int(orchestrator.ExitRuntime) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitRuntime)
	}
	if ran {
		t.Fatal("run should not be called for invalid state dir")
	}
	if !strings.Contains(stderr.String(), "--state-dir parent is not a directory") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}

func TestRunMainRejectsFileStateDir(t *testing.T) {
	t.Parallel()

	var stderr bytes.Buffer
	ran := false
	stateFile := filepath.Join(t.TempDir(), "state.json")
	if err := os.WriteFile(stateFile, []byte("hi"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	exitCode := runMain([]string{
		"run",
		"--cwd", t.TempDir(),
		"--task", "Ship it",
		"--state-dir", stateFile,
	}, app{
		stdin:  strings.NewReader("ignored"),
		stdout: io.Discard,
		stderr: &stderr,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			ran = true
			return orchestrator.Result{ExitCode: orchestrator.ExitCompleted}, nil
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			t.Fatal("resolveCommand should not be called for invalid state dir")
			return acp.CommandSpec{}, nil
		},
	})

	if exitCode != int(orchestrator.ExitRuntime) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitRuntime)
	}
	if ran {
		t.Fatal("run should not be called for invalid state dir")
	}
	if !strings.Contains(stderr.String(), "--state-dir must be a directory") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}

func TestNewLineInputPreservesLongSupplementalMessage(t *testing.T) {
	t.Parallel()

	longLine := strings.Repeat("x", 128*1024)
	input := newLineInput(strings.NewReader(longLine+"\n"), true, nil)
	lineInput, ok := input.(*lineInput)
	if !ok {
		t.Fatalf("interactive input type = %T, want *lineInput", input)
	}
	lineInput.wait()

	got := input.PendingMessages()
	if len(got) != 1 {
		t.Fatalf("message count = %d, want 1", len(got))
	}
	if got[0] != longLine {
		t.Fatalf("message length = %d, want %d", len(got[0]), len(longLine))
	}
}

func TestNewLineInputPrintsPromptAndQueuedConfirmation(t *testing.T) {
	t.Parallel()

	var uiOut bytes.Buffer
	input := newLineInputWithOptions(strings.NewReader("ship it\n"), true, nil, lineInputOptions{
		output:   &uiOut,
		language: "en",
	})
	lineInput, ok := input.(*lineInput)
	if !ok {
		t.Fatalf("interactive input type = %T, want *lineInput", input)
	}
	lineInput.wait()

	got := uiOut.String()
	for _, want := range []string{
		"Input: Text is queued for the next worker round.",
		"Commands: /help /status /quit",
		"Queued: ship it",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("interactive output missing %q\n%s", want, got)
		}
	}
	if strings.Count(got, "You > ") != 2 {
		t.Fatalf("prompt count = %d, want 2\n%s", strings.Count(got, "You > "), got)
	}
}

func TestNewLineInputHandlesReservedCommandsAndQuitState(t *testing.T) {
	t.Parallel()

	var helpCalls int
	var statusCalls int
	var quitCalls int
	var uiOut bytes.Buffer

	input := newLineInputWithOptions(strings.NewReader("/help\n/status\n/quit\n继续推进\n"), true, nil, lineInputOptions{
		output:   &uiOut,
		language: "zh",
		onHelp: func() {
			helpCalls++
			_, _ = io.WriteString(&uiOut, "[help]\n")
		},
		onStatus: func() {
			statusCalls++
			_, _ = io.WriteString(&uiOut, "[status]\n")
		},
		onQuit: func() {
			quitCalls++
			_, _ = io.WriteString(&uiOut, "[quit]\n")
		},
	})
	lineInput, ok := input.(*lineInput)
	if !ok {
		t.Fatalf("interactive input type = %T, want *lineInput", input)
	}
	lineInput.wait()

	if helpCalls != 1 {
		t.Fatalf("help calls = %d, want 1", helpCalls)
	}
	if statusCalls != 1 {
		t.Fatalf("status calls = %d, want 1", statusCalls)
	}
	if quitCalls != 1 {
		t.Fatalf("quit calls = %d, want 1", quitCalls)
	}
	if !lineInput.QuitRequested() {
		t.Fatal("quit should be requested")
	}

	got := input.PendingMessages()
	if len(got) != 1 || got[0] != "继续推进" {
		t.Fatalf("pending messages = %#v, want queued user text", got)
	}
	if lineInput.QueuedCount() != 0 {
		t.Fatalf("queued count = %d, want 0 after drain", lineInput.QueuedCount())
	}

	rendered := uiOut.String()
	for _, want := range []string{"[help]", "[status]", "[quit]", "输入: 普通输入会排队到下一轮 worker。", "命令: /help /status /quit", "已排队: 继续推进"} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("interactive output missing %q\n%s", want, rendered)
		}
	}
	if strings.Count(rendered, "你 > ") != 5 {
		t.Fatalf("prompt count = %d, want 5\n%s", strings.Count(rendered, "你 > "), rendered)
	}
}

func TestInteractiveMessagesUseUnifiedRoundCopy(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		language string
		enabled  string
		disabled string
		quit     string
	}{
		{
			language: "en",
			enabled:  "Type text to queue it for the next worker round; use /help for commands, /status for a snapshot, or /quit to stop after the current round.",
			disabled: "interactive input is disabled for this run because the initial task was read from stdin via --task -.",
			quit:     "quit requested; the run will stop after the current round.",
		},
		{
			language: "zh",
			enabled:  "运行中可直接输入补充文本；/help 查看命令，/status 查看状态，/quit 会在当前轮结束后停止。",
			disabled: "本次运行禁用交互输入，因为初始任务使用了 --task - 从 stdin 读取。",
			quit:     "已收到 /quit，请求会在当前轮结束后生效。",
		},
	} {
		if got := interactiveEnabledMessage(tc.language); got != tc.enabled {
			t.Fatalf("%s enabled = %q, want %q", tc.language, got, tc.enabled)
		}
		if got := interactiveDisabledMessage(tc.language); got != tc.disabled {
			t.Fatalf("%s disabled = %q, want %q", tc.language, got, tc.disabled)
		}
		if got := quitRequestedMessage(tc.language); got != tc.quit {
			t.Fatalf("%s quit = %q, want %q", tc.language, got, tc.quit)
		}
	}
}

func TestNewLineInputReportsReadError(t *testing.T) {
	t.Parallel()

	var reported error
	input := newLineInput(&errorReader{err: errors.New("boom")}, true, func(err error) {
		reported = err
	})
	lineInput, ok := input.(*lineInput)
	if !ok {
		t.Fatalf("interactive input type = %T, want *lineInput", input)
	}
	lineInput.wait()

	if reported == nil {
		t.Fatal("expected interactive input error to be reported")
	}
	if !strings.Contains(reported.Error(), "read interactive input") || !strings.Contains(reported.Error(), "boom") {
		t.Fatalf("reported error = %v", reported)
	}
}

func TestEventPrinterEscapesNewlinesInMessage(t *testing.T) {
	t.Parallel()

	var stderr bytes.Buffer
	printEvent := newEventPrinter(&stderr)
	printEvent(orchestrator.Event{
		Kind:    orchestrator.EventRoundStarted,
		RunID:   "run-1",
		Round:   2,
		Message: "line one\nline two",
	})

	got := stderr.String()
	if strings.Count(got, "\n") != 1 {
		t.Fatalf("event output should stay single-line, got %q", got)
	}
	if !strings.Contains(got, "message=line one\\nline two") {
		t.Fatalf("event output = %q", got)
	}
}

func TestRunMainPrintsInteractiveDisabledNoticeWhenTaskUsesStdin(t *testing.T) {
	t.Parallel()

	var stderr bytes.Buffer

	exitCode := runMain([]string{"run", "--cwd", t.TempDir(), "--task", "-"}, app{
		stdin:  strings.NewReader("通过 stdin 提供初始任务\n"),
		stdout: io.Discard,
		stderr: &stderr,
		run: func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error) {
			return orchestrator.Result{ExitCode: orchestrator.ExitCompleted}, nil
		},
		resolveCommand: func() (acp.CommandSpec, error) {
			return acp.CommandSpec{Path: "/tmp/codex-acp"}, nil
		},
	})

	if exitCode != int(orchestrator.ExitCompleted) {
		t.Fatalf("exit code = %d, want %d", exitCode, orchestrator.ExitCompleted)
	}
	if !strings.Contains(stderr.String(), "禁用交互输入") {
		t.Fatalf("stderr = %q, want interactive disabled notice", stderr.String())
	}
}
