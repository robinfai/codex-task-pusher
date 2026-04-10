package ui

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/robinfai/codex-task-pusher/internal/orchestrator"
)

func waitForRenderFlush() {
	time.Sleep(140 * time.Millisecond)
}

func TestLiveModeFallsBackToPlainWithoutTTY(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	renderer := NewRenderer(&out, Config{
		Mode:     ModeLive,
		Language: "en",
		IsTTY:    false,
		Styled:   false,
		Width:    40,
	})

	if renderer.Mode() != ModePlain {
		t.Fatalf("mode = %q, want %q", renderer.Mode(), ModePlain)
	}
	if !strings.Contains(out.String(), "warning") {
		t.Fatalf("output = %q, want fallback warning", out.String())
	}
}

func TestPlainRendererWritesHumanReadableProgress(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	renderer := NewRenderer(&out, Config{
		Mode:     ModePlain,
		Language: "en",
		IsTTY:    false,
		Styled:   false,
		Width:    60,
	})

	renderer.HandleEvent(orchestrator.Event{Kind: orchestrator.EventRoundStarted, Round: 2, Preview: "Finish the CLI wiring."})
	renderer.HandleEvent(orchestrator.Event{Kind: orchestrator.EventWorkerTurnCompleted, Round: 2, StopReason: "end_turn", Preview: "Worker completed the main slice."})
	renderer.HandleEvent(orchestrator.Event{Kind: orchestrator.EventAnalyzerDecision, Round: 2, Decision: "continue", Reason: "One more polish step remains.", NextActionPreview: "Tighten the renderer output."})
	renderer.HandleEvent(orchestrator.Event{Kind: orchestrator.EventRunFinished, Completed: true, Preview: "Finished.", StateDir: "/tmp/run-1"})

	got := out.String()
	for _, want := range []string{
		"Round 2 started: Finish the CLI wiring.",
		"Worker completed (end_turn): Worker completed the main slice.",
		"Analyzer decided to continue: One more polish step remains.",
		"Next: Tighten the renderer output.",
		"Run finished: completed.",
		"State dir: /tmp/run-1",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("output missing %q\n%s", want, got)
		}
	}
	if strings.Contains(got, "Finished.") {
		t.Fatalf("output should not include the full final summary in default mode:\n%s", got)
	}

	if strings.Contains(got, "[round_started]") {
		t.Fatalf("output should not expose raw event encoding:\n%s", got)
	}
}

func TestPlainRendererOutputsWorkerAssistantMessagesAndAnalyzerSummary(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	renderer := NewRenderer(&out, Config{
		Mode:     ModePlain,
		Language: "en",
		IsTTY:    false,
		Styled:   false,
		Width:    80,
	})

	renderer.HandleEvent(orchestrator.Event{
		Kind:          orchestrator.EventWorkerTurnCompleted,
		StopReason:    "end_turn",
		Preview:       "Implemented the worker output. Still polishing the analyzer path.",
		AssistantRole: "worker",
		FullMessage:   "Implemented the worker output.\nStill polishing the analyzer path.",
	})
	renderer.HandleEvent(orchestrator.Event{
		Kind:              orchestrator.EventAnalyzerDecision,
		Decision:          "continue",
		Reason:            "One more polish step remains.",
		NextActionPreview: "Tighten the renderer output.",
		AssistantRole:     "analyzer",
		FullMessage:       "{\"decision\":\"continue\",\n\"reason\":\"One more polish step remains.\"}",
	})

	got := out.String()
	for _, want := range []string{
		"Worker assistant:",
		"Implemented the worker output.",
		"Still polishing the analyzer path.",
		"Worker completed (end_turn): Implemented the worker output. Still polishing the analyzer path.",
		"Analyzer decided to continue: One more polish step remains.",
		"Next: Tighten the renderer output.",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("output missing %q\n%s", want, got)
		}
	}
	for _, unwanted := range []string{
		"Analyzer assistant:",
		"{\"decision\":\"continue\",",
		"\"reason\":\"One more polish step remains.\"}",
	} {
		if strings.Contains(got, unwanted) {
			t.Fatalf("output should suppress analyzer JSON by default, found %q\n%s", unwanted, got)
		}
	}
}

func TestPlainRendererDebouncesWorkerStreamingIntoContinuousBody(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	renderer := NewRenderer(&out, Config{
		Mode:     ModePlain,
		Language: "en",
		IsTTY:    false,
		Styled:   false,
		Width:    80,
	})

	renderer.HandleEvent(orchestrator.Event{
		Kind:    orchestrator.EventWorkerStarted,
		RunID:   "run-1",
		Round:   2,
		Phase:   "worker",
		Preview: "Implement the renderer",
	})
	renderer.HandleEvent(orchestrator.Event{Kind: orchestrator.EventWorkerMessageDelta, Round: 2, Message: "Inspecting orchestrator "})
	renderer.HandleEvent(orchestrator.Event{Kind: orchestrator.EventWorkerMessageDelta, Round: 2, Message: "event flow"})

	if out.Len() != 0 {
		t.Fatalf("worker body should wait for debounce flush, got output:\n%s", out.String())
	}

	waitForRenderFlush()

	got := out.String()
	if !strings.Contains(got, "Inspecting orchestrator event flow") {
		t.Fatalf("output missing debounced worker body\n%s", got)
	}
	if strings.Contains(got, "Worker streaming:") {
		t.Fatalf("output should not use worker streaming labels\n%s", got)
	}
}

func TestWorkerCompletedDoesNotRepeatFullWorkerBodyAfterStreaming(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	renderer := NewRenderer(&out, Config{
		Mode:     ModePlain,
		Language: "en",
		IsTTY:    false,
		Styled:   false,
		Width:    80,
	})

	renderer.HandleEvent(orchestrator.Event{
		Kind:    orchestrator.EventWorkerMessageDelta,
		Round:   2,
		Message: "Implemented the worker output.",
	})
	renderer.HandleEvent(orchestrator.Event{
		Kind:          orchestrator.EventWorkerTurnCompleted,
		Round:         2,
		StopReason:    "end_turn",
		Preview:       "Implemented the worker output. Still polishing the analyzer path.",
		AssistantRole: "worker",
		FullMessage:   "Implemented the worker output.\nStill polishing the analyzer path.",
	})

	got := out.String()
	if strings.Contains(got, "Worker assistant:") {
		t.Fatalf("worker full-message block should be suppressed after streaming\n%s", got)
	}
	if !strings.Contains(got, "Worker completed (end_turn): Implemented the worker output. Still polishing the analyzer path.") {
		t.Fatalf("worker completion summary missing\n%s", got)
	}
}

func TestLiveRendererAppendsContinuousWorkerBodyBelowHeader(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	renderer := NewRenderer(&out, Config{
		Mode:     ModeLive,
		Language: "en",
		IsTTY:    true,
		Styled:   true,
		Width:    80,
	})

	renderer.HandleEvent(orchestrator.Event{
		Kind:             orchestrator.EventWorkerStarted,
		RunID:            "run-1",
		Round:            3,
		Phase:            "worker",
		Preview:          "Implement the renderer",
		StateDir:         "/tmp/run-1",
		Elapsed:          42 * time.Second,
		QueuedInputCount: 2,
	})
	renderer.HandleEvent(orchestrator.Event{
		Kind:    orchestrator.EventWorkerMessageDelta,
		RunID:   "run-1",
		Round:   3,
		Phase:   "worker",
		Message: "Streaming the latest worker line",
	})
	waitForRenderFlush()

	got := out.String()
	if !strings.Contains(got, "Streaming the latest worker line") {
		t.Fatalf("live output missing worker body\n%s", got)
	}
	if strings.Contains(got, "Worker streaming:") {
		t.Fatalf("live output should not use worker streaming labels\n%s", got)
	}
	if !strings.Contains(got, "\x1b[1;33mRun:\x1b[0m run-1") {
		t.Fatalf("live output missing header redraw\n%s", got)
	}
}

func TestRendererPrintHelpUsesUnifiedInteractionCopy(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	renderer := NewRenderer(&out, Config{
		Mode:     ModePlain,
		Language: "en",
		IsTTY:    false,
		Styled:   false,
		Width:    80,
	})

	renderer.PrintHelp()

	got := out.String()
	if !strings.Contains(got, "Commands: /help /status /quit. Text is queued for the next worker round.") {
		t.Fatalf("help output = %q", got)
	}
}

func TestClampPreviewPreservesRunesAndFlattensWhitespace(t *testing.T) {
	t.Parallel()

	got := clampPreview("你好\n世界🙂 renderer", 8)

	if strings.Contains(got, "\n") {
		t.Fatalf("preview = %q, want single line", got)
	}
	if strings.Contains(got, "�") {
		t.Fatalf("preview = %q, should not contain replacement rune", got)
	}
	if !strings.HasSuffix(got, "...") {
		t.Fatalf("preview = %q, want ellipsis for truncation", got)
	}
}

func TestLiveRendererRefreshesStatusHeader(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	renderer := NewRenderer(&out, Config{
		Mode:     ModeLive,
		Language: "en",
		IsTTY:    true,
		Styled:   true,
		Width:    80,
	})

	renderer.HandleEvent(orchestrator.Event{
		Kind:             orchestrator.EventWorkerStarted,
		RunID:            "run-1",
		Round:            3,
		Phase:            "worker",
		Preview:          "Implement the renderer",
		StateDir:         "/tmp/run-1",
		Elapsed:          42 * time.Second,
		QueuedInputCount: 2,
	})

	got := out.String()
	for _, want := range []string{
		"\x1b[1;33mRun:\x1b[0m run-1",
		"\x1b[1;33mRound:\x1b[0m 3",
		"\x1b[1;33mPhase:\x1b[0m \x1b[1;36mworker\x1b[0m",
		"\x1b[1;33mQueued:\x1b[0m \x1b[1;32m2\x1b[0m",
		"\x1b[2mState:\x1b[0m /tmp/run-1",
		"\x1b[1;33mHint:\x1b[0m Implement the renderer",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("live output missing %q\n%s", want, got)
		}
	}
}

func TestVerboseRunFinishedIncludesSummaryPreview(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	renderer := NewRenderer(&out, Config{
		Mode:     ModePlain,
		Language: "en",
		Verbose:  true,
		IsTTY:    false,
		Styled:   false,
		Width:    80,
	})

	renderer.HandleEvent(orchestrator.Event{
		Kind:      orchestrator.EventRunFinished,
		Completed: true,
		Preview:   "Finished the renderer integration and quit flow.",
		StateDir:  "/tmp/run-1",
	})

	got := out.String()
	if !strings.Contains(got, "Summary: Finished the renderer integration and quit flow.") {
		t.Fatalf("verbose output missing final summary preview:\n%s", got)
	}
}
