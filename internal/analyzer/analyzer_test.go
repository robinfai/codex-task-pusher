package analyzer

import (
	"strings"
	"testing"

	"github.com/robinfai/codex-task-pusher/internal/acp"
)

func TestParseDecisionContinue(t *testing.T) {
	t.Parallel()

	decision, err := ParseDecision(`{"decision":"continue","completed":false,"reason":"still work left","next_prompt":"Implement the missing CLI wiring.","final_summary":""}`)
	if err != nil {
		t.Fatalf("ParseDecision returned error: %v", err)
	}

	if decision.Decision != DecisionContinue {
		t.Fatalf("decision = %q, want %q", decision.Decision, DecisionContinue)
	}

	if decision.NextPrompt != "Implement the missing CLI wiring." {
		t.Fatalf("next_prompt = %q", decision.NextPrompt)
	}
}

func TestParseDecisionRejectsContinueWithoutNextPrompt(t *testing.T) {
	t.Parallel()

	_, err := ParseDecision(`{"decision":"continue","completed":false,"reason":"still work left","next_prompt":"","final_summary":""}`)
	if err == nil {
		t.Fatal("ParseDecision succeeded, want error")
	}

	if !strings.Contains(err.Error(), "next_prompt") {
		t.Fatalf("error = %v, want mention of next_prompt", err)
	}
}

func TestParseDecisionRejectsStopWithoutFinalSummary(t *testing.T) {
	t.Parallel()

	_, err := ParseDecision(`{"decision":"stop","completed":true,"reason":"done","next_prompt":"","final_summary":""}`)
	if err == nil {
		t.Fatal("ParseDecision succeeded, want error")
	}

	if !strings.Contains(err.Error(), "final_summary") {
		t.Fatalf("error = %v, want mention of final_summary", err)
	}
}

func TestParseDecisionAcceptsJSONCodeFence(t *testing.T) {
	t.Parallel()

	decision, err := ParseDecision("```json\n{\"decision\":\"stop\",\"completed\":true,\"reason\":\"done\",\"next_prompt\":\"\",\"final_summary\":\"Finished.\"}\n```")
	if err != nil {
		t.Fatalf("ParseDecision returned error: %v", err)
	}

	if decision.Decision != DecisionStop || !decision.Completed {
		t.Fatalf("decision = %#v, want completed stop", decision)
	}
}

func TestParseDecisionAcceptsWrappedJSONWithExplanatoryText(t *testing.T) {
	t.Parallel()

	decision, err := ParseDecision("Analyzer result follows.\n```json\n{\"decision\":\"continue\",\"completed\":false,\"reason\":\"more work remains\",\"next_prompt\":\"Implement the next slice.\",\"final_summary\":\"\"}\n```\nUse the JSON above.")
	if err != nil {
		t.Fatalf("ParseDecision returned error: %v", err)
	}

	if decision.Decision != DecisionContinue {
		t.Fatalf("decision = %q, want %q", decision.Decision, DecisionContinue)
	}
	if decision.NextPrompt != "Implement the next slice." {
		t.Fatalf("next_prompt = %q", decision.NextPrompt)
	}
}

func TestParseDecisionSkipsUnrelatedJSONAndUsesValidDecisionObject(t *testing.T) {
	t.Parallel()

	text := `Metadata: {"kind":"note","status":"draft"}
Final decision:
{"decision":"stop","completed":true,"reason":"done","next_prompt":"","final_summary":"Finished."}`

	decision, err := ParseDecision(text)
	if err != nil {
		t.Fatalf("ParseDecision returned error: %v", err)
	}

	if decision.Decision != DecisionStop || !decision.Completed {
		t.Fatalf("decision = %#v, want completed stop", decision)
	}
}

func TestBuildPromptIncludesRoundContext(t *testing.T) {
	t.Parallel()

	prompt := BuildPrompt(RoundInput{
		OriginalTask:    "Build the CLI orchestrator.",
		Round:           2,
		WorkerResponse:  "I added the ACP transport, but the run command is not wired.",
		StopReason:      "end_turn",
		CWD:             "/tmp/project",
		LastUsage:       &acp.Usage{Used: 1200, Size: 258400},
		ToolCallSummary: []ToolCallSummary{{Title: "Run go test ./...", Status: "failed", Details: "undefined: Run"}},
	})

	for _, want := range []string{
		"Build the CLI orchestrator.",
		"Round: 2",
		"I added the ACP transport",
		"end_turn",
		"/tmp/project",
		"Run go test ./...",
		"undefined: Run",
	} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("prompt missing %q\n%s", want, prompt)
		}
	}
}

func TestBuildPromptIncludesLanguageConstraint(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		language string
		want     string
	}{
		{
			name:     "chinese",
			language: "zh",
			want:     "reason, next_prompt, and final_summary must be written in Chinese",
		},
		{
			name:     "english",
			language: "en",
			want:     "reason, next_prompt, and final_summary must be written in English",
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			prompt := BuildPrompt(RoundInput{
				OriginalTask:   "Build the CLI orchestrator.",
				Round:          1,
				WorkerResponse: "Waiting for the next step.",
				StopReason:     "end_turn",
				CWD:            "/tmp/project",
				Language:       tc.language,
			})

			if !strings.Contains(prompt, tc.want) {
				t.Fatalf("prompt missing %q\n%s", tc.want, prompt)
			}
		})
	}
}
