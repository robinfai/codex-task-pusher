package analyzer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/robinfai/codex-task-pusher/internal/acp"
)

const (
	DecisionContinue = "continue"
	DecisionStop     = "stop"
)

type ToolCallSummary struct {
	Title   string `json:"title"`
	Status  string `json:"status"`
	Details string `json:"details,omitempty"`
}

type RoundInput struct {
	OriginalTask    string
	Round           int
	WorkerResponse  string
	StopReason      string
	CWD             string
	Language        string
	LastUsage       *acp.Usage
	ToolCallSummary []ToolCallSummary
}

type RetryInput struct {
	OriginalTask   string
	Round          int
	ParseError     string
	PreviousOutput string
}

type Decision struct {
	Decision     string `json:"decision"`
	Completed    bool   `json:"completed"`
	Reason       string `json:"reason"`
	NextPrompt   string `json:"next_prompt"`
	FinalSummary string `json:"final_summary"`
}

func BuildPrompt(input RoundInput) string {
	var b strings.Builder

	b.WriteString("You are a blank Codex analyzer. Decide whether the worker Codex should continue.\n")
	b.WriteString("Return JSON only with fields decision, completed, reason, next_prompt, final_summary.\n")
	b.WriteString("Rules:\n")
	b.WriteString("- decision must be continue or stop\n")
	b.WriteString("- continue requires a non-empty next_prompt and empty final_summary\n")
	b.WriteString("- stop requires a non-empty final_summary and empty next_prompt\n")
	b.WriteString("- completed should be true only when the user task is finished\n")
	if languageRule := promptLanguageRule(input.Language); languageRule != "" {
		fmt.Fprintf(&b, "- %s\n", languageRule)
	}
	b.WriteString("\n")

	fmt.Fprintf(&b, "Original Task: %s\n", input.OriginalTask)
	fmt.Fprintf(&b, "Round: %d\n", input.Round)
	fmt.Fprintf(&b, "Working Directory: %s\n", input.CWD)
	fmt.Fprintf(&b, "Stop Reason: %s\n", input.StopReason)
	if input.LastUsage != nil {
		fmt.Fprintf(&b, "Usage: used=%d size=%d\n", input.LastUsage.Used, input.LastUsage.Size)
	}

	b.WriteString("\nLatest Worker Response:\n")
	b.WriteString(input.WorkerResponse)
	b.WriteString("\n\nTool Calls:\n")
	if len(input.ToolCallSummary) == 0 {
		b.WriteString("- none\n")
	} else {
		for _, tool := range input.ToolCallSummary {
			fmt.Fprintf(&b, "- %s [%s]", tool.Title, tool.Status)
			if tool.Details != "" {
				fmt.Fprintf(&b, ": %s", tool.Details)
			}
			b.WriteString("\n")
		}
	}

	return b.String()
}

func BuildRetryPrompt(input RetryInput) string {
	var b strings.Builder

	b.WriteString("You previously returned an analyzer decision that could not be parsed.\n")
	b.WriteString("Return JSON only with fields decision, completed, reason, next_prompt, final_summary.\n")
	b.WriteString("Rules:\n")
	b.WriteString("- decision must be continue or stop\n")
	b.WriteString("- continue requires a non-empty next_prompt and empty final_summary\n")
	b.WriteString("- stop requires a non-empty final_summary and empty next_prompt\n")
	b.WriteString("- completed should be true only when the user task is finished\n")
	b.WriteString("- if you are uncertain, choose stop with completed=false instead of inventing unsupported fields\n\n")

	fmt.Fprintf(&b, "Original Task: %s\n", input.OriginalTask)
	fmt.Fprintf(&b, "Round: %d\n", input.Round)
	fmt.Fprintf(&b, "Parse Error: %s\n\n", input.ParseError)
	b.WriteString("Previous Analyzer Output:\n")
	b.WriteString(input.PreviousOutput)
	b.WriteString("\n")

	return b.String()
}

func promptLanguageRule(language string) string {
	switch strings.TrimSpace(language) {
	case "zh":
		return "reason, next_prompt, and final_summary must be written in Chinese"
	case "en":
		return "reason, next_prompt, and final_summary must be written in English"
	default:
		return ""
	}
}

func ParseDecision(text string) (Decision, error) {
	candidates := decisionJSONCandidates(text)
	var parseErr error
	for _, candidate := range candidates {
		decision, err := parseDecisionJSON(candidate)
		if err == nil {
			return decision, nil
		}
		if parseErr == nil {
			parseErr = err
		}
	}
	if parseErr != nil {
		return Decision{}, parseErr
	}
	return Decision{}, fmt.Errorf("parse analyzer decision JSON: no JSON object found")
}

func parseDecisionJSON(text string) (Decision, error) {
	var decision Decision
	if err := json.Unmarshal([]byte(text), &decision); err != nil {
		return Decision{}, fmt.Errorf("parse analyzer decision JSON: %w", err)
	}

	switch decision.Decision {
	case DecisionContinue:
		if strings.TrimSpace(decision.NextPrompt) == "" {
			return Decision{}, fmt.Errorf("continue decision requires next_prompt")
		}
		if strings.TrimSpace(decision.FinalSummary) != "" {
			return Decision{}, fmt.Errorf("continue decision must not include final_summary")
		}
	case DecisionStop:
		if strings.TrimSpace(decision.FinalSummary) == "" {
			return Decision{}, fmt.Errorf("stop decision requires final_summary")
		}
		if strings.TrimSpace(decision.NextPrompt) != "" {
			return Decision{}, fmt.Errorf("stop decision must not include next_prompt")
		}
	default:
		return Decision{}, fmt.Errorf("unsupported decision %q", decision.Decision)
	}

	if strings.TrimSpace(decision.Reason) == "" {
		return Decision{}, fmt.Errorf("decision requires reason")
	}
	return decision, nil
}

func decisionJSONCandidates(text string) []string {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return nil
	}

	candidates := make([]string, 0, 4)
	appendCandidate := func(candidate string) {
		candidate = strings.TrimSpace(candidate)
		if candidate == "" {
			return
		}
		for _, existing := range candidates {
			if existing == candidate {
				return
			}
		}
		candidates = append(candidates, candidate)
	}

	appendCandidate(trimmed)
	if fenced := extractFencedJSON(trimmed); fenced != "" {
		appendCandidate(fenced)
	}
	for _, candidate := range extractJSONObjects(trimmed) {
		appendCandidate(candidate)
	}
	return candidates
}

func extractFencedJSON(text string) string {
	start := strings.Index(text, "```")
	if start < 0 {
		return ""
	}

	rest := text[start:]
	lines := strings.Split(rest, "\n")
	if len(lines) < 2 {
		return ""
	}
	if !strings.HasPrefix(lines[0], "```") {
		return ""
	}

	for i := 1; i < len(lines); i++ {
		if strings.TrimSpace(lines[i]) == "```" {
			return strings.TrimSpace(strings.Join(lines[1:i], "\n"))
		}
	}

	return strings.TrimSpace(strings.Join(lines[1:], "\n"))
}

func extractJSONObjects(text string) []string {
	var candidates []string
	for start := 0; start < len(text); start++ {
		if text[start] != '{' {
			continue
		}

		decoder := json.NewDecoder(bytes.NewBufferString(text[start:]))
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			continue
		}
		candidate := strings.TrimSpace(string(raw))
		if strings.HasPrefix(candidate, "{") {
			candidates = append(candidates, candidate)
		}
	}
	return candidates
}
