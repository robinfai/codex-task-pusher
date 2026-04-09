package acp

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

func TestRealCodexACPSmoke(t *testing.T) {
	if os.Getenv("CODEX_TASK_PUSHER_SMOKE") != "1" {
		t.Skip("set CODEX_TASK_PUSHER_SMOKE=1 to run the real Codex ACP smoke test")
	}

	cmd, err := ResolveDefaultCommand()
	if err != nil {
		t.Fatalf("ResolveDefaultCommand returned error: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	client, err := Start(ctx, ClientOptions{
		Command:            cmd,
		PermissionStrategy: PermissionAutoReject,
	})
	if err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	defer client.Close()

	if _, err := client.Initialize(ctx); err != nil {
		t.Fatalf("Initialize returned error: %v", err)
	}

	session, err := client.NewSession(ctx, NewSessionParams{CWD: t.TempDir()})
	if err != nil {
		t.Fatalf("NewSession returned error: %v", err)
	}

	if err := ApplySessionSettings(ctx, client, *session, SessionSettings{Mode: "read-only"}); err != nil {
		t.Fatalf("ApplySessionSettings returned error: %v", err)
	}

	turn, err := client.Prompt(ctx, session.ID, []ContentBlock{{
		Type: "text",
		Text: `Reply with JSON only: {"decision":"stop","completed":true,"reason":"smoke","next_prompt":"","final_summary":"smoke"}`,
	}})
	if err != nil {
		t.Fatalf("Prompt returned error: %v", err)
	}

	if !strings.Contains(turn.FinalText, `"decision":"stop"`) {
		t.Fatalf("unexpected smoke output: %q", turn.FinalText)
	}
}
