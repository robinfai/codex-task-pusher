package acp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestResolveCommandPrefersCodexACP(t *testing.T) {
	t.Parallel()

	cmd, err := ResolveCommand(func(name string) (string, error) {
		switch name {
		case "codex-acp":
			return "/tmp/codex-acp", nil
		default:
			return "", errors.New("unexpected lookup")
		}
	})
	if err != nil {
		t.Fatalf("ResolveCommand returned error: %v", err)
	}

	if cmd.Path != "/tmp/codex-acp" {
		t.Fatalf("path = %q, want /tmp/codex-acp", cmd.Path)
	}

	if len(cmd.Args) != 0 {
		t.Fatalf("args = %v, want none", cmd.Args)
	}
}

func TestResolveCommandFallsBackToNPX(t *testing.T) {
	t.Parallel()

	cmd, err := ResolveCommand(func(name string) (string, error) {
		switch name {
		case "codex-acp":
			return "", errors.New("not found")
		case "npx":
			return "/tmp/npx", nil
		default:
			return "", errors.New("unexpected lookup")
		}
	})
	if err != nil {
		t.Fatalf("ResolveCommand returned error: %v", err)
	}

	if cmd.Path != "/tmp/npx" {
		t.Fatalf("path = %q, want /tmp/npx", cmd.Path)
	}

	if got, want := strings.Join(cmd.Args, " "), "-y @zed-industries/codex-acp"; got != want {
		t.Fatalf("args = %q, want %q", got, want)
	}
}

func TestClientPromptCollectsStructuredTurn(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var raw bytes.Buffer
	client, err := Start(ctx, ClientOptions{
		Command:            helperCommand(t, "prompt"),
		RawLog:             &raw,
		PermissionStrategy: PermissionAutoApprove,
	})
	if err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	defer client.Close()

	if _, err := client.Initialize(ctx); err != nil {
		t.Fatalf("Initialize returned error: %v", err)
	}

	session, err := client.NewSession(ctx, NewSessionParams{CWD: "/tmp/project"})
	if err != nil {
		t.Fatalf("NewSession returned error: %v", err)
	}

	if err := ApplySessionSettings(ctx, client, *session, SessionSettings{
		Mode:            "auto",
		Model:           "gpt-5.4",
		ReasoningEffort: "high",
	}); err != nil {
		t.Fatalf("ApplySessionSettings returned error: %v", err)
	}

	turn, err := client.Prompt(ctx, session.ID, []ContentBlock{{Type: "text", Text: "Build the task pusher."}})
	if err != nil {
		t.Fatalf("Prompt returned error: %v", err)
	}

	if turn.StopReason != "end_turn" {
		t.Fatalf("stop reason = %q, want end_turn", turn.StopReason)
	}

	if turn.FinalText != "Implementation finished." {
		t.Fatalf("final text = %q", turn.FinalText)
	}

	if len(turn.ToolCalls) != 1 {
		t.Fatalf("tool calls = %d, want 1", len(turn.ToolCalls))
	}

	tool := turn.ToolCalls[0]
	if tool.Title != "Run go test ./..." {
		t.Fatalf("tool title = %q", tool.Title)
	}
	if tool.Status != "completed" {
		t.Fatalf("tool status = %q", tool.Status)
	}
	if turn.Usage == nil || turn.Usage.Used != 42 || turn.Usage.Size != 258400 {
		t.Fatalf("usage = %#v", turn.Usage)
	}

	rawLog := raw.String()
	for _, want := range []string{"session/update", "session/request_permission", "allow-once"} {
		if !strings.Contains(rawLog, want) {
			t.Fatalf("raw log missing %q\n%s", want, rawLog)
		}
	}
}

func TestClientSessionUpdatesCanBeObservedDuringPrompt(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := Start(ctx, ClientOptions{
		Command:            helperCommand(t, "prompt"),
		PermissionStrategy: PermissionAutoApprove,
	})
	if err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	defer client.Close()

	if _, err := client.Initialize(ctx); err != nil {
		t.Fatalf("Initialize returned error: %v", err)
	}

	session, err := client.NewSession(ctx, NewSessionParams{CWD: "/tmp/project"})
	if err != nil {
		t.Fatalf("NewSession returned error: %v", err)
	}

	subscriber, ok := any(client).(SessionUpdateSubscriber)
	if !ok {
		t.Fatal("client should implement SessionUpdateSubscriber")
	}

	cancelSub, updates := subscriber.SubscribeSessionUpdates(session.ID)
	defer cancelSub()

	turnCh := make(chan *TurnResult, 1)
	errCh := make(chan error, 1)
	go func() {
		turn, err := client.Prompt(ctx, session.ID, []ContentBlock{{Type: "text", Text: "Build the task pusher."}})
		if err != nil {
			errCh <- err
			return
		}
		turnCh <- turn
	}()

	var chunks []string
	deadline := time.After(2 * time.Second)
	for len(chunks) < 2 {
		select {
		case update := <-updates:
			chunk, ok := ExtractTextChunk(update.Payload)
			if ok {
				chunks = append(chunks, chunk)
			}
		case err := <-errCh:
			t.Fatalf("Prompt returned error: %v", err)
		case <-deadline:
			t.Fatalf("timed out waiting for streamed chunks; got %v", chunks)
		}
	}

	turn := <-turnCh
	if got, want := strings.Join(chunks, ""), "Implementation finished."; got != want {
		t.Fatalf("streamed chunks = %q, want %q", got, want)
	}
	if turn.FinalText != "Implementation finished." {
		t.Fatalf("final text = %q", turn.FinalText)
	}
}

func TestClientPromptCollectsUpdatesArrivingAfterPromptResponse(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := Start(ctx, ClientOptions{
		Command:            helperCommand(t, "prompt-response-first"),
		PermissionStrategy: PermissionAutoApprove,
	})
	if err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	defer client.Close()

	if _, err := client.Initialize(ctx); err != nil {
		t.Fatalf("Initialize returned error: %v", err)
	}

	session, err := client.NewSession(ctx, NewSessionParams{CWD: "/tmp/project"})
	if err != nil {
		t.Fatalf("NewSession returned error: %v", err)
	}

	turn, err := client.Prompt(ctx, session.ID, []ContentBlock{{Type: "text", Text: "Build the task pusher."}})
	if err != nil {
		t.Fatalf("Prompt returned error: %v", err)
	}

	if turn.FinalText != "Late final text." {
		t.Fatalf("final text = %q, want late update content", turn.FinalText)
	}
	if turn.Usage == nil || turn.Usage.Used != 7 || turn.Usage.Size != 99 {
		t.Fatalf("usage = %#v, want late usage update", turn.Usage)
	}
}

func TestClientSessionUpdatesCanBeObservedAfterPromptResponse(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := Start(ctx, ClientOptions{
		Command:            helperCommand(t, "prompt-response-first"),
		PermissionStrategy: PermissionAutoApprove,
	})
	if err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	defer client.Close()

	if _, err := client.Initialize(ctx); err != nil {
		t.Fatalf("Initialize returned error: %v", err)
	}

	session, err := client.NewSession(ctx, NewSessionParams{CWD: "/tmp/project"})
	if err != nil {
		t.Fatalf("NewSession returned error: %v", err)
	}

	subscriber, ok := any(client).(SessionUpdateSubscriber)
	if !ok {
		t.Fatal("client should implement SessionUpdateSubscriber")
	}

	cancelSub, updates := subscriber.SubscribeSessionUpdates(session.ID)
	defer cancelSub()

	turnCh := make(chan *TurnResult, 1)
	errCh := make(chan error, 1)
	go func() {
		turn, err := client.Prompt(ctx, session.ID, []ContentBlock{{Type: "text", Text: "Build the task pusher."}})
		if err != nil {
			errCh <- err
			return
		}
		turnCh <- turn
	}()

	var chunks []string
	deadline := time.After(2 * time.Second)
	for len(chunks) < 1 {
		select {
		case turn := <-turnCh:
			if turn.FinalText != "Late final text." {
				t.Fatalf("final text = %q, want late update content", turn.FinalText)
			}
			if turn.Usage == nil || turn.Usage.Used != 7 || turn.Usage.Size != 99 {
				t.Fatalf("usage = %#v, want late usage update", turn.Usage)
			}
		case update := <-updates:
			chunk, ok := ExtractTextChunk(update.Payload)
			if ok {
				chunks = append(chunks, chunk)
			}
		case err := <-errCh:
			t.Fatalf("Prompt returned error: %v", err)
		case <-deadline:
			t.Fatal("timed out waiting for late session updates")
		}
	}

	if got, want := strings.Join(chunks, ""), "Late final text."; got != want {
		t.Fatalf("streamed chunks = %q, want %q", got, want)
	}
}

func TestClientPromptDrainsUpdatesArrivingAfterQuietWindow(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := Start(ctx, ClientOptions{
		Command:            helperCommand(t, "prompt-response-after-quiet-window"),
		PermissionStrategy: PermissionAutoApprove,
	})
	if err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	defer client.Close()

	if _, err := client.Initialize(ctx); err != nil {
		t.Fatalf("Initialize returned error: %v", err)
	}

	session, err := client.NewSession(ctx, NewSessionParams{CWD: "/tmp/project"})
	if err != nil {
		t.Fatalf("NewSession returned error: %v", err)
	}

	turn, err := client.Prompt(ctx, session.ID, []ContentBlock{{Type: "text", Text: "Build the task pusher."}})
	if err != nil {
		t.Fatalf("Prompt returned error: %v", err)
	}

	if turn.FinalText != "Delayed completion." {
		t.Fatalf("final text = %q, want delayed completion text", turn.FinalText)
	}
	if len(turn.ToolCalls) != 1 {
		t.Fatalf("tool calls = %d, want 1", len(turn.ToolCalls))
	}
	if turn.ToolCalls[0].Details != "LATE PASS" {
		t.Fatalf("tool details = %q, want late tool output", turn.ToolCalls[0].Details)
	}
	if turn.Usage == nil || turn.Usage.Used != 55 || turn.Usage.Size != 144 {
		t.Fatalf("usage = %#v, want delayed usage update", turn.Usage)
	}
}

func TestClientPromptReturnsCollectedTurnWhenContextCanceledAfterResponse(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := Start(ctx, ClientOptions{
		Command:            helperCommand(t, "prompt-response-then-cancel"),
		PermissionStrategy: PermissionAutoApprove,
	})
	if err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	defer client.Close()

	if _, err := client.Initialize(ctx); err != nil {
		t.Fatalf("Initialize returned error: %v", err)
	}

	session, err := client.NewSession(ctx, NewSessionParams{CWD: "/tmp/project"})
	if err != nil {
		t.Fatalf("NewSession returned error: %v", err)
	}

	promptCtx, promptCancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		time.Sleep(10 * time.Millisecond)
		promptCancel()
		close(done)
	}()
	defer func() {
		<-done
	}()

	turn, err := client.Prompt(promptCtx, session.ID, []ContentBlock{{Type: "text", Text: "Build the task pusher."}})
	if err != nil {
		t.Fatalf("Prompt returned error: %v", err)
	}

	if turn.StopReason != "end_turn" {
		t.Fatalf("stop reason = %q, want end_turn", turn.StopReason)
	}
	if turn.FinalText != "Prompt already completed." {
		t.Fatalf("final text = %q", turn.FinalText)
	}
}

func TestClientInitializeIncludesAgentStderrWhenStreamCloses(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := Start(ctx, ClientOptions{
		Command:            helperCommand(t, "exit-immediately"),
		PermissionStrategy: PermissionAutoApprove,
	})
	if err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	defer client.Close()

	_, err = client.Initialize(ctx)
	if err == nil {
		t.Fatal("Initialize succeeded, want error")
	}

	for _, want := range []string{"agent stream closed", "helper exploded before initialize"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %q, want mention of %q", err.Error(), want)
		}
	}
}

func TestPublishUpdateDoesNotBlockOnSlowSubscriber(t *testing.T) {
	t.Parallel()

	slow := make(chan SessionUpdate, 1)
	slow <- SessionUpdate{SessionID: "session-1"}

	client := &Client{
		subs: map[int]subscription{
			1: {sessionID: "session-1", ch: slow},
		},
	}

	done := make(chan struct{})
	go func() {
		client.publishUpdate(SessionUpdate{
			SessionID: "session-1",
			Payload:   SessionUpdatePayload{Name: "assistant_message"},
		})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("publishUpdate blocked on a full subscriber channel")
	}
}

func TestSendRPCResponseDoesNotBlockWhenChannelIsFull(t *testing.T) {
	t.Parallel()

	ch := make(chan rpcResponse, 1)
	ch <- rpcResponse{Result: json.RawMessage(`{}`)}

	done := make(chan struct{})
	go func() {
		sendRPCResponse(ch, rpcResponse{Err: errors.New("late error")})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("sendRPCResponse blocked on a full channel")
	}
}

func TestFailPendingDoesNotBlockWhenResponseChannelIsFull(t *testing.T) {
	t.Parallel()

	ch := make(chan rpcResponse, 1)
	ch <- rpcResponse{Result: json.RawMessage(`{}`)}

	client := &Client{
		pending: map[string]chan rpcResponse{
			"1": ch,
		},
	}

	done := make(chan struct{})
	go func() {
		client.failPending(errors.New("stream closed"))
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("failPending blocked on a full channel")
	}
}

func TestUnsubscribeDoesNotCloseChannelHeldByPublisher(t *testing.T) {
	t.Parallel()

	client := &Client{
		subs: make(map[int]subscription),
	}

	subID, _ := client.subscribe("session-1")

	client.mu.Lock()
	sub := client.subs[subID]
	client.mu.Unlock()

	client.unsubscribe(subID)

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("send on unsubscribed channel should not panic: %v", r)
		}
	}()

	sub.ch <- SessionUpdate{SessionID: "session-1"}
}

func helperCommand(t *testing.T, scenario string) CommandSpec {
	t.Helper()

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	return CommandSpec{
		Path: exe,
		Args: []string{"-test.run=TestACPHelperProcess", "--"},
		Env: []string{
			"GO_WANT_ACP_HELPER=1",
			"ACP_HELPER_SCENARIO=" + scenario,
		},
	}
}

func TestACPHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_ACP_HELPER") != "1" {
		return
	}

	if os.Getenv("ACP_HELPER_SCENARIO") == "exit-immediately" {
		fmt.Fprintln(os.Stderr, "helper exploded before initialize")
		os.Exit(1)
	}

	if err := runACPHelper(os.Stdin, os.Stdout, os.Getenv("ACP_HELPER_SCENARIO")); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	os.Exit(0)
}

func runACPHelper(stdin io.Reader, stdout io.Writer, scenario string) error {
	reader := bufio.NewReader(stdin)
	writer := bufio.NewWriter(stdout)
	defer writer.Flush()

	configOptions := []map[string]any{
		{"id": "mode", "currentValue": "read-only", "options": []map[string]any{{"value": "read-only"}, {"value": "auto"}}},
		{"id": "model", "currentValue": "gpt-5.4", "options": []map[string]any{{"value": "gpt-5.4"}}},
		{"id": "reasoning_effort", "currentValue": "medium", "options": []map[string]any{{"value": "medium"}, {"value": "high"}}},
	}

	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}

		var msg map[string]any
		if err := json.Unmarshal(bytes.TrimSpace(line), &msg); err != nil {
			return fmt.Errorf("unmarshal incoming message: %w", err)
		}

		switch msg["method"] {
		case "initialize":
			if err := writeHelperMessage(writer, map[string]any{
				"jsonrpc": "2.0",
				"id":      msg["id"],
				"result": map[string]any{
					"protocolVersion": 1,
					"agentCapabilities": map[string]any{
						"sessionCapabilities": map[string]any{
							"close": map[string]any{},
						},
					},
				},
			}); err != nil {
				return err
			}
		case "session/new":
			params := msg["params"].(map[string]any)
			if _, ok := params["mcpServers"]; !ok {
				return fmt.Errorf("session/new missing required field mcpServers")
			}
			if servers, ok := params["mcpServers"].([]any); !ok || servers == nil {
				return fmt.Errorf("session/new mcpServers = %T, want empty array", params["mcpServers"])
			}

			if err := writeHelperMessage(writer, map[string]any{
				"jsonrpc": "2.0",
				"id":      msg["id"],
				"result": map[string]any{
					"sessionId":      "session-1",
					"configOptions":  configOptions,
					"modes":          map[string]any{"currentModeId": "read-only", "availableModes": []map[string]any{{"id": "read-only"}, {"id": "auto"}}},
					"availableModes": []map[string]any{{"id": "read-only"}, {"id": "auto"}},
				},
			}); err != nil {
				return err
			}
		case "session/set_config_option":
			params := msg["params"].(map[string]any)
			configID := params["configId"].(string)
			value := params["value"].(string)
			for _, opt := range configOptions {
				if opt["id"] == configID {
					opt["currentValue"] = value
				}
			}
			if err := writeHelperMessage(writer, map[string]any{
				"jsonrpc": "2.0",
				"id":      msg["id"],
				"result": map[string]any{
					"configOptions": configOptions,
				},
			}); err != nil {
				return err
			}
		case "session/set_mode":
			if err := writeHelperMessage(writer, map[string]any{
				"jsonrpc": "2.0",
				"id":      msg["id"],
				"result":  map[string]any{},
			}); err != nil {
				return err
			}
		case "session/close":
			if err := writeHelperMessage(writer, map[string]any{
				"jsonrpc": "2.0",
				"id":      msg["id"],
				"result":  map[string]any{},
			}); err != nil {
				return err
			}
		case "session/prompt":
			if scenario != "prompt" && scenario != "prompt-response-first" && scenario != "prompt-response-then-cancel" && scenario != "prompt-response-after-quiet-window" {
				return fmt.Errorf("unsupported helper scenario %q", scenario)
			}

			if scenario == "prompt-response-then-cancel" {
				if err := writeHelperMessage(writer, map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "session-1",
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content": map[string]any{
								"type": "text",
								"text": "Prompt already completed.",
							},
						},
					},
				}); err != nil {
					return err
				}
				if err := writeHelperMessage(writer, map[string]any{
					"jsonrpc": "2.0",
					"id":      msg["id"],
					"result": map[string]any{
						"stopReason": "end_turn",
					},
				}); err != nil {
					return err
				}
				continue
			}

			if scenario == "prompt-response-first" {
				if err := writeHelperMessage(writer, map[string]any{
					"jsonrpc": "2.0",
					"id":      msg["id"],
					"result": map[string]any{
						"stopReason": "end_turn",
					},
				}); err != nil {
					return err
				}

				time.Sleep(20 * time.Millisecond)
				for _, update := range []map[string]any{
					{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": "session-1",
							"update": map[string]any{
								"sessionUpdate": "agent_message_chunk",
								"content": map[string]any{
									"type": "text",
									"text": "Late final text.",
								},
							},
						},
					},
					{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": "session-1",
							"update": map[string]any{
								"sessionUpdate": "usage_update",
								"used":          7,
								"size":          99,
							},
						},
					},
				} {
					if err := writeHelperMessage(writer, update); err != nil {
						return err
					}
				}
				continue
			}

			if scenario == "prompt-response-after-quiet-window" {
				if err := writeHelperMessage(writer, map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "session-1",
						"update": map[string]any{
							"sessionUpdate": "tool_call",
							"toolCallId":    "call-1",
							"title":         "Run delayed command",
							"kind":          "execute",
							"status":        "pending",
						},
					},
				}); err != nil {
					return err
				}

				if err := writeHelperMessage(writer, map[string]any{
					"jsonrpc": "2.0",
					"id":      msg["id"],
					"result": map[string]any{
						"stopReason": "end_turn",
					},
				}); err != nil {
					return err
				}

				time.Sleep(promptUpdateQuietPeriod + 40*time.Millisecond)
				for _, update := range []map[string]any{
					{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": "session-1",
							"update": map[string]any{
								"sessionUpdate": "tool_call_update",
								"toolCallId":    "call-1",
								"status":        "completed",
								"rawOutput": map[string]any{
									"formatted_output": "LATE PASS",
									"exit_code":        0,
								},
							},
						},
					},
					{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": "session-1",
							"update": map[string]any{
								"sessionUpdate": "agent_message_chunk",
								"content": map[string]any{
									"type": "text",
									"text": "Delayed completion.",
								},
							},
						},
					},
					{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": "session-1",
							"update": map[string]any{
								"sessionUpdate": "usage_update",
								"used":          55,
								"size":          144,
							},
						},
					},
				} {
					if err := writeHelperMessage(writer, update); err != nil {
						return err
					}
				}
				continue
			}

			if err := writeHelperMessage(writer, map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": "session-1",
					"update": map[string]any{
						"sessionUpdate": "tool_call",
						"toolCallId":    "call-1",
						"title":         "Run go test ./...",
						"kind":          "execute",
						"status":        "pending",
					},
				},
			}); err != nil {
				return err
			}

			if err := writeHelperMessage(writer, map[string]any{
				"jsonrpc": "2.0",
				"id":      99,
				"method":  "session/request_permission",
				"params": map[string]any{
					"sessionId": "session-1",
					"toolCall": map[string]any{
						"toolCallId": "call-1",
					},
					"options": []map[string]any{
						{"optionId": "allow-once", "name": "Allow once", "kind": "allow_once"},
						{"optionId": "reject-once", "name": "Reject once", "kind": "reject_once"},
					},
				},
			}); err != nil {
				return err
			}

			responseLine, err := reader.ReadBytes('\n')
			if err != nil {
				return err
			}

			var permissionResp map[string]any
			if err := json.Unmarshal(bytes.TrimSpace(responseLine), &permissionResp); err != nil {
				return fmt.Errorf("unmarshal permission response: %w", err)
			}

			result := permissionResp["result"].(map[string]any)
			outcome := result["outcome"].(map[string]any)
			if outcome["optionId"] != "allow-once" {
				return fmt.Errorf("permission option = %v, want allow-once", outcome["optionId"])
			}

			for _, update := range []map[string]any{
				{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "session-1",
						"update": map[string]any{
							"sessionUpdate": "tool_call_update",
							"toolCallId":    "call-1",
							"status":        "completed",
							"rawOutput": map[string]any{
								"formatted_output": "PASS",
								"exit_code":        0,
							},
						},
					},
				},
				{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "session-1",
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content": map[string]any{
								"type": "text",
								"text": "Implementation ",
							},
						},
					},
				},
				{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "session-1",
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content": map[string]any{
								"type": "text",
								"text": "finished.",
							},
						},
					},
				},
				{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "session-1",
						"update": map[string]any{
							"sessionUpdate": "usage_update",
							"used":          42,
							"size":          258400,
						},
					},
				},
			} {
				if err := writeHelperMessage(writer, update); err != nil {
					return err
				}
			}

			if err := writeHelperMessage(writer, map[string]any{
				"jsonrpc": "2.0",
				"id":      msg["id"],
				"result": map[string]any{
					"stopReason": "end_turn",
				},
			}); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unexpected method %v", msg["method"])
		}
	}
}

func writeHelperMessage(writer *bufio.Writer, payload map[string]any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	if _, err := writer.Write(data); err != nil {
		return err
	}
	if err := writer.WriteByte('\n'); err != nil {
		return err
	}
	return writer.Flush()
}

func TestHelperCommandUsesCurrentTestBinary(t *testing.T) {
	t.Parallel()

	cmd := helperCommand(t, "prompt")
	if filepath.Base(cmd.Path) == "" {
		t.Fatalf("command path = %q", cmd.Path)
	}
}
