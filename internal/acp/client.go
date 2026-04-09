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
	"os/exec"
	"strings"
	"sync"
	"time"
)

type CommandSpec struct {
	Path string
	Args []string
	Env  []string
}

type ClientOptions struct {
	Command            CommandSpec
	RawLog             io.Writer
	PermissionStrategy PermissionStrategy
}

type PermissionStrategy int

const (
	PermissionAutoApprove PermissionStrategy = iota
	PermissionAutoReject
)

type Client struct {
	cmd                *exec.Cmd
	stdin              io.WriteCloser
	rawLog             io.Writer
	permissionStrategy PermissionStrategy
	stderrTail         *tailBuffer

	writeMu sync.Mutex

	mu       sync.Mutex
	nextID   int64
	pending  map[string]chan rpcResponse
	subs     map[int]subscription
	subSeq   int
	initInfo InitializeResult

	readDone   chan struct{}
	readErr    error
	stderrDone chan struct{}
}

type tailBuffer struct {
	mu    sync.Mutex
	limit int
	data  []byte
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	if b == nil || len(p) == 0 {
		return len(p), nil
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.limit <= 0 {
		return len(p), nil
	}

	if len(p) >= b.limit {
		b.data = append(b.data[:0], p[len(p)-b.limit:]...)
		return len(p), nil
	}

	total := len(b.data) + len(p)
	if total > b.limit {
		drop := total - b.limit
		b.data = append(b.data[:0], b.data[drop:]...)
	}
	b.data = append(b.data, p...)
	return len(p), nil
}

func (b *tailBuffer) String() string {
	if b == nil {
		return ""
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	return string(append([]byte(nil), b.data...))
}

type subscription struct {
	sessionID string
	ch        chan sessionUpdateEnvelope
}

type sessionUpdateEnvelope struct {
	SessionID string
	Update    sessionUpdatePayload
}

type sessionUpdatePayload struct {
	SessionUpdate string          `json:"sessionUpdate"`
	ToolCallID    string          `json:"toolCallId,omitempty"`
	Title         string          `json:"title,omitempty"`
	Kind          string          `json:"kind,omitempty"`
	Status        string          `json:"status,omitempty"`
	Content       json.RawMessage `json:"content,omitempty"`
	RawInput      json.RawMessage `json:"rawInput,omitempty"`
	RawOutput     json.RawMessage `json:"rawOutput,omitempty"`
	Used          int             `json:"used,omitempty"`
	Size          int             `json:"size,omitempty"`
}

type sessionUpdateParams struct {
	SessionID string               `json:"sessionId"`
	Update    sessionUpdatePayload `json:"update"`
}

type promptResponse struct {
	StopReason string `json:"stopReason"`
}

type rpcResponse struct {
	Result json.RawMessage
	Error  *rpcError
	Err    error
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

const (
	promptUpdateQuietPeriod = 50 * time.Millisecond
	// ACP can emit trailing session/update messages after the prompt RPC result.
	// Wait for a bounded post-response drain window, while also requiring a
	// final quiet period since the last trailing update before returning.
	promptResponseDrainPeriod = 3 * promptUpdateQuietPeriod
	maxAgentStderrBytes       = 8 * 1024
)

func (e *rpcError) Error() string {
	return fmt.Sprintf("rpc error %d: %s", e.Code, e.Message)
}

func Start(ctx context.Context, opts ClientOptions) (*Client, error) {
	if opts.Command.Path == "" {
		return nil, fmt.Errorf("command path is required")
	}

	cmd := exec.CommandContext(ctx, opts.Command.Path, opts.Command.Args...)
	cmd.Env = append(os.Environ(), opts.Command.Env...)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("create stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("create stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("create stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start agent command: %w", err)
	}

	client := &Client{
		cmd:                cmd,
		stdin:              stdin,
		rawLog:             opts.RawLog,
		permissionStrategy: opts.PermissionStrategy,
		stderrTail:         &tailBuffer{limit: maxAgentStderrBytes},
		pending:            make(map[string]chan rpcResponse),
		subs:               make(map[int]subscription),
		readDone:           make(chan struct{}),
		stderrDone:         make(chan struct{}),
	}

	go client.readLoop(stdout)
	go client.readStderr(stderr)

	return client, nil
}

func ResolveDefaultCommand() (CommandSpec, error) {
	return ResolveCommand(exec.LookPath)
}

func ResolveCommand(lookPath func(string) (string, error)) (CommandSpec, error) {
	if path, err := lookPath("codex-acp"); err == nil {
		return CommandSpec{Path: path}, nil
	}

	npx, err := lookPath("npx")
	if err != nil {
		return CommandSpec{}, fmt.Errorf("find codex-acp or npx: %w", err)
	}

	return CommandSpec{
		Path: npx,
		Args: []string{"-y", "@zed-industries/codex-acp"},
	}, nil
}

func (c *Client) Close() error {
	if c.stdin != nil {
		_ = c.stdin.Close()
	}
	<-c.readDone
	if err := c.cmd.Wait(); err != nil {
		return err
	}
	if c.stderrDone != nil {
		<-c.stderrDone
	}
	return c.readErr
}

func (c *Client) Initialize(ctx context.Context) (*InitializeResult, error) {
	var result InitializeResult
	if err := c.call(ctx, "initialize", map[string]any{
		"protocolVersion": 1,
		"clientCapabilities": map[string]any{
			"fs":       map[string]bool{},
			"terminal": false,
		},
		"clientInfo": map[string]any{
			"name":    "codex-task-pusher",
			"version": "0.1.0",
		},
	}, &result); err != nil {
		return nil, err
	}

	c.mu.Lock()
	c.initInfo = result
	c.mu.Unlock()

	return &result, nil
}

func (c *Client) NewSession(ctx context.Context, req NewSessionParams) (*SessionInfo, error) {
	if req.MCPServers == nil {
		req.MCPServers = []any{}
	}

	var result struct {
		SessionID     string         `json:"sessionId"`
		ConfigOptions []ConfigOption `json:"configOptions,omitempty"`
		Modes         *ModesState    `json:"modes,omitempty"`
	}
	if err := c.call(ctx, "session/new", req, &result); err != nil {
		return nil, err
	}

	return &SessionInfo{
		ID:            result.SessionID,
		ConfigOptions: result.ConfigOptions,
		Modes:         result.Modes,
	}, nil
}

func (c *Client) SetConfigOption(ctx context.Context, sessionID, configID, value string) error {
	var result struct {
		ConfigOptions []ConfigOption `json:"configOptions"`
	}
	return c.call(ctx, "session/set_config_option", map[string]any{
		"sessionId": sessionID,
		"configId":  configID,
		"value":     value,
	}, &result)
}

func (c *Client) SetMode(ctx context.Context, sessionID, mode string) error {
	var result map[string]any
	return c.call(ctx, "session/set_mode", map[string]any{
		"sessionId": sessionID,
		"modeId":    mode,
	}, &result)
}

func (c *Client) Prompt(ctx context.Context, sessionID string, prompt []ContentBlock) (*TurnResult, error) {
	subID, updates := c.subscribe(sessionID)
	defer c.unsubscribe(subID)

	done := make(chan rpcResponse, 1)
	go func() {
		var result promptResponse
		err := c.call(ctx, "session/prompt", map[string]any{
			"sessionId": sessionID,
			"prompt":    prompt,
		}, &result)
		if err != nil {
			done <- rpcResponse{Err: err}
			return
		}
		payload, _ := json.Marshal(result)
		done <- rpcResponse{Result: payload}
	}()

	turn := &TurnResult{SessionID: sessionID}
	responseReceived := false
	quietReady := false
	drainReady := false
	var quietTimer *time.Timer
	var quietC <-chan time.Time
	var drainTimer *time.Timer
	var drainC <-chan time.Time
	stopQuietTimer := func() {
		if quietTimer == nil {
			return
		}
		if !quietTimer.Stop() {
			select {
			case <-quietTimer.C:
			default:
			}
		}
	}
	stopDrainTimer := func() {
		if drainTimer == nil {
			return
		}
		if !drainTimer.Stop() {
			select {
			case <-drainTimer.C:
			default:
			}
		}
	}
	startQuietTimer := func() {
		quietReady = false
		if quietTimer == nil {
			quietTimer = time.NewTimer(promptUpdateQuietPeriod)
		} else {
			stopQuietTimer()
			quietTimer.Reset(promptUpdateQuietPeriod)
		}
		quietC = quietTimer.C
	}
	startDrainTimer := func() {
		drainReady = false
		if drainTimer == nil {
			drainTimer = time.NewTimer(promptResponseDrainPeriod)
		} else {
			stopDrainTimer()
			drainTimer.Reset(promptResponseDrainPeriod)
		}
		drainC = drainTimer.C
	}
	defer stopQuietTimer()
	defer stopDrainTimer()

	for {
		select {
		case update := <-updates:
			mergeTurn(turn, update.Update)
			if responseReceived {
				startQuietTimer()
			}
		case response := <-done:
			if response.Err != nil {
				return nil, response.Err
			}
			var result promptResponse
			if err := json.Unmarshal(response.Result, &result); err != nil {
				return nil, fmt.Errorf("decode prompt response: %w", err)
			}
			turn.StopReason = result.StopReason
			responseReceived = true
			startQuietTimer()
			startDrainTimer()
		case <-quietC:
			quietC = nil
			quietReady = true
			if drainReady {
				return turn, nil
			}
		case <-drainC:
			drainC = nil
			drainReady = true
			if quietReady {
				return turn, nil
			}
		case <-ctx.Done():
			if responseReceived {
				return turn, nil
			}
			return nil, ctx.Err()
		}
	}
}

func (c *Client) CloseSession(ctx context.Context, sessionID string) error {
	c.mu.Lock()
	supported := c.initInfo.AgentCapabilities.SessionCapabilities.Close != nil
	c.mu.Unlock()
	if !supported {
		return nil
	}

	var result map[string]any
	return c.call(ctx, "session/close", map[string]any{
		"sessionId": sessionID,
	}, &result)
}

func (c *Client) call(ctx context.Context, method string, params any, result any) error {
	id := c.nextRequestID()
	key := requestIDKey(id)
	responseCh := make(chan rpcResponse, 1)

	c.mu.Lock()
	c.pending[key] = responseCh
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pending, key)
		c.mu.Unlock()
	}()

	if err := c.writeMessage(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}); err != nil {
		return err
	}

	select {
	case response := <-responseCh:
		if response.Err != nil {
			return response.Err
		}
		if response.Error != nil {
			return response.Error
		}
		if result == nil {
			return nil
		}
		if len(response.Result) == 0 {
			return nil
		}
		return json.Unmarshal(response.Result, result)
	case <-c.readDone:
		return c.streamClosedError()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) nextRequestID() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	return c.nextID
}

func (c *Client) subscribe(sessionID string) (int, <-chan sessionUpdateEnvelope) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.subSeq++
	id := c.subSeq
	ch := make(chan sessionUpdateEnvelope, 128)
	c.subs[id] = subscription{sessionID: sessionID, ch: ch}
	return id, ch
}

func (c *Client) unsubscribe(id int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if _, ok := c.subs[id]; !ok {
		return
	}
	delete(c.subs, id)
}

func (c *Client) writeMessage(message map[string]any) error {
	data, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("marshal message: %w", err)
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if _, err := c.stdin.Write(append(data, '\n')); err != nil {
		return fmt.Errorf("write message: %w", err)
	}
	return nil
}

func (c *Client) readLoop(stdout io.Reader) {
	defer close(c.readDone)

	reader := bufio.NewReader(stdout)
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			if err != io.EOF {
				c.readErr = err
			}
			c.failPending(c.streamClosedError())
			return
		}

		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}

		if c.rawLog != nil {
			_, _ = c.rawLog.Write(append(append([]byte(nil), trimmed...), '\n'))
		}

		var message map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &message); err != nil {
			c.readErr = fmt.Errorf("decode agent message: %w", err)
			c.failPending(c.streamClosedError())
			return
		}

		method := parseJSONString(message["method"])
		if method != "" {
			if _, hasID := message["id"]; hasID {
				if err := c.handleAgentRequest(trimmed, method, message); err != nil {
					c.readErr = err
					c.failPending(c.streamClosedError())
					return
				}
				continue
			}
			if method == "session/update" {
				var params sessionUpdateParams
				if err := json.Unmarshal(message["params"], &params); err != nil {
					c.readErr = fmt.Errorf("decode session update: %w", err)
					c.failPending(c.streamClosedError())
					return
				}
				c.publishUpdate(sessionUpdateEnvelope{SessionID: params.SessionID, Update: params.Update})
			}
			continue
		}

		rawID, ok := message["id"]
		if !ok {
			continue
		}
		key := rawIDToKey(rawID)

		response := rpcResponse{Result: message["result"]}
		if rawErr, ok := message["error"]; ok && len(rawErr) > 0 && string(rawErr) != "null" {
			var rpcErr rpcError
			if err := json.Unmarshal(rawErr, &rpcErr); err != nil {
				response.Err = fmt.Errorf("decode rpc error: %w", err)
			} else {
				response.Error = &rpcErr
			}
		}

		c.mu.Lock()
		ch := c.pending[key]
		c.mu.Unlock()
		if ch != nil {
			sendRPCResponse(ch, response)
		}
	}
}

func (c *Client) readStderr(stderr io.Reader) {
	defer close(c.stderrDone)
	if stderr == nil {
		return
	}
	_, _ = io.Copy(c.stderrTail, stderr)
}

func (c *Client) streamClosedError() error {
	details := strings.TrimSpace(c.stderrTail.String())
	if c.readErr != nil {
		if details != "" {
			return fmt.Errorf("agent stream closed: %w; agent stderr: %s", c.readErr, details)
		}
		return fmt.Errorf("agent stream closed: %w", c.readErr)
	}
	if details != "" {
		return errors.New("agent stream closed; agent stderr: " + details)
	}
	return io.EOF
}

func (c *Client) publishUpdate(update sessionUpdateEnvelope) {
	c.mu.Lock()
	targets := make([]chan sessionUpdateEnvelope, 0, len(c.subs))
	for _, sub := range c.subs {
		if sub.sessionID == update.SessionID {
			targets = append(targets, sub.ch)
		}
	}
	c.mu.Unlock()

	for _, ch := range targets {
		select {
		case ch <- update:
		default:
		}
	}
}

func (c *Client) handleAgentRequest(raw []byte, method string, message map[string]json.RawMessage) error {
	switch method {
	case "session/request_permission":
		var params struct {
			Options []struct {
				OptionID string `json:"optionId"`
				Kind     string `json:"kind"`
			} `json:"options"`
		}
		if err := json.Unmarshal(message["params"], &params); err != nil {
			return fmt.Errorf("decode permission request: %w", err)
		}

		optionID := choosePermissionOption(params.Options, c.permissionStrategy)
		return c.writeRawResponse(message["id"], map[string]any{
			"outcome": map[string]any{
				"outcome":  "selected",
				"optionId": optionID,
			},
		})
	default:
		return c.writeRawError(message["id"], -32601, fmt.Sprintf("unsupported client method %s", method))
	}
}

func choosePermissionOption(options []struct {
	OptionID string `json:"optionId"`
	Kind     string `json:"kind"`
}, strategy PermissionStrategy) string {
	preferred := []string{"allow_once", "allow_always", "reject_once", "reject_always"}
	if strategy == PermissionAutoReject {
		preferred = []string{"reject_once", "reject_always", "allow_once", "allow_always"}
	}

	for _, kind := range preferred {
		for _, option := range options {
			if option.Kind == kind {
				return option.OptionID
			}
		}
	}
	if len(options) == 0 {
		return ""
	}
	return options[0].OptionID
}

func (c *Client) writeRawResponse(rawID json.RawMessage, result any) error {
	return c.writeRawMessage(map[string]any{
		"jsonrpc": "2.0",
		"id":      json.RawMessage(rawID),
		"result":  result,
	})
}

func (c *Client) writeRawError(rawID json.RawMessage, code int, message string) error {
	return c.writeRawMessage(map[string]any{
		"jsonrpc": "2.0",
		"id":      json.RawMessage(rawID),
		"error": map[string]any{
			"code":    code,
			"message": message,
		},
	})
}

func (c *Client) writeRawMessage(message map[string]any) error {
	data, err := json.Marshal(message)
	if err != nil {
		return err
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_, err = c.stdin.Write(append(data, '\n'))
	return err
}

func (c *Client) failPending(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for key, ch := range c.pending {
		delete(c.pending, key)
		sendRPCResponse(ch, rpcResponse{Err: err})
	}
}

func sendRPCResponse(ch chan rpcResponse, response rpcResponse) {
	select {
	case ch <- response:
	default:
	}
}

func mergeTurn(turn *TurnResult, update sessionUpdatePayload) {
	switch update.SessionUpdate {
	case "agent_message_chunk":
		var content struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if err := json.Unmarshal(update.Content, &content); err == nil && content.Type == "text" {
			turn.FinalText += content.Text
		}
	case "tool_call":
		tool := ensureToolCall(turn, update.ToolCallID)
		tool.Title = update.Title
		tool.Kind = update.Kind
		tool.Status = update.Status
	case "tool_call_update":
		tool := ensureToolCall(turn, update.ToolCallID)
		if update.Status != "" {
			tool.Status = update.Status
		}
		var rawOutput struct {
			FormattedOutput string `json:"formatted_output"`
			ExitCode        *int   `json:"exit_code"`
		}
		if err := json.Unmarshal(update.RawOutput, &rawOutput); err == nil {
			if rawOutput.FormattedOutput != "" {
				tool.Details = rawOutput.FormattedOutput
			}
			if rawOutput.ExitCode != nil {
				tool.ExitCode = rawOutput.ExitCode
			}
		}
	case "usage_update":
		turn.Usage = &Usage{Used: update.Used, Size: update.Size}
	}
}

func ensureToolCall(turn *TurnResult, toolCallID string) *ToolCallRecord {
	for i := range turn.ToolCalls {
		if turn.ToolCalls[i].ID == toolCallID {
			return &turn.ToolCalls[i]
		}
	}
	turn.ToolCalls = append(turn.ToolCalls, ToolCallRecord{ID: toolCallID})
	return &turn.ToolCalls[len(turn.ToolCalls)-1]
}

func parseJSONString(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return ""
	}
	return value
}

func requestIDKey(id int64) string {
	return fmt.Sprintf("%d", id)
}

func rawIDToKey(raw json.RawMessage) string {
	var intID int64
	if err := json.Unmarshal(raw, &intID); err == nil {
		return requestIDKey(intID)
	}
	var stringID string
	if err := json.Unmarshal(raw, &stringID); err == nil {
		return stringID
	}
	return string(raw)
}
