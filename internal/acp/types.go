package acp

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

type InitializeResult struct {
	ProtocolVersion   int               `json:"protocolVersion,omitempty"`
	AgentCapabilities AgentCapabilities `json:"agentCapabilities,omitempty"`
}

type AgentCapabilities struct {
	SessionCapabilities SessionCapabilities `json:"sessionCapabilities,omitempty"`
}

type SessionCapabilities struct {
	Close map[string]any `json:"close,omitempty"`
}

type NewSessionParams struct {
	CWD        string `json:"cwd"`
	MCPServers []any  `json:"mcpServers"`
}

type SessionInfo struct {
	ID            string         `json:"sessionId"`
	ConfigOptions []ConfigOption `json:"configOptions,omitempty"`
	Modes         *ModesState    `json:"modes,omitempty"`
}

type ConfigOption struct {
	ID           string         `json:"id"`
	CurrentValue string         `json:"currentValue,omitempty"`
	Options      []SelectOption `json:"options,omitempty"`
}

type SelectOption struct {
	Value string `json:"value"`
	Name  string `json:"name,omitempty"`
}

type ModesState struct {
	CurrentModeID  string `json:"currentModeId,omitempty"`
	AvailableModes []Mode `json:"availableModes,omitempty"`
}

type Mode struct {
	ID string `json:"id"`
}

type ContentBlock struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
}

type Usage struct {
	Used int `json:"used"`
	Size int `json:"size"`
}

type ToolCallRecord struct {
	ID       string `json:"id,omitempty"`
	Title    string `json:"title,omitempty"`
	Kind     string `json:"kind,omitempty"`
	Status   string `json:"status,omitempty"`
	ExitCode *int   `json:"exitCode,omitempty"`
	Details  string `json:"details,omitempty"`
}

type TurnResult struct {
	SessionID  string           `json:"sessionId,omitempty"`
	StopReason string           `json:"stopReason,omitempty"`
	FinalText  string           `json:"finalText,omitempty"`
	ToolCalls  []ToolCallRecord `json:"toolCalls,omitempty"`
	Usage      *Usage           `json:"usage,omitempty"`
}

// SessionUpdate is a single ACP session/update event.
type SessionUpdate struct {
	SessionID string
	Payload   SessionUpdatePayload
}

// SessionUpdatePayload is the ACP session/update payload shape exposed by the client.
type SessionUpdatePayload struct {
	Name       string          `json:"sessionUpdate"`
	ToolCallID string          `json:"toolCallId,omitempty"`
	Title      string          `json:"title,omitempty"`
	Kind       string          `json:"kind,omitempty"`
	Status     string          `json:"status,omitempty"`
	Content    json.RawMessage `json:"content,omitempty"`
	RawInput   json.RawMessage `json:"rawInput,omitempty"`
	RawOutput  json.RawMessage `json:"rawOutput,omitempty"`
	Used       int             `json:"used,omitempty"`
	Size       int             `json:"size,omitempty"`
}

// SessionUpdateSubscriber allows callers to observe ACP session/update messages.
type SessionUpdateSubscriber interface {
	SubscribeSessionUpdates(sessionID string) (cancel func(), updates <-chan SessionUpdate)
}

// ExtractTextChunk returns the text content from an agent_message_chunk update.
func ExtractTextChunk(update SessionUpdatePayload) (string, bool) {
	if update.Name != "agent_message_chunk" {
		return "", false
	}

	var content struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(update.Content, &content); err != nil {
		return "", false
	}
	if content.Type != "text" || content.Text == "" {
		return "", false
	}
	return content.Text, true
}

type SessionSettings struct {
	Mode            string
	Model           string
	ReasoningEffort string
}

type SessionSetter interface {
	SetConfigOption(ctx context.Context, sessionID, configID, value string) error
	SetMode(ctx context.Context, sessionID, mode string) error
}

type Runner interface {
	SessionSetter
	Initialize(ctx context.Context) (*InitializeResult, error)
	NewSession(ctx context.Context, req NewSessionParams) (*SessionInfo, error)
	Prompt(ctx context.Context, sessionID string, prompt []ContentBlock) (*TurnResult, error)
	CloseSession(ctx context.Context, sessionID string) error
	Close() error
}

func ApplySessionSettings(ctx context.Context, setter SessionSetter, session SessionInfo, settings SessionSettings) error {
	if settings.Mode != "" {
		if option, ok := findConfigOption(session.ConfigOptions, "mode"); ok {
			if err := validateConfigValue(*option, settings.Mode); err != nil {
				return err
			}
			if err := setter.SetConfigOption(ctx, session.ID, "mode", settings.Mode); err != nil {
				return fmt.Errorf("set mode config option: %w", err)
			}
		} else if hasMode(session.Modes, settings.Mode) {
			if err := setter.SetMode(ctx, session.ID, settings.Mode); err != nil {
				return fmt.Errorf("set mode: %w", err)
			}
		} else {
			return fmt.Errorf("session does not support mode %q", settings.Mode)
		}
	}

	if settings.Model != "" {
		option, ok := findConfigOption(session.ConfigOptions, "model")
		if !ok {
			return fmt.Errorf("session does not expose config option %q", "model")
		}
		if err := validateConfigValue(*option, settings.Model); err != nil {
			return err
		}
		if err := setter.SetConfigOption(ctx, session.ID, "model", settings.Model); err != nil {
			return fmt.Errorf("set model config option: %w", err)
		}
	}

	if settings.ReasoningEffort != "" {
		option, ok := findConfigOption(session.ConfigOptions, "reasoning_effort")
		if !ok {
			return fmt.Errorf("session does not expose config option %q", "reasoning_effort")
		}
		if err := validateConfigValue(*option, settings.ReasoningEffort); err != nil {
			return err
		}
		if err := setter.SetConfigOption(ctx, session.ID, "reasoning_effort", settings.ReasoningEffort); err != nil {
			return fmt.Errorf("set reasoning config option: %w", err)
		}
	}

	return nil
}

func hasConfigOption(options []ConfigOption, id string) bool {
	_, ok := findConfigOption(options, id)
	return ok
}

func findConfigOption(options []ConfigOption, id string) (*ConfigOption, bool) {
	for _, option := range options {
		if option.ID == id {
			option := option
			return &option, true
		}
	}
	return nil, false
}

func hasMode(modes *ModesState, id string) bool {
	if modes == nil {
		return false
	}
	for _, mode := range modes.AvailableModes {
		if mode.ID == id {
			return true
		}
	}
	return false
}

func validateConfigValue(option ConfigOption, value string) error {
	if len(option.Options) == 0 {
		return nil
	}

	for _, candidate := range option.Options {
		if candidate.Value == value {
			return nil
		}
	}

	allowed := make([]string, 0, len(option.Options))
	for _, candidate := range option.Options {
		if candidate.Value == "" {
			continue
		}
		allowed = append(allowed, candidate.Value)
	}

	if len(allowed) == 0 {
		return fmt.Errorf("config option %q does not accept %q", option.ID, value)
	}

	return fmt.Errorf("config option %q does not accept %q; allowed values: %s", option.ID, value, strings.Join(allowed, ", "))
}
