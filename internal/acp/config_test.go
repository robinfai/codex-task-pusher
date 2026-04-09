package acp

import (
	"context"
	"strings"
	"testing"
)

type fakeSessionSetter struct {
	configCalls []configCall
	modeCalls   []string
}

type configCall struct {
	SessionID string
	ConfigID  string
	Value     string
}

func (f *fakeSessionSetter) SetConfigOption(ctx context.Context, sessionID, configID, value string) error {
	f.configCalls = append(f.configCalls, configCall{
		SessionID: sessionID,
		ConfigID:  configID,
		Value:     value,
	})
	return nil
}

func (f *fakeSessionSetter) SetMode(ctx context.Context, sessionID, mode string) error {
	f.modeCalls = append(f.modeCalls, mode)
	return nil
}

func TestApplySessionSettingsUsesConfigOptionsWhenAvailable(t *testing.T) {
	t.Parallel()

	setter := &fakeSessionSetter{}
	session := SessionInfo{
		ID: "worker-session",
		ConfigOptions: []ConfigOption{
			{ID: "mode"},
			{ID: "model"},
			{ID: "reasoning_effort"},
		},
		Modes: &ModesState{
			AvailableModes: []Mode{{ID: "read-only"}, {ID: "auto"}},
		},
	}

	err := ApplySessionSettings(context.Background(), setter, session, SessionSettings{
		Mode:            "auto",
		Model:           "gpt-5.4",
		ReasoningEffort: "high",
	})
	if err != nil {
		t.Fatalf("ApplySessionSettings returned error: %v", err)
	}

	if len(setter.configCalls) != 3 {
		t.Fatalf("config call count = %d, want 3", len(setter.configCalls))
	}

	if len(setter.modeCalls) != 0 {
		t.Fatalf("mode calls = %v, want none", setter.modeCalls)
	}
}

func TestApplySessionSettingsFallsBackToSetMode(t *testing.T) {
	t.Parallel()

	setter := &fakeSessionSetter{}
	session := SessionInfo{
		ID: "worker-session",
		Modes: &ModesState{
			AvailableModes: []Mode{{ID: "read-only"}, {ID: "auto"}},
		},
	}

	err := ApplySessionSettings(context.Background(), setter, session, SessionSettings{
		Mode: "auto",
	})
	if err != nil {
		t.Fatalf("ApplySessionSettings returned error: %v", err)
	}

	if len(setter.modeCalls) != 1 || setter.modeCalls[0] != "auto" {
		t.Fatalf("mode calls = %v, want [auto]", setter.modeCalls)
	}
}

func TestApplySessionSettingsRejectsUnsupportedExplicitModel(t *testing.T) {
	t.Parallel()

	setter := &fakeSessionSetter{}
	session := SessionInfo{ID: "worker-session"}

	err := ApplySessionSettings(context.Background(), setter, session, SessionSettings{
		Model: "gpt-5.4",
	})
	if err == nil {
		t.Fatal("ApplySessionSettings succeeded, want error")
	}
}

func TestApplySessionSettingsRejectsUnsupportedModeValue(t *testing.T) {
	t.Parallel()

	setter := &fakeSessionSetter{}
	session := SessionInfo{
		ID: "worker-session",
		ConfigOptions: []ConfigOption{
			{
				ID:      "mode",
				Options: []SelectOption{{Value: "read-only"}, {Value: "auto"}},
			},
		},
	}

	err := ApplySessionSettings(context.Background(), setter, session, SessionSettings{
		Mode: "danger-full-access",
	})
	if err == nil {
		t.Fatal("ApplySessionSettings succeeded, want error")
	}

	for _, want := range []string{"mode", "danger-full-access", "read-only", "auto"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %q, want mention of %q", err.Error(), want)
		}
	}
}

func TestApplySessionSettingsRejectsUnsupportedModelValue(t *testing.T) {
	t.Parallel()

	setter := &fakeSessionSetter{}
	session := SessionInfo{
		ID: "worker-session",
		ConfigOptions: []ConfigOption{
			{
				ID:      "model",
				Options: []SelectOption{{Value: "gpt-5.4"}, {Value: "gpt-5.4-mini"}},
			},
		},
	}

	err := ApplySessionSettings(context.Background(), setter, session, SessionSettings{
		Model: "gpt-unknown",
	})
	if err == nil {
		t.Fatal("ApplySessionSettings succeeded, want error")
	}

	for _, want := range []string{"model", "gpt-unknown", "gpt-5.4", "gpt-5.4-mini"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %q, want mention of %q", err.Error(), want)
		}
	}
}

func TestApplySessionSettingsRejectsUnsupportedReasoningValue(t *testing.T) {
	t.Parallel()

	setter := &fakeSessionSetter{}
	session := SessionInfo{
		ID: "worker-session",
		ConfigOptions: []ConfigOption{
			{
				ID:      "reasoning_effort",
				Options: []SelectOption{{Value: "medium"}, {Value: "high"}},
			},
		},
	}

	err := ApplySessionSettings(context.Background(), setter, session, SessionSettings{
		ReasoningEffort: "extreme",
	})
	if err == nil {
		t.Fatal("ApplySessionSettings succeeded, want error")
	}

	for _, want := range []string{"reasoning_effort", "extreme", "medium", "high"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %q, want mention of %q", err.Error(), want)
		}
	}
}
