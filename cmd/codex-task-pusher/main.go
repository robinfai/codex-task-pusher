package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/robinfai/codex-task-pusher/internal/acp"
	"github.com/robinfai/codex-task-pusher/internal/language"
	"github.com/robinfai/codex-task-pusher/internal/orchestrator"
	"github.com/robinfai/codex-task-pusher/internal/ui"
)

type app struct {
	stdin               io.Reader
	stdout              io.Writer
	stderr              io.Writer
	run                 func(ctx context.Context, opts orchestrator.Options) (orchestrator.Result, error)
	resolveCommand      func() (acp.CommandSpec, error)
	startRunner         func(ctx context.Context, opts acp.ClientOptions) (acp.Runner, error)
	newInteractiveInput func(reader io.Reader, enabled bool, reportErr func(error)) orchestrator.InteractiveInput
	newRunContext       func() (context.Context, context.CancelFunc)
}

func main() {
	os.Exit(runMain(os.Args[1:], app{
		stdin:          os.Stdin,
		stdout:         os.Stdout,
		stderr:         os.Stderr,
		run:            orchestrator.Run,
		resolveCommand: acp.ResolveDefaultCommand,
	}))
}

func runMain(args []string, a app) int {
	if a.startRunner == nil {
		a.startRunner = func(ctx context.Context, opts acp.ClientOptions) (acp.Runner, error) {
			return acp.Start(ctx, opts)
		}
	}
	if a.newRunContext == nil {
		a.newRunContext = func() (context.Context, context.CancelFunc) {
			return signal.NotifyContext(context.Background(), os.Interrupt)
		}
	}

	if len(args) == 0 || args[0] != "run" {
		fmt.Fprintln(a.stderr, "usage: codex-task-pusher run --cwd <absolute-directory> --task <text-or->")
		return int(orchestrator.ExitRuntime)
	}

	runFlags := flag.NewFlagSet("run", flag.ContinueOnError)
	runFlags.SetOutput(a.stderr)

	var cwd string
	var task string
	var maxRounds int
	var stateDir string
	var workerMode string
	var analyzerMode string
	var workerModel string
	var analyzerModel string
	var workerReasoning string
	var analyzerReasoning string
	var preferredLanguage string
	var uiMode string
	var verbose bool

	runFlags.StringVar(&cwd, "cwd", "", "working directory")
	runFlags.StringVar(&task, "task", "", "task text or - to read from stdin")
	runFlags.IntVar(&maxRounds, "max-rounds", 12, "maximum number of worker/analyzer rounds")
	runFlags.StringVar(&stateDir, "state-dir", "", "directory for run state artifacts")
	runFlags.StringVar(&workerMode, "worker-mode", "auto", "worker session mode")
	runFlags.StringVar(&analyzerMode, "analyzer-mode", "read-only", "analyzer session mode")
	runFlags.StringVar(&workerModel, "worker-model", "", "worker model")
	runFlags.StringVar(&analyzerModel, "analyzer-model", "", "analyzer model")
	runFlags.StringVar(&workerReasoning, "worker-reasoning", "", "worker reasoning effort")
	runFlags.StringVar(&analyzerReasoning, "analyzer-reasoning", "", "analyzer reasoning effort")
	runFlags.StringVar(&preferredLanguage, "lang", language.Auto, "output language: auto, zh, or en")
	runFlags.StringVar(&uiMode, "ui", string(ui.ModeAuto), "UI mode: auto, plain, or live")
	runFlags.BoolVar(&verbose, "verbose", false, "show additional progress details")

	if err := runFlags.Parse(args[1:]); err != nil {
		return int(orchestrator.ExitRuntime)
	}

	if cwd == "" {
		fmt.Fprintln(a.stderr, "--cwd is required")
		return int(orchestrator.ExitRuntime)
	}

	if task == "" {
		fmt.Fprintln(a.stderr, "--task is required")
		return int(orchestrator.ExitRuntime)
	}

	cwd, err := validateCWD(cwd)
	if err != nil {
		fmt.Fprintln(a.stderr, err)
		return int(orchestrator.ExitRuntime)
	}

	taskValue, err := readTask(a.stdin, task)
	if err != nil {
		fmt.Fprintln(a.stderr, err)
		return int(orchestrator.ExitRuntime)
	}
	if taskValue == "" {
		fmt.Fprintln(a.stderr, "--task must not be empty")
		return int(orchestrator.ExitRuntime)
	}

	resolvedLanguage, err := language.Resolve(preferredLanguage, taskValue)
	if err != nil {
		fmt.Fprintln(a.stderr, err)
		return int(orchestrator.ExitRuntime)
	}

	resolvedUIMode, err := resolveUIMode(uiMode)
	if err != nil {
		fmt.Fprintln(a.stderr, err)
		return int(orchestrator.ExitRuntime)
	}

	if stateDir == "" {
		stateDir = filepath.Join(cwd, ".codex-task-pusher", "runs")
	}
	stateDir, err = validateStateDir(stateDir)
	if err != nil {
		fmt.Fprintln(a.stderr, err)
		return int(orchestrator.ExitRuntime)
	}

	cmd, err := a.resolveCommand()
	if err != nil {
		fmt.Fprintf(a.stderr, "resolve codex-acp command: %v\n", err)
		return int(orchestrator.ExitRuntime)
	}

	runCtx, cancel := a.newRunContext()
	defer cancel()

	renderer := ui.NewRenderer(a.stderr, ui.Config{
		Mode:     resolvedUIMode,
		Language: resolvedLanguage,
		Verbose:  verbose,
		IsTTY:    isTerminalWriter(a.stderr),
		Styled:   isTerminalWriter(a.stderr),
		Width:    terminalWidth(),
	})

	var interactiveInput orchestrator.InteractiveInput
	reportInputErr := func(err error) {
		fmt.Fprintf(a.stderr, "interactive input error: %v\n", err)
	}
	if a.newInteractiveInput != nil {
		interactiveInput = a.newInteractiveInput(a.stdin, task != "-", reportInputErr)
	} else {
		interactiveInput = newLineInputWithOptions(a.stdin, task != "-", reportInputErr, lineInputOptions{
			output:   a.stderr,
			language: resolvedLanguage,
			styled:   isTerminalWriter(a.stderr),
			onHelp:   renderer.PrintHelp,
			onStatus: renderer.PrintStatusSnapshot,
			onQuit: func() {
				message := quitRequestedMessage(resolvedLanguage)
				renderer.HandleEvent(orchestrator.Event{
					Kind:    orchestrator.EventQuitRequested,
					Phase:   "input",
					Preview: message,
					Message: message,
				})
			},
		})
	}
	if task == "-" {
		message := interactiveDisabledMessage(resolvedLanguage)
		renderer.HandleEvent(orchestrator.Event{
			Kind:    orchestrator.EventInteractiveDisabled,
			Phase:   "input",
			Preview: message,
			Message: message,
		})
	} else if interactiveInput != nil && a.newInteractiveInput != nil {
		renderer.PrintInfo(interactiveEnabledMessage(resolvedLanguage))
	}

	workerFactory := func(raw io.Writer) (acp.Runner, error) {
		return a.startRunner(runCtx, acp.ClientOptions{
			Command:            cmd,
			RawLog:             raw,
			PermissionStrategy: acp.PermissionAutoApprove,
		})
	}
	analyzerFactory := func(raw io.Writer) (acp.Runner, error) {
		return a.startRunner(runCtx, acp.ClientOptions{
			Command:            cmd,
			RawLog:             raw,
			PermissionStrategy: acp.PermissionAutoReject,
		})
	}

	result, err := a.run(runCtx, orchestrator.Options{
		CWD:       cwd,
		Task:      taskValue,
		Language:  resolvedLanguage,
		MaxRounds: maxRounds,
		StateDir:  stateDir,
		WorkerSession: acp.SessionSettings{
			Mode:            workerMode,
			Model:           workerModel,
			ReasoningEffort: workerReasoning,
		},
		AnalyzerSession: acp.SessionSettings{
			Mode:            analyzerMode,
			Model:           analyzerModel,
			ReasoningEffort: analyzerReasoning,
		},
		WorkerFactory:    workerFactory,
		AnalyzerFactory:  analyzerFactory,
		InteractiveInput: interactiveInput,
		EventSink:        renderer.HandleEvent,
	})
	if err != nil {
		fmt.Fprintf(a.stderr, "run failed: %v\n", err)
		return int(orchestrator.ExitRuntime)
	}

	if strings.TrimSpace(result.Summary) != "" {
		fmt.Fprintln(a.stdout, result.Summary)
	}

	return int(result.ExitCode)
}

type lineInput struct {
	mu            sync.Mutex
	messages      []string
	quitRequested bool
	reportErr     func(error)
	done          chan struct{}
	output        io.Writer
	language      string
	styled        bool
	onHelp        func()
	onStatus      func()
	onQuit        func()
}

type lineInputOptions struct {
	onHelp   func()
	onStatus func()
	onQuit   func()
	output   io.Writer
	language string
	styled   bool
}

func newLineInput(reader io.Reader, enabled bool, reportErr func(error)) orchestrator.InteractiveInput {
	return newLineInputWithOptions(reader, enabled, reportErr, lineInputOptions{})
}

func newLineInputWithOptions(reader io.Reader, enabled bool, reportErr func(error), options lineInputOptions) orchestrator.InteractiveInput {
	if !enabled || reader == nil {
		return nil
	}

	input := &lineInput{
		reportErr: reportErr,
		done:      make(chan struct{}),
		output:    options.output,
		language:  options.language,
		styled:    options.styled,
		onHelp:    options.onHelp,
		onStatus:  options.onStatus,
		onQuit:    options.onQuit,
	}
	input.printBanner()
	input.printPrompt()
	go input.read(reader)
	return input
}

func (l *lineInput) PendingMessages() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.messages) == 0 {
		return nil
	}
	out := append([]string(nil), l.messages...)
	l.messages = nil
	return out
}

func (l *lineInput) QueuedCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return len(l.messages)
}

func (l *lineInput) QuitRequested() bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.quitRequested
}

func (l *lineInput) read(reader io.Reader) {
	defer close(l.done)

	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		switch line {
		case "/help":
			if l.onHelp != nil {
				l.onHelp()
			} else {
				l.printLine(l.infoLabel(), l.helpText())
			}
			l.printPrompt()
			continue
		case "/status":
			if l.onStatus != nil {
				l.onStatus()
			}
			l.printPrompt()
			continue
		case "/quit":
			l.mu.Lock()
			l.quitRequested = true
			l.mu.Unlock()
			if l.onQuit != nil {
				l.onQuit()
			} else {
				l.printLine(l.statusLabel(), quitRequestedMessage(l.language))
			}
			l.printPrompt()
			continue
		}
		l.mu.Lock()
		l.messages = append(l.messages, line)
		l.mu.Unlock()
		l.printLine(l.queuedLabel(), line)
		l.printPrompt()
	}
	if err := scanner.Err(); err != nil && l.reportErr != nil {
		l.reportErr(fmt.Errorf("read interactive input: %w", err))
	}
}

func (l *lineInput) wait() {
	if l == nil || l.done == nil {
		return
	}
	<-l.done
}

func (l *lineInput) printBanner() {
	if l == nil || l.output == nil {
		return
	}
	l.printLine(l.inputLabel(), l.inputHelpText())
	l.printLine(l.commandsLabel(), "/help /status /quit")
}

func (l *lineInput) printPrompt() {
	if l == nil || l.output == nil {
		return
	}
	fmt.Fprint(l.output, l.decorateLabel(l.promptLabel(), "1;36"))
}

func (l *lineInput) printLine(label, text string) {
	if l == nil || l.output == nil {
		return
	}
	fmt.Fprintf(l.output, "%s %s\n", l.decorateLabel(label, l.labelColor(label)), text)
}

func (l *lineInput) decorateLabel(label, color string) string {
	if !l.styled || color == "" {
		return label
	}
	return "\x1b[" + color + "m" + label + "\x1b[0m"
}

func (l *lineInput) labelColor(label string) string {
	switch label {
	case l.inputLabel(), l.promptLabel():
		return "1;36"
	case l.commandsLabel():
		return "2"
	case l.queuedLabel():
		return "1;32"
	case l.statusLabel(), l.infoLabel():
		return "1;33"
	default:
		return ""
	}
}

func (l *lineInput) inputLabel() string {
	if l.language == "zh" {
		return "输入:"
	}
	return "Input:"
}

func (l *lineInput) commandsLabel() string {
	if l.language == "zh" {
		return "命令:"
	}
	return "Commands:"
}

func (l *lineInput) queuedLabel() string {
	if l.language == "zh" {
		return "已排队:"
	}
	return "Queued:"
}

func (l *lineInput) statusLabel() string {
	if l.language == "zh" {
		return "状态:"
	}
	return "Status:"
}

func (l *lineInput) infoLabel() string {
	if l.language == "zh" {
		return "提示:"
	}
	return "Info:"
}

func (l *lineInput) promptLabel() string {
	if l.language == "zh" {
		return "你 > "
	}
	return "You > "
}

func (l *lineInput) inputHelpText() string {
	if l.language == "zh" {
		return "普通输入会排队到下一轮 worker。"
	}
	return "Text is queued for the next worker round."
}

func (l *lineInput) helpText() string {
	if l.language == "zh" {
		return "可用命令: /help /status /quit。普通输入会排队到下一轮 worker。"
	}
	return "Commands: /help /status /quit. Text is queued for the next worker round."
}

func newEventPrinter(w io.Writer) func(orchestrator.Event) {
	return func(event orchestrator.Event) {
		if w == nil {
			return
		}

		var parts []string
		parts = append(parts, fmt.Sprintf("[%s]", event.Kind))
		if event.RunID != "" {
			parts = append(parts, "run="+event.RunID)
		}
		if event.Round > 0 {
			parts = append(parts, fmt.Sprintf("round=%d", event.Round))
		}
		if event.Decision != "" {
			parts = append(parts, "decision="+event.Decision)
		}
		if event.StopReason != "" {
			parts = append(parts, "stop_reason="+event.StopReason)
		}
		if event.Message != "" {
			parts = append(parts, "message="+escapeEventValue(event.Message))
		}
		fmt.Fprintln(w, strings.Join(parts, " "))
	}
}

func resolveUIMode(value string) (ui.Mode, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", string(ui.ModeAuto):
		return ui.ModeAuto, nil
	case string(ui.ModePlain):
		return ui.ModePlain, nil
	case string(ui.ModeLive):
		return ui.ModeLive, nil
	default:
		return "", fmt.Errorf("--ui must be one of auto, plain, live")
	}
}

func isTerminalWriter(w io.Writer) bool {
	file, ok := w.(*os.File)
	if !ok {
		return false
	}
	info, err := file.Stat()
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}

func terminalWidth() int {
	const fallback = 80

	value := strings.TrimSpace(os.Getenv("COLUMNS"))
	if value == "" {
		return fallback
	}

	width, err := strconv.Atoi(value)
	if err != nil || width <= 0 {
		return fallback
	}
	return width
}

func interactiveEnabledMessage(language string) string {
	if language == "zh" {
		return "运行中可直接输入补充文本；/help 查看命令，/status 查看状态，/quit 会在当前轮结束后停止。"
	}
	return "Type text to queue it for the next worker round; use /help for commands, /status for a snapshot, or /quit to stop after the current round."
}

func interactiveDisabledMessage(language string) string {
	if language == "zh" {
		return "本次运行禁用交互输入，因为初始任务使用了 --task - 从 stdin 读取。"
	}
	return "interactive input is disabled for this run because the initial task was read from stdin via --task -."
}

func quitRequestedMessage(language string) string {
	if language == "zh" {
		return "已收到 /quit，请求会在当前轮结束后生效。"
	}
	return "quit requested; the run will stop after the current round."
}

func escapeEventValue(value string) string {
	replacer := strings.NewReplacer(
		`\`, `\\`,
		"\n", `\n`,
		"\r", `\r`,
	)
	return replacer.Replace(value)
}

func readTask(stdin io.Reader, taskFlag string) (string, error) {
	if taskFlag != "-" {
		return strings.TrimSpace(taskFlag), nil
	}

	data, err := io.ReadAll(stdin)
	if err != nil {
		return "", fmt.Errorf("read task from stdin: %w", err)
	}
	task := strings.TrimSpace(string(data))
	if task == "" {
		return "", fmt.Errorf("task from stdin is empty")
	}
	return task, nil
}

func validateCWD(cwd string) (string, error) {
	cleaned := filepath.Clean(cwd)
	if !filepath.IsAbs(cleaned) {
		return "", fmt.Errorf("--cwd must be an absolute path")
	}

	info, err := os.Stat(cleaned)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("--cwd does not exist: %s", cleaned)
		}
		return "", fmt.Errorf("check --cwd %s: %w", cleaned, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("--cwd must be a directory: %s", cleaned)
	}
	return cleaned, nil
}

func validateStateDir(stateDir string) (string, error) {
	cleaned := filepath.Clean(stateDir)
	if !filepath.IsAbs(cleaned) {
		return "", fmt.Errorf("--state-dir must be an absolute path")
	}

	for current := cleaned; ; current = filepath.Dir(current) {
		info, err := os.Stat(current)
		if err == nil {
			if current == cleaned {
				if !info.IsDir() {
					return "", fmt.Errorf("--state-dir must be a directory: %s", cleaned)
				}
				return cleaned, nil
			}
			if !info.IsDir() {
				return "", fmt.Errorf("--state-dir parent is not a directory: %s", current)
			}
			return cleaned, nil
		}
		if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR) {
			return "", fmt.Errorf("check --state-dir %s: %w", current, err)
		}
		next := filepath.Dir(current)
		if next == current {
			return cleaned, nil
		}
	}
}
