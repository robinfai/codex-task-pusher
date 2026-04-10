package ui

import (
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/robinfai/codex-task-pusher/internal/orchestrator"
)

type Mode string

const (
	ModeAuto  Mode = "auto"
	ModePlain Mode = "plain"
	ModeLive  Mode = "live"
)

type Config struct {
	Mode     Mode
	Language string
	Verbose  bool
	IsTTY    bool
	Styled   bool
	Width    int
}

type Renderer struct {
	mu                sync.Mutex
	w                 io.Writer
	mode              Mode
	language          string
	verbose           bool
	styled            bool
	width             int
	headerRendered    bool
	headerLineCount   int
	summaryLineCount  int
	lastStreamedRound int
	status            liveStatus
	pendingBody       strings.Builder
	lastBodyUpdate    time.Time
	bodyFlushTimer    *time.Timer
}

type liveStatus struct {
	RunID            string
	Round            int
	Phase            string
	QueuedInputCount int
	Elapsed          time.Duration
	StateDir         string
	Hint             string
	WorkerStatus     string
	AnalyzerStatus   string
}

var rendererRefreshDebounce = 80 * time.Millisecond

func NewRenderer(w io.Writer, cfg Config) *Renderer {
	if w == nil {
		w = io.Discard
	}

	renderer := &Renderer{
		w:        w,
		language: cfg.Language,
		verbose:  cfg.Verbose,
		styled:   cfg.Styled,
		width:    cfg.Width,
	}
	if renderer.width <= 0 {
		renderer.width = 80
	}

	renderer.mode = resolveMode(cfg.Mode, cfg.IsTTY)
	if cfg.Mode == ModeLive && !cfg.IsTTY {
		renderer.writeLine(renderer.warningText("--ui live requires a TTY; falling back to plain"))
	}

	return renderer
}

func (r *Renderer) Mode() Mode {
	return r.mode
}

func (r *Renderer) HandleEvent(event orchestrator.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if event.Kind != orchestrator.EventWorkerMessageDelta {
		r.flushPendingBodyLocked()
	}
	r.updateStatus(event)

	if event.Kind == orchestrator.EventWorkerMessageDelta {
		r.enqueueWorkerBodyLocked(event)
		return
	}

	switch r.mode {
	case ModeLive:
		r.renderLiveHeader()
		r.renderSummary(event)
	default:
		r.renderSummary(event)
	}
}

func (r *Renderer) PrintHelp() {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.language == "zh" {
		r.writeLine("提示: 可用命令: /help /status /quit。普通输入会排队到下一轮 worker。")
		return
	}
	r.writeLine("Info: Commands: /help /status /quit. Text is queued for the next worker round.")
}

func (r *Renderer) PrintStatusSnapshot() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.flushPendingBodyLocked()

	if r.language == "zh" {
		r.writeLine(fmt.Sprintf("%s run=%s round=%d phase=%s queued=%s elapsed=%s",
			r.decorateLabel("状态:", "1;33"),
			clampPreview(r.status.RunID, 16),
			r.status.Round,
			r.decorateText(clampPreview(r.status.Phase, 16), "1;36"),
			r.decorateText(fmt.Sprintf("%d", r.status.QueuedInputCount), "1;32"),
			formatElapsed(r.status.Elapsed),
		))
		if r.status.StateDir != "" {
			r.writeLine(r.prefixLabel(r.decorateLabel("状态目录:", "2"), clampPreview(r.status.StateDir, r.width)))
		}
		if r.status.Hint != "" {
			r.writeLine(r.prefixLabel(r.decorateLabel("提示:", "1;33"), clampPreview(r.status.Hint, r.width)))
		}
		return
	}

	r.writeLine(fmt.Sprintf("%s run=%s round=%d phase=%s queued=%s elapsed=%s",
		r.decorateLabel("Status:", "1;33"),
		clampPreview(r.status.RunID, 16),
		r.status.Round,
		r.decorateText(clampPreview(r.status.Phase, 16), "1;36"),
		r.decorateText(fmt.Sprintf("%d", r.status.QueuedInputCount), "1;32"),
		formatElapsed(r.status.Elapsed),
	))
	if r.status.StateDir != "" {
		r.writeLine(r.prefixLabel(r.decorateLabel("State dir:", "2"), clampPreview(r.status.StateDir, r.width)))
	}
	if r.status.Hint != "" {
		r.writeLine(r.prefixLabel(r.decorateLabel("Hint:", "1;33"), clampPreview(r.status.Hint, r.width)))
	}
}

func (r *Renderer) PrintInfo(message string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.flushPendingBodyLocked()
	r.writeLine(r.prefixLabel(r.infoLabel(), clampPreview(message, r.width)))
}

func resolveMode(requested Mode, isTTY bool) Mode {
	switch requested {
	case "", ModeAuto:
		if isTTY {
			return ModeLive
		}
		return ModePlain
	case ModeLive:
		if isTTY {
			return ModeLive
		}
		return ModePlain
	default:
		return ModePlain
	}
}

func (r *Renderer) updateStatus(event orchestrator.Event) {
	if event.RunID != "" {
		r.status.RunID = event.RunID
	}
	if event.Round > 0 {
		r.status.Round = event.Round
	}
	if event.Phase != "" {
		r.status.Phase = event.Phase
	}
	if event.QueuedInputCount >= 0 {
		r.status.QueuedInputCount = event.QueuedInputCount
	}
	if event.Elapsed > 0 {
		r.status.Elapsed = event.Elapsed
	}
	if event.StateDir != "" {
		r.status.StateDir = event.StateDir
	}
	if event.Kind != orchestrator.EventWorkerMessageDelta {
		if hint := firstNonEmpty(event.NextActionPreview, event.Reason, event.Preview, event.Message); hint != "" {
			r.status.Hint = clampPreview(hint, r.width-12)
		}
	}

	switch event.Kind {
	case orchestrator.EventWorkerStarted:
		r.status.WorkerStatus = r.localizedStatus("running")
	case orchestrator.EventWorkerTurnCompleted:
		if event.StopReason != "" {
			r.status.WorkerStatus = event.StopReason
		} else {
			r.status.WorkerStatus = r.localizedStatus("done")
		}
	case orchestrator.EventAnalyzerStarted:
		r.status.AnalyzerStatus = r.localizedStatus("running")
	case orchestrator.EventAnalyzerDecision:
		if event.Decision != "" {
			r.status.AnalyzerStatus = event.Decision
		}
	}
}

func (r *Renderer) renderSummary(event orchestrator.Event) {
	lines := r.summaryLines(event)
	for _, line := range lines {
		r.writeLine(line)
		if r.mode == ModeLive {
			r.summaryLineCount++
		}
	}
}

func (r *Renderer) enqueueWorkerBodyLocked(event orchestrator.Event) {
	text := firstNonEmpty(event.Message, event.FullMessage, event.Preview)
	if strings.TrimSpace(text) == "" {
		return
	}

	if event.Round > 0 {
		r.lastStreamedRound = event.Round
	}
	r.pendingBody.WriteString(text)
	r.lastBodyUpdate = time.Now()
	r.scheduleBodyFlushLocked()
}

func (r *Renderer) scheduleBodyFlushLocked() {
	if r.bodyFlushTimer == nil {
		r.bodyFlushTimer = time.AfterFunc(rendererRefreshDebounce, r.flushPendingBodyIfQuiet)
		return
	}
	if !r.bodyFlushTimer.Stop() {
		// The callback may already be running; the quiet check there prevents duplicate output.
	}
	r.bodyFlushTimer.Reset(rendererRefreshDebounce)
}

func (r *Renderer) flushPendingBodyIfQuiet() {
	r.mu.Lock()
	defer r.mu.Unlock()

	if time.Since(r.lastBodyUpdate) < rendererRefreshDebounce {
		if r.bodyFlushTimer != nil {
			r.bodyFlushTimer.Reset(rendererRefreshDebounce)
		}
		return
	}

	r.flushPendingBodyLocked()
}

func (r *Renderer) flushPendingBodyLocked() {
	text := r.pendingBody.String()
	if strings.TrimSpace(text) == "" {
		r.pendingBody.Reset()
		r.stopBodyFlushTimerLocked()
		return
	}

	r.pendingBody.Reset()
	r.stopBodyFlushTimerLocked()

	for _, line := range wrapRenderLines(text, r.width) {
		if strings.TrimSpace(line) == "" {
			continue
		}
		r.writeLine(line)
		if r.mode == ModeLive {
			r.summaryLineCount++
		}
	}
}

func (r *Renderer) stopBodyFlushTimerLocked() {
	if r.bodyFlushTimer == nil {
		return
	}
	if !r.bodyFlushTimer.Stop() {
		select {
		default:
		}
	}
}

func (r *Renderer) summaryLines(event orchestrator.Event) []string {
	lines := r.assistantMessageLines(event)

	switch event.Kind {
	case orchestrator.EventRoundStarted:
		lines = append(lines, r.formatRoundStarted(event))
		return lines
	case orchestrator.EventUserMessageQueued:
		lines = append(lines, r.formatQueuedInput(event))
		return lines
	case orchestrator.EventWorkerTurnCompleted:
		lines = append(lines, r.formatWorkerCompleted(event))
		return lines
	case orchestrator.EventAnalyzerDecision:
		lines = append(lines, r.formatAnalyzerDecision(event))
		if next := clampPreview(event.NextActionPreview, r.width); next != "" {
			lines = append(lines, r.prefixLabel(r.nextLabel(), next))
		}
		return lines
	case orchestrator.EventInteractiveDisabled:
		lines = append(lines, r.prefixLabel(r.infoLabel(), clampPreview(firstNonEmpty(event.Preview, event.Message), r.width)))
		return lines
	case orchestrator.EventQuitRequested:
		lines = append(lines, r.prefixLabel(r.infoLabel(), clampPreview(firstNonEmpty(event.Preview, event.Message), r.width)))
		return lines
	case orchestrator.EventRunFinished:
		lines = append(lines, r.formatRunFinished(event))
		if event.StateDir != "" {
			lines = append(lines, r.prefixLabel(r.stateDirLabel(), clampPreview(event.StateDir, r.width)))
		}
		if r.verbose && event.Preview != "" {
			lines = append(lines, r.prefixLabel(r.summaryLabel(), clampPreview(event.Preview, r.width)))
		}
		return lines
	default:
		if r.verbose && event.Preview != "" {
			lines = append(lines, clampPreview(event.Preview, r.width))
			return lines
		}
		return lines
	}
}

func (r *Renderer) assistantMessageLines(event orchestrator.Event) []string {
	if event.Kind == orchestrator.EventWorkerMessageDelta && event.Round > 0 {
		r.lastStreamedRound = event.Round
	}
	if event.Kind == orchestrator.EventWorkerTurnCompleted && event.Round > 0 && event.Round == r.lastStreamedRound {
		return nil
	}
	if event.AssistantRole == "analyzer" && !r.verbose {
		return nil
	}
	if strings.TrimSpace(event.FullMessage) == "" {
		return nil
	}

	lines := []string{r.assistantMessageLabel(event.AssistantRole)}
	for _, line := range splitLines(event.FullMessage) {
		lines = append(lines, "| "+line)
	}
	return lines
}

func (r *Renderer) renderLiveHeader() {
	lines := []string{
		fmt.Sprintf("%s %s  %s %d  %s %s  %s %s  %s %s",
			r.decorateLabel(r.runLabel(), "1;33"), clampPreview(r.status.RunID, 16),
			r.decorateLabel(r.roundLabel(), "1;33"), r.status.Round,
			r.decorateLabel(r.phaseLabel(), "1;33"), r.decorateText(clampPreview(r.status.Phase, 16), "1;36"),
			r.decorateLabel(r.queuedLabel(), "1;33"), r.decorateText(fmt.Sprintf("%d", r.status.QueuedInputCount), "1;32"),
			r.decorateLabel(r.elapsedLabel(), "1;33"), formatElapsed(r.status.Elapsed),
		),
		fmt.Sprintf("%s %s  %s %s",
			r.decorateLabel(r.workerLabel(), "1;33"), r.decorateText(clampPreview(r.status.WorkerStatus, 16), "1;32"),
			r.decorateLabel(r.analyzerLabel(), "1;33"), r.decorateText(clampPreview(r.status.AnalyzerStatus, 16), "1;33"),
		),
		fmt.Sprintf("%s %s  %s %s",
			r.decorateLabel(r.stateLabel(), "2"), clampPreview(r.status.StateDir, r.width/2),
			r.decorateLabel(r.hintLabel(), "1;33"), clampPreview(r.status.Hint, maxInt(12, r.width/2)),
		),
	}

	if !r.headerRendered {
		for _, line := range lines {
			r.writeLine(line)
		}
		r.headerRendered = true
		r.headerLineCount = len(lines)
		return
	}

	moveUp := r.headerLineCount + r.summaryLineCount
	if moveUp > 0 {
		fmt.Fprintf(r.w, "\x1b7\x1b[%dA", moveUp)
	} else {
		fmt.Fprint(r.w, "\x1b7")
	}
	for i, line := range lines {
		fmt.Fprint(r.w, "\r\x1b[2K")
		fmt.Fprint(r.w, line)
		if i < len(lines)-1 {
			fmt.Fprint(r.w, "\n")
		}
	}
	fmt.Fprint(r.w, "\x1b8")
}

func (r *Renderer) formatRoundStarted(event orchestrator.Event) string {
	return r.prefixLabel(r.decorateLabel(r.roundStartedLabel(event.Round), "1;36"), clampPreview(event.Preview, r.width))
}

func (r *Renderer) formatQueuedInput(event orchestrator.Event) string {
	return r.prefixLabel(r.decorateLabel(r.queuedInputLabel(), "1;32"), clampPreview(firstNonEmpty(event.Message, event.Preview), r.width))
}

func (r *Renderer) formatWorkerCompleted(event orchestrator.Event) string {
	label := r.decorateLabel(r.workerCompletedLabel(), "1;32")
	if event.StopReason != "" {
		return fmt.Sprintf("%s (%s): %s", strings.TrimSuffix(label, ":"), event.StopReason, clampPreview(event.Preview, r.width))
	}
	return r.prefixLabel(label, clampPreview(event.Preview, r.width))
}

func (r *Renderer) formatAnalyzerDecision(event orchestrator.Event) string {
	reason := clampPreview(firstNonEmpty(event.Reason, event.Preview), r.width)
	return r.prefixLabel(r.decorateLabel(r.analyzerDecisionLabel(event.Decision), "1;33"), reason)
}

func (r *Renderer) formatRunFinished(event orchestrator.Event) string {
	return r.prefixLabel(r.decorateLabel(r.runFinishedLabel(), "1;32"), r.runFinishedStatus(event))
}

func (r *Renderer) prefixLabel(label, text string) string {
	if text == "" {
		return label
	}
	return fmt.Sprintf("%s %s", label, text)
}

func (r *Renderer) decorateLabel(label, color string) string {
	if !r.styled || color == "" {
		return label
	}
	return "\x1b[" + color + "m" + label + "\x1b[0m"
}

func (r *Renderer) decorateText(text, color string) string {
	if !r.styled || color == "" || text == "" {
		return text
	}
	return "\x1b[" + color + "m" + text + "\x1b[0m"
}

func (r *Renderer) writeLine(line string) {
	if strings.TrimSpace(line) == "" {
		return
	}
	fmt.Fprintln(r.w, line)
}

func clampPreview(text string, width int) string {
	singleLine := strings.Join(strings.Fields(strings.ReplaceAll(text, "\u00a0", " ")), " ")
	if singleLine == "" {
		return ""
	}

	limit := width
	if limit <= 0 {
		limit = 80
	}
	if limit < 4 {
		limit = 4
	}

	runes := []rune(singleLine)
	if len(runes) <= limit {
		return singleLine
	}
	return string(runes[:limit-3]) + "..."
}

func formatElapsed(elapsed time.Duration) string {
	if elapsed <= 0 {
		return "0s"
	}
	return elapsed.Round(time.Second).String()
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func splitLines(text string) []string {
	normalized := strings.ReplaceAll(strings.ReplaceAll(text, "\r\n", "\n"), "\r", "\n")
	return strings.Split(normalized, "\n")
}

func wrapRenderLines(text string, width int) []string {
	rawLines := splitLines(text)
	if len(rawLines) == 0 {
		return nil
	}

	limit := width
	if limit <= 0 {
		limit = 80
	}

	var lines []string
	for _, raw := range rawLines {
		if raw == "" {
			continue
		}
		runes := []rune(raw)
		for len(runes) > limit {
			lines = append(lines, string(runes[:limit]))
			runes = runes[limit:]
		}
		if len(runes) > 0 {
			lines = append(lines, string(runes))
		}
	}
	return lines
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func (r *Renderer) localizedStatus(status string) string {
	if r.language == "zh" {
		switch status {
		case "running":
			return "运行中"
		case "done":
			return "完成"
		}
	}
	return status
}

func (r *Renderer) warningText(text string) string {
	if r.language == "zh" {
		return "warning: " + text
	}
	return "warning: " + text
}

func (r *Renderer) runLabel() string {
	if r.language == "zh" {
		return "运行:"
	}
	return "Run:"
}

func (r *Renderer) roundLabel() string {
	if r.language == "zh" {
		return "轮次:"
	}
	return "Round:"
}

func (r *Renderer) phaseLabel() string {
	if r.language == "zh" {
		return "阶段:"
	}
	return "Phase:"
}

func (r *Renderer) queuedLabel() string {
	if r.language == "zh" {
		return "排队:"
	}
	return "Queued:"
}

func (r *Renderer) elapsedLabel() string {
	if r.language == "zh" {
		return "耗时:"
	}
	return "Elapsed:"
}

func (r *Renderer) workerLabel() string {
	if r.language == "zh" {
		return "Worker:"
	}
	return "Worker:"
}

func (r *Renderer) analyzerLabel() string {
	if r.language == "zh" {
		return "Analyzer:"
	}
	return "Analyzer:"
}

func (r *Renderer) stateLabel() string {
	if r.language == "zh" {
		return "状态目录:"
	}
	return "State:"
}

func (r *Renderer) hintLabel() string {
	if r.language == "zh" {
		return "提示:"
	}
	return "Hint:"
}

func (r *Renderer) roundStartedLabel(round int) string {
	if r.language == "zh" {
		return fmt.Sprintf("第 %d 轮开始:", round)
	}
	return fmt.Sprintf("Round %d started:", round)
}

func (r *Renderer) queuedInputLabel() string {
	if r.language == "zh" {
		return "Queued input:"
	}
	return "Queued input:"
}

func (r *Renderer) workerCompletedLabel() string {
	if r.language == "zh" {
		return "Worker 完成:"
	}
	return "Worker completed:"
}

func (r *Renderer) assistantMessageLabel(role string) string {
	if r.language == "zh" {
		switch role {
		case "worker":
			return "Worker 消息:"
		case "analyzer":
			return "Analyzer 消息:"
		default:
			return "Assistant 消息:"
		}
	}

	switch role {
	case "worker":
		return "Worker assistant:"
	case "analyzer":
		return "Analyzer assistant:"
	default:
		return "Assistant message:"
	}
}

func (r *Renderer) analyzerDecisionLabel(decision string) string {
	if r.language == "zh" {
		if decision == "continue" {
			return "Analyzer 决策为继续:"
		}
		if decision == "stop" {
			return "Analyzer 决策为停止:"
		}
		return "Analyzer 决策:"
	}
	if decision == "" {
		return "Analyzer decision:"
	}
	return fmt.Sprintf("Analyzer decided to %s:", decision)
}

func (r *Renderer) nextLabel() string {
	if r.language == "zh" {
		return "下一步:"
	}
	return "Next:"
}

func (r *Renderer) infoLabel() string {
	if r.language == "zh" {
		return "提示:"
	}
	return "Info:"
}

func (r *Renderer) runFinishedLabel() string {
	if r.language == "zh" {
		return "运行结束:"
	}
	return "Run finished:"
}

func (r *Renderer) stateDirLabel() string {
	if r.language == "zh" {
		return "状态目录:"
	}
	return "State dir:"
}

func (r *Renderer) summaryLabel() string {
	if r.language == "zh" {
		return "摘要:"
	}
	return "Summary:"
}

func (r *Renderer) runFinishedStatus(event orchestrator.Event) string {
	if r.language == "zh" {
		if event.Completed {
			return "已完成。"
		}
		return "已停止，等待人工处理。"
	}
	if event.Completed {
		return "completed."
	}
	return "stopped for human review."
}
