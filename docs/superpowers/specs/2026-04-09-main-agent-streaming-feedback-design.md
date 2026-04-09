# Main Agent Streaming Feedback Design

## Summary

The CLI should show timely main-agent output while a worker turn is still running. Today, ACP `agent_message_chunk` updates are collected inside the ACP client and only become visible after the worker turn completes. This design introduces worker streaming progress events that are aggregated by line and by a short time window, then rendered in the terminal without turning the output into noisy raw chunks.

## Goals

- Show the main worker agent's in-progress text output during execution.
- Keep terminal output readable by aggregating chunks instead of printing every raw fragment.
- Preserve the current worker/analyzer orchestration flow and final completion semantics.
- Avoid duplicate full-message output once the worker turn completes.

## Non-Goals

- Streaming analyzer output in the terminal.
- Exposing raw ACP protocol payloads directly to users.
- Adding a CLI flag to enable the feature for the first iteration.

## Current Problem

The current pipeline already receives ACP `agent_message_chunk` updates in the ACP client. Those updates are merged into `TurnResult.FinalText`, but they do not cross the orchestrator event boundary. The UI renderer therefore only shows worker content after `worker_turn_completed`, which leaves long-running turns with very little visible feedback.

## Recommended Approach

Implement streaming feedback in the orchestrator layer.

This keeps the ACP client responsible for transport and session updates, while the orchestrator remains responsible for turning runtime activity into user-facing progress events. The UI renderer can then consume a dedicated streaming event without understanding ACP protocol details.

## Alternatives Considered

### 1. Aggregate in the ACP client

This would be close to the data source and reusable, but it would also push presentation-oriented behavior into the transport layer. That would blur the layering between ACP transport, orchestration, and UI.

### 2. Read raw NDJSON files during execution

This would minimize code changes, but it would not be truly real-time and would couple user-visible behavior to raw protocol logs. It is brittle and not acceptable as the primary implementation.

## Design

### Event Model

Add a new orchestrator event kind for worker streaming output.

- Event name: `worker_message_delta`
- Scope: worker only
- Payload:
  - `RunID`
  - `Round`
  - `Phase`
  - `Message` or `FullMessage` containing only the newly flushed text
  - existing timing and queue metadata where available

Existing event kinds remain unchanged:

- `worker_started`
- `worker_turn_completed`
- `analyzer_started`
- `analyzer_decision`
- `run_finished`

### ACP Update Subscription

Expose session update subscription from the ACP client so the orchestrator can observe updates while `Prompt` is running.

The ACP client should continue building `TurnResult.FinalText` exactly as it does today. The new subscription path is additive and must not change final prompt behavior.

Expected orchestrator behavior during a worker turn:

1. Subscribe to worker session updates.
2. Listen for `agent_message_chunk` updates only.
3. Feed text chunks into a small streaming aggregator.
4. Emit `worker_message_delta` events when the aggregator flushes.
5. Flush any remaining buffered text before the worker turn completes or errors.
6. Unsubscribe when the turn finishes.

### Aggregation Rules

The aggregator should optimize for readability over absolute minimum latency.

- Flush immediately when a newline is observed.
- Flush buffered text after a short quiet window when no newline arrives.
- Initial quiet-window target: `150ms`.
- Emit only newly accumulated text, never the full text seen so far.
- Split oversized flushes into multiple lines if needed so terminal output stays manageable.
- Preserve user-facing text content as emitted by the worker, with only minimal line-oriented normalization required for terminal rendering.

### Rendering Behavior

#### Plain Mode

Render each aggregated worker delta as an appended log line or short block.

Examples:

- `Worker streaming: Inspecting orchestrator event flow`
- `Worker streaming: Wiring ACP update subscription`

The renderer should not attempt to rewrite prior lines in plain mode.

#### Live Mode

Keep the existing live header and status area. Streamed worker text should be appended in the body area below the header. The header should continue to show status and hints, but streamed worker text should not be placed inside the header because that would cause excessive redraw noise.

### Completion Behavior

The renderer should continue to show the existing `worker_turn_completed` summary line, but it should not reprint the full worker message after streaming has already exposed that text.

The `worker_turn_completed` event remains useful for:

- stop reason display
- compact turn summary
- compatibility with existing event consumers

### Error Handling And Fallback

- If the worker prompt fails after some streamed text has already arrived, keep the streamed text visible and surface the existing failure path as usual.
- If buffered text remains when the turn ends or errors, flush it once before completion.
- If update subscription is unavailable for a given runner implementation, the system should fall back to the current behavior with no streaming output.
- Analyzer output remains non-streaming in this change to avoid interleaved multi-agent body output.

## Data Flow

1. Worker turn starts.
2. Orchestrator subscribes to worker session updates.
3. ACP client receives `session/update` notifications.
4. Orchestrator consumes worker `agent_message_chunk` updates through the subscription.
5. Aggregator emits readable `worker_message_delta` events.
6. Renderer prints those deltas in the terminal.
7. Worker turn completes and `worker_turn_completed` emits a compact summary.
8. Analyzer proceeds unchanged.

## Testing Strategy

### ACP Layer

- Verify session updates can be observed during `Prompt`.
- Verify the additive subscription path does not break `TurnResult.FinalText`.
- Verify `agent_message_chunk` handling remains correct when trailing updates arrive after the prompt RPC response.

### Orchestrator Layer

- Verify worker chunks are aggregated into `worker_message_delta` events.
- Verify newline-triggered flushes happen immediately.
- Verify quiet-window flushes happen when no newline arrives.
- Verify buffered text is flushed before completion or error.
- Verify event ordering remains coherent with existing start/completion/decision events.

### UI Layer

- Verify plain mode prints streaming worker output in human-readable form.
- Verify live mode keeps the header intact while appending streamed body output.
- Verify `worker_turn_completed` still prints a concise summary.
- Verify completed turns do not duplicate the entire already-streamed worker body.

## Risks And Mitigations

### Risk: terminal noise

Mitigation: aggregate by newline and short quiet window instead of printing every chunk.

### Risk: duplicated content

Mitigation: streamed deltas are incremental, and completion output remains summary-oriented.

### Risk: layering drift

Mitigation: keep ACP transport generic and place UI-facing aggregation in the orchestrator.

## Implementation Outline

1. Extend the ACP runner/client surface to expose session updates to the orchestrator.
2. Add a worker streaming aggregator in the orchestrator.
3. Emit `worker_message_delta` events during worker turns.
4. Teach the renderer to print those streaming events in plain and live modes.
5. Update tests across ACP, orchestrator, and UI.

## Success Criteria

- During a long-running worker turn, the user sees timely main-agent text before the turn completes.
- Output remains readable and does not degrade into raw chunk spam.
- Existing end-of-turn summaries and analyzer behavior continue to work.
- Test coverage proves streaming behavior without regressing the current final-text path.
