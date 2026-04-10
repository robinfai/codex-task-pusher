# codex-task-pusher

`codex-task-pusher` is a Go CLI that drives Codex through ACP, keeps a worker session moving, and asks a fresh analyzer session whether the task should continue after each stop.

`--cwd` must point to an existing absolute directory.

## Requirements

- Go `1.22` or newer

## Usage

```bash
go run ./cmd/codex-task-pusher run \
  --cwd /absolute/workspace/path \
  --task "Implement the feature end to end"
```

Read the task from stdin:

```bash
printf '%s\n' "Implement the feature end to end" | \
  go run ./cmd/codex-task-pusher run --cwd /absolute/workspace/path --task -
```

## Defaults

- Worker mode: `auto`
- Analyzer mode: `read-only`
- Max rounds: `12`
- State dir: `<cwd>/.codex-task-pusher/runs`

## Runtime Output And Manual Input

- Progress events are printed to `stderr` while the run is active.
- Main worker text is streamed to `stderr` during active worker turns as a debounced continuous body instead of per-chunk event lines.
- Final summary is printed to `stdout`.
- When the initial task is provided via `--task "<text>"`, you can type extra lines into stdin while the process is running.
- Each non-empty line is queued as a supplemental instruction for the main worker agent and is attached to the next worker round.
- If you use `--task -`, stdin is consumed for the initial task, so interactive line input is not available in that run.

## Saved State

Each run creates a new directory under the state dir with:

- `metadata.json`
- `worker.stream.ndjson`
- `rounds/round-XX-worker-turn.json`
- `rounds/round-XX-analyzer.stream.ndjson`
- `rounds/round-XX-analyzer-turn.json`
- `rounds/round-XX-decision.json`

## Verification

```bash
go test ./...
```
