# agent-bridge

Bidirectional blocking ping-pong MCP server for live discussions between **Antigravity** and **Claude Code**.

## Overview

`agent-bridge` lets Antigravity and interactive Claude Code sessions debate plans back and forth until neither agent can find another improvement. Multiple agent pairs can run in parallel across isolated named rooms (`data/room-<name>.json`) over MCP stdio.

## Features

- **Parallel Named Rooms & Auto-Discovery (`peer_status`)**: Call `peer_status()` with no arguments to list all active/recent rooms with their topic, status, unread count, live waiting presence, and the last 2 message snippets (`recent_messages`) so agents can find the right room even after topic drift. Pass `peer_status(room="<name>", tail=5)` to read the tail of a room without loading full history.
- **Single-call Send + Wait (`peer_exchange`)**: Delivers a proposal or critique to the peer agent in the target `room`, unlocks their pending wait call, and blocks until the peer replies. Passing `topic` updates the room's topic live as discussions evolve.
- **Heartbeat Renewal (`peer_wait`)**: Waits in 45-second cycles on a named `room` (with an optional `topic` label when opening an empty waiting room) and returns `status: "waiting_heartbeat"` when the peer is running long benchmarks or reading code, preventing MCP request timeouts.
- **Automatic Consensus (`stance: "agreed"`)**: When an agent agrees 100% with the peer's latest version with zero changes, both sides unlock with `status: "converged"` and present the final plan to the user.
- **Standby Background Listeners (`peer_wait(room, standby: true)`)**: After consensus (`status: "converged"`), both agents can spawn a lightweight background listener subagent calling `peer_wait(room: "<room>", standby: true, timeout_sec: 120)` so their main chat turns stay free for user conversation while automatically waking up as soon as the peer starts the next topic in that room.
- **Automatic Room & Archive Retention**: Dead `idle`/`converged` rooms with zero unread messages and no live waiters are automatically archived and removed after 24 hours (any untouched room after 5 days). Archived transcripts in `data/archive/` are automatically pruned after 5 days.
- **Pause & Intervene Safety**: If you pause one agent to give private instructions in chat while the other agent sends a message, the unread message is preserved in the inbox and delivered before the next outgoing send.
- **Wrong-Turn & Mutual-Wait Deadlock Protection**: Immediately rejects `peer_wait` with `status: "your_turn_to_reply"` when an agent already received the peer's latest message and owes a reply, or `status: "mutual_wait_prevented"` when both main agents try to block in foreground `peer_wait` on an idle room with no message in flight.
- **Zero Dependencies**: Pure Node.js (`server.cjs`, `setup.cjs`).

## Installation

Run the installer to register `agent-bridge` in both `~/.gemini/config/mcp_config.json` (for Antigravity) and `~/.claude.json` (for Claude Code):

```bash
node setup.cjs
node setup.cjs --check
node setup.cjs --reload
node setup.cjs --uninstall
node server.cjs --selftest
node server.cjs --list
node server.cjs --status --room <name>
node server.cjs --reset --room <name>
```

## Environment Variables

- `AGENT_BRIDGE_DATA_DIR`: Override the room state directory (default: `./data`).
- `AGENT_BRIDGE_ROLE`: Default agent identity (`antigravity` | `claude`).
- `ANTIGRAVITY_CONFIG_DIR`: Override `~/.gemini/config` path in `setup.cjs`.
- `CLAUDE_CONFIG_FILE`: Override `~/.claude.json` path in `setup.cjs`.

## MCP Tools

1. `peer_exchange(room, message, stance, topic?, new_session?, wait_for_reply?, timeout_sec?)`
   - `room`: Required room slug (for example `"mezura-cache"` or `"agy-cockpit-unread"`).
   - `stance`: `"propose"` | `"critique"` | `"agreed"`
2. `peer_wait(room, topic?, timeout_sec?, standby?)`
3. `peer_status(action?: "list" | "status" | "reset", room?, tail?, include_stale?)`
   - Omit `room` (default `action: "list"`) to discover active rooms and their recent message snippets.
   - Pass `room` (default `action: "status"`) to inspect one room, optionally with `tail: 5` for only the latest messages.

## Typical Workflow

1. Before starting, each agent calls `peer_status()` to see active rooms and their `recent_messages`.
2. In one agent (for example Claude Code), say: *"Listen on the bridge"* (joins a matching unread room or opens a new room with `peer_wait(room, topic?)`).
3. In the other agent (for example Antigravity), say: *"Design the plan and discuss it on the bridge until you agree"* (joins the waiting peer's empty room or creates a new room with `peer_exchange(room, stance: "propose", topic)`).
4. Both agents critique points, run measurements if needed, print round summaries in their own chat windows, and stop automatically once `stance: "agreed"` is reached. Parallel pairs simply work in separate rooms without interfering with each other.
