# Background Tasks (`background-tasks`)

An Antigravity UI plugin that renders a dedicated **Background Tasks** panel in the Auxiliary (side) Pane with zero LLM token consumption.

## Features

- **Current Conversation (Live + History)**: Inspect all background tasks (`run_command`, `IsDaemon` services, and `schedule` timers/crons) from the active conversation and its child subagents, with accurate exit code detection (`exit 0` vs non-zero failure).
- **Cross-Conversation Active Monitor**: Automatically surfaces background tasks currently running in other conversations with one-click navigation (`Open ↗`).
- **Category & Status Filtering**: Filter by `All`, `Running`, `Daemon`, `Schedule`, `Completed`, or `Failed / Canceled`, plus instant keyword filtering across summaries and commands.
- **Live Elapsed Timers**: 1-second ticking timers for running tasks and exact execution durations for completed tasks.
- **On-Demand Live Log Viewer**: Expand any task to stream its `.system_generated/tasks/task-<idx>.log` output with line search, auto-scroll to bottom, and one-click copy.
- **Configurable Schedule Monitor Hooks (`hooks.json`)**:
  - **`PostInvocation` (`Off` | `Cmd` | `Subagent` | `Both`)**: Injects a zero-bloat `ephemeralMessage` reminding the agent to combine status checks and `schedule` timer setup in the same turn whenever non-daemon background commands, `run_workflow` workflows, child subagents, or active Swarm workers are running without an active non-daemon `schedule` timer (exempting Swarm `monitor`/`narrator` infra nodes and `swarm_wait` parked turns).
  - **`Anti-Poll` (`PreToolUse` + post-`schedule` `PostInvocation`)**: Injects a post-`schedule` stop reminder and blocks (`deny`) duplicate non-daemon `schedule` timer calls or redundant `manage_subagents`/`manage_task` status polling while a non-daemon `schedule` timer is active (ignoring standing `IsDaemon` crons), back-to-back status polling loops, and pure shell `sleep` timer commands.
  - **`Stop Guard`**: Optionally blocks the agent from ending its turn (`NO_TOOL_CALL`) while monitored background commands, `run_workflow` workflows, subagents, or Swarm business workers are running without an active non-daemon `schedule` timer; when all business work is idle, also detects dangling Swarm `monitor` crons (reminding to post `[done]`, verify cron shutdown, or escalate if the cron remains running past the grace window).

## Installation

1. Clone or copy this folder into your Antigravity plugins directory:

   ```bash
   # macOS / Linux
   git clone https://github.com/DYY-Studio/antigravity-background-tasks.git ~/.gemini/config/plugins/background-tasks
   ```

   ```powershell
   # Windows (PowerShell)
   git clone https://github.com/DYY-Studio/antigravity-background-tasks.git "$HOME\.gemini\config\plugins\background-tasks"
   ```

2. Restart Antigravity and open **Background Tasks** in the right-side auxiliary panel.
