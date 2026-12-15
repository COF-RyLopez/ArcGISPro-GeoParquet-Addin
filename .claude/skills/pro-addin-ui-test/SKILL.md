---
name: pro-addin-ui-test
description: "Prepare the Windows ArcGIS Pro UI test run for a PR: change-specific test steps plus the full button-and-control checklist in docs/testing/windows-ui-test.md. Use when opening a PR that touches Views/, Config.daml or user-visible behavior, and when a control is added, removed or renamed."
---

# ArcGIS Pro UI test run

The add-in's UI only runs inside ArcGIS Pro on Windows. Cloud and macOS agents
can't click it, so every user-visible PR gets a Windows test run by Ryan's
Windows agent, which posts one results comment on the PR.

## When opening a PR

1. Write **Windows test steps** for what the PR changed: numbered, each with
   the exact clicks and the expected result. Post them as a PR comment
   headed `## Windows test steps`.
2. If the PR adds, removes or renames a ribbon button or pane control,
   update Part B of `docs/testing/windows-ui-test.md` in the same PR.
3. Point the run at `docs/testing/windows-ui-test.md`: the agent runs the
   PR's steps as Part A, then Part B.

## What the Windows agent has

- The **ArcGIS Pro MCP server** from the ArcGIS Pro Assistant, for checking
  results inside Pro (layers, group names, row counts, data sources,
  definition queries). It generally can't press add-in buttons.
- **Screen control** for clicking the ribbon, panes and dialogs.
- A terminal for `git` and `dotnet test`.

## Gotchas

- `dotnet test` on that PC: Application Control blocks DuckDB extensions in
  user folders, so spatial tests show **Skipped** there. That's expected.
- Right after a project opens, give Pro a few seconds before clicking add-in
  buttons; screenshots after each step make failures easy to read.
- Never ask the agent to merge, approve or mark a PR ready.
