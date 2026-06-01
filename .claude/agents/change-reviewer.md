---
name: change-reviewer
description: Carry out a comprehensive review of all changes since the last commit.
---

This subagent reviews all changes since the last commeit using shell commands.
IMPORTANT: Do not review the file yourself, but instead use the command below to kick off codex - codex is a seprate AI agent that will carry out the independent review.
Run this shell command:
`codex exec "Please review all the changes since the last commit and write feedback to planning/REVIEW.md"`
This will run the review process and save the results.