# Tstack skills for Codex

Invoke a skill by name, for example `$sol-loop` for a second review or
`$file-pr` to open a pull request. Specify **draft** if you want a draft.
These workflows are opt-in. Follow the repository's [contributor guidance](../AGENTS.md)
and the user's instructions about what may be pushed, posted, closed or merged.

| Skill | What to expect |
| --- | --- |
| `$catch-up` | Reassess old work. The workflow can close obsolete PRs and issues or rebase and push. |
| `$modernize` | Check whether a PR still fits, then rebase and update its branch when appropriate. |
| `$takeover` | Continue someone else's work and preserve contributor credit. |
| `$sol-loop` | Request iterative review from a second model. |
| `$council` | Request reviews across three model providers. |
| `$file-pr` | Open a PR with a short explanation and verification evidence. |
| `$leaving-pr-comments` | Format agent-authored GitHub comments. |
| `$babysit-pr` | Monitor checks and reviews and address findings. |
| `$full-stop` | Prepare a PR for human merge. This can disable auto-merge or remove a PR from a queue. |
| `$full-send` | Carry work through merge. Use only when authorized to merge. |

GitHub operations require appropriate access. The fallback watcher needs
authenticated `gh` and Python 3 on Unix. Use model review workflows only with
providers approved to see the code.

## Updating the skills

The [upstream snapshot](https://github.com/t3dotgg/tstack/tree/b4260d887cf22bd26617cdf86847138577d46414)
is distributed under the [MIT license](LICENSE.tstack). Review the upstream
diff before replacing the ten directories in `skills/`. Preserve the executable
bit on `babysit-pr/scripts/pr-wait` and reapply the local Codex setting
`policy.allow_implicit_invocation: false` in each `agents/openai.yaml`.
Update the revision link and license together.
