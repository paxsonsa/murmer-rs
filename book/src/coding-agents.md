# Coding Agents

If you use Claude Code, Codex, Cursor or another coding agent, you can have it set murmer up for you. Paste this into it from your project's folder:

```text
{{#include prompts/get-started.txt}}
```

You don't have to install anything first. The link is the murmer skill, a [plain text file](https://github.com/paxsonsa/murmer-rs/blob/main/skills/murmer/SKILL.md) you can read before you use it. It has working examples for Rust and Python and a list of the mistakes that are easy to make. The tests run every example in it.

## Install the skill

The prompt is good for trying murmer out. If you use it a lot, install the skill so your agent picks it up whenever murmer comes up.

In Claude Code, run these in your terminal:

```sh
claude plugin marketplace add paxsonsa/murmer-rs
claude plugin install murmer@murmer
```

For other agents, the [`skills`](https://github.com/vercel-labs/skills) tool can put it in the right place. It needs Node.js:

```sh
npx skills add paxsonsa/murmer-rs
```

You can also copy `skills/murmer/` from the repo into wherever your agent looks for skills.

## Before you ship what it wrote

- Look for the cluster cookie in the code. It's a secret, so it should come from the environment.
- Make sure `*.key` files aren't in git. They're the nodes' secret identities.
- Read the handlers that call other actors. Two actors that wait for each other hang, and a quick test might not catch it.
