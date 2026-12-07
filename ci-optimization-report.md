# CI optimization report

## Restart checklist

- [x] Read the repository guidance, CI documentation, workflows, and the scripts they invoke. Record the baseline and public timings.
- [x] Add and validate change detection and PR/default-branch CI gating.
- [x] Apply deployment filtering and evaluate dependency caching.
- [ ] Complete workflow and command validation, then estimate savings and document owner actions.

After a restart, read this checklist and `git log --oneline` before continuing.

## Baseline

Inventory at `d2b83d1`. Both jobs use GitHub-hosted `ubuntu-latest`. There are no local composite actions, matrices, or scheduled Actions workflows.

| Workflow and triggers                                                              | Job      | What it verifies                                                                                                                                                                                                                             | Typical successful run                           |
| ---------------------------------------------------------------------------------- | -------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------ |
| CI (`ci.yml`), every push and pull request                                         | `bun`    | Frozen Bun install, generated Worker declarations with a clean diff, Prettier, ESLint, both TypeScript projects, the offline Bun suite, the real workerd suite, a Wrangler packaging dry-run, and the two live-fork Anvil tests              | 33–47 seconds, median 43 seconds across 19 jobs  |
| Workers Deploy (`workers-deploy.yml`), pushes to `development` and manual dispatch | `deploy` | On `development`, frozen Bun install, the complete offline gate, Wrangler packaging dry-run, existing credential presence check, production deployment, and public runtime, version, asset, health, JWKS, and anonymous-session smoke checks | 36–40 seconds, median 38 seconds across two jobs |

Durations use successful job start and completion times from the unauthenticated public Actions API. The sample lists the 30 latest runs and includes completed Bun-era jobs from October 18 onward. One cancelled run in each workflow lasted about 220 seconds and is excluded from the medians. Several pull-request updates also ran CI on the feature-branch push, paying twice for the same change. [Public Actions runs](https://api.github.com/repos/ubiquity/checkout.ubq.fi/actions/runs?per_page=30)

## CI changes

Every existing pull-request event, including draft PR events, starts `changes`. It uses a full checkout to compare the event's base and head at their Git merge base. The NUL-delimited comparison treats renames as a deletion and an addition. The Markdown-only paths are `README.md`, `DECISIONS.md`, `ci-optimization-report.md`, and Markdown under `docs/`. That path runs the existing repository-wide Prettier check in `changes` and reports `bun` as skipped. A failed classification or formatting check also triggers `bun` so the existing required check can enforce the full gate.

Other paths trigger `bun`. PRs confined to `public/`, `tests/`, `worker.ts`, `worker-configuration.d.ts`, `tsconfig.worker.json`, or `wrangler.jsonc` skip only Foundry setup and Anvil. The demo serves its own assets and uses the shared application and its own Bun entry. Changes to that shared code, the demo, workflow files, lockfiles, toolchain versions, shared configuration, or any unclassified path run the complete command sequence.

`development` and tag pushes run the full `bun` job directly. Feature-branch updates use the PR event, and each PR or CI ref cancels its own superseded runs. The `changes` timeout is five minutes and the `bun` timeout is ten minutes, with headroom for fresh installs and the two Anvil tests' two-minute limits. Full Git history is needed only by `changes`. Checkout credentials are disabled in both jobs. The existing Bun and Foundry action versions are now pinned to their resolved commits.

Bun 1.4.0 has a Git-based `--changed` mode that selected 7 of 13 offline test files for the historical auth change. The import graph omits filesystem dependencies, such as the assets read by `fetchPublicAsset` and the Worker entry and harness built by `Bun.build`. CI keeps the full offline and workerd suites whenever `bun` runs.

The classifier passed local cases for a divergent PR base, Markdown with a newline in its path, a public asset, the Worker entry, a shared module, a workflow file, the lockfile, unknown configuration under `docs/`, a rename from source into docs, and a missing comparison SHA.

## Deployment and caching

Automatic deployment ignores four known documentation files in `paths-ignore`: `README.md`, `DECISIONS.md`, `docs/bun-workers-migration-blueprint.md`, and this report. Keeping the list finite also constrains how much of GitHub's 300-file path-filter window ignored paths can occupy. Manual deployment from `development` still runs the existing job. Eligible deployments use the serial, non-cancelling group, a 30-minute timeout for external publishing and smoke requests, the frozen install, the complete offline gate, the packaging dry-run, the production deployment, and public smoke verification. The deploy checkout is shallow with credentials disabled.

Setup Bun already caches the exact Bun executable. The existing Foundry cache also stays in place. A new dependency cache would restore a large package tree to save a median one-second frozen install. Locally a clean install took 0.75 seconds and produced a 281 MiB package cache, and an install with that cache already on disk took 0.12 seconds. Every job still installs from the lockfile and rebuilds and checks its outputs.
