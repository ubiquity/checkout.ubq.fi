# CI optimization report

## Restart checklist

- [x] Read the repository guidance, CI documentation, workflows, and the scripts they invoke. Record the baseline and public timings.
- [x] Add and validate change detection and PR/default-branch CI gating.
- [x] Apply deployment filtering and evaluate dependency caching.
- [x] Complete workflow and command validation, then estimate savings and document owner actions.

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

The automatic deployment filter lists `README.md`, `DECISIONS.md`, `docs/bun-workers-migration-blueprint.md`, and this report in `paths-ignore`. Keeping the list finite also constrains how much of GitHub's 300-file path-filter window ignored paths can occupy. Manual deployment from `development` still runs the existing job. Eligible deployments use the serial, non-cancelling group, a 30-minute timeout for external publishing and smoke requests, the frozen install, the complete offline gate, the packaging dry-run, the production deployment, and public smoke verification. The deploy checkout is shallow with credentials disabled.

Setup Bun already caches the exact Bun executable. The existing Foundry cache also stays in place. A new dependency cache would restore a large package tree to save a median one-second frozen install. Locally a clean install took 0.75 seconds and produced a 281 MiB package cache, and an install with that cache already on disk took 0.12 seconds. Every job still installs from the lockfile and rebuilds and checks its outputs.

## Example change sets

| Changes                         | PR `changes`                 | PR `bun` | PR Foundry and Anvil steps | `deploy` on a `development` push with the same changes |
| ------------------------------- | ---------------------------- | -------- | -------------------------- | ------------------------------------------------------ |
| `README.md` only                | Classifies and runs Prettier | Skipped  | Skipped                    | No automatic run                                       |
| `worker.ts` only                | Classifies                   | Runs     | Skipped                    | Runs                                                   |
| `src/rpc.ts` only               | Classifies                   | Runs     | Run                        | Runs                                                   |
| `.github/workflows/ci.yml` only | Classifies                   | Runs     | Run                        | Runs                                                   |

For all four change sets, `bun` runs the entire check sequence, including Anvil, on a `development` or tag push. A manual deploy dispatch on `development` runs `deploy` for every example.

## Validation

| Command or case                                                                                                              | Result                                                                                                                                                                                  |
| ---------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `actionlint -no-color -verbose` using official release 1.7.12                                                                | Exit 0, “Found 0 errors in 2 files”                                                                                                                                                     |
| Bun 1.4.0 `Bun.YAML.parse` over `.github/workflows/*.{yml,yaml}`                                                             | Both workflows parsed with `on` and `jobs` present                                                                                                                                      |
| Exact classifier shell from `ci.yml` in a temporary Git repository                                                           | All eight change-set fixtures and the missing-SHA case behaved as expected                                                                                                              |
| `bun install --frozen-lockfile`, `bun run fmt`, and `bun run check`                                                          | Passed with Bun 1.4.0 and Node 24.20.0, including 76 offline tests and one real workerd test                                                                                            |
| `bun run deploy:types` and `git diff --exit-code -- worker-configuration.d.ts`                                               | Passed, generated declarations matched                                                                                                                                                  |
| `bun run deploy:dry-run`                                                                                                     | Passed, packaged the Worker and all three production assets                                                                                                                             |
| `bun run test:anvil` with Foundry 1.10.1                                                                                     | Both live Base fork tests passed                                                                                                                                                        |
| `bun --no-env-file test main_test.ts src/ --changed=668f13c` and the same option with `tests/worker_test.ts --timeout 60000` | The offline selector ran 33 tests across 7 files. The workerd selector ran zero tests despite changes in `main.ts` and `src/admin_auth.ts`, both dependencies of the production Worker. |

Workflow execution on GitHub and production publication were outside this local validation. The packaging check used Wrangler's dry-run.

## Estimated savings and owner actions

- **Typical source PR update from a repository branch:** approximately **0.5 Linux runner minutes saved**. The two November updates each spent 38 seconds on a duplicate feature-branch job. The new classification job is estimated at seven seconds from historical job setup and checkout times, yielding about 31 seconds saved per update. Worker-only PRs save roughly another eight seconds of Foundry setup and Anvil execution.
- **Docs-only PR update from a repository branch:** approximately **1.2 runner minutes saved**, based on about 84 seconds for the previous push and PR pair and an estimated 12 seconds for classification and Markdown formatting. Merging a change confined to the four deployment-exempt docs also saves about **0.6 minutes** on automatic deployment.
- **Monthly:** approximately **1.0 runner minute saved** at the observed pace of two duplicated source PR updates in the 30 days ending December 7, 2026. The estimate counts those two updates only. These figures measure elapsed runner time. GitHub provides standard hosted runners free for public repositories. [Public Actions runs](https://api.github.com/repos/ubiquity/checkout.ubq.fi/actions/runs?per_page=30) · [GitHub Actions billing](https://docs.github.com/en/billing/concepts/product-billing/github-actions)
- **Owner actions:** none. The existing check names are `CI / bun` and `Workers Deploy / deploy`. The new `CI / changes` check needs no branch protection, settings, or secret updates.

## Post-merge fix

On push `1e3f7ad`, `Deploy production` succeeded at 14:38:44 UTC and `bun run deploy:verify` failed at 14:38:45 with `deployment_version_mismatch`. The push changed both workflows, so it passed the documentation filter. That filter gates the whole workflow. Within the job, deployment and verification run in sequence. Pull requests run the separate CI workflow and cannot trigger production deployment. [Hosted job and step results](https://github.com/ubiquity/checkout.ubq.fi/actions/runs/47844207123/job/146715523082)

`scripts/verify_deployment.ts` reads `x-uos-version` from `/api/health` and requires the same nonempty value on JWKS, HTML, CSS, and JavaScript responses. The Worker sets it from Cloudflare's `UOS_VERSION.id`. The error establishes that a response lacked the header or differed from the first response. The parent used the same verifier immediately after the same deploy command. Neither checkout credential persistence nor the Bun action pin supplies a version input. A rollout observed between requests could explain the timing, but the step results do not identify the response or establish a merge-specific cause.

The deploy job now runs the full smoke check immediately and retries only its exact version-mismatch error. The six attempts span 305 seconds of backoff because JWKS, CSS, and JavaScript can be cached for 300 seconds. Each attempt starts again at health. A single pass must satisfy every assertion, including the anonymous-session check. Other failures stop immediately, and a persistent mismatch fails the job.

Official actionlint 1.7.12 found zero errors in both workflows. Offline runs of the workflow shell with the real verifier and mocked HTTP responses passed immediately for matching versions and on the second attempt for a transient mismatch. Persistent mixed or missing headers exhausted the retries. Failed health and session checks stopped on the first attempt. The PR classifier selected both the full gate and Anvil for this workflow edit. `bun run check` and `bun run deploy:dry-run` passed.

The next eligible hosted push must confirm that production serves consistent version headers within the retry window. The verifier checks consistency across public responses. It cannot identify a uniformly stale release because it receives no published version ID from Wrangler.
