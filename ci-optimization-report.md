# CI optimization report

## Restart checklist

- [x] Read the repository guidance, CI documentation, workflows, and the scripts they invoke. Record the baseline and public timings.
- [ ] Add and validate change detection and PR/default-branch CI gating.
- [ ] Apply deployment filtering and dependency caching where appropriate.
- [ ] Complete workflow and command validation, then estimate savings and document owner actions.

After a restart, read this checklist and `git log --oneline` before continuing.

## Baseline

Inventory at `d2b83d1`. Both jobs use GitHub-hosted `ubuntu-latest`. There are no local composite actions, matrices, or scheduled Actions workflows.

| Workflow and triggers                                                              | Job      | What it verifies                                                                                                                                                                                                                             | Typical successful run                           |
| ---------------------------------------------------------------------------------- | -------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------ |
| CI (`ci.yml`), every push and pull request                                         | `bun`    | Frozen Bun install, generated Worker declarations with a clean diff, Prettier, ESLint, both TypeScript projects, the offline Bun suite, the real workerd suite, a Wrangler packaging dry-run, and the two live-fork Anvil tests              | 33–47 seconds, median 43 seconds across 19 jobs  |
| Workers Deploy (`workers-deploy.yml`), pushes to `development` and manual dispatch | `deploy` | On `development`, frozen Bun install, the complete offline gate, Wrangler packaging dry-run, existing credential presence check, production deployment, and public runtime, version, asset, health, JWKS, and anonymous-session smoke checks | 36–40 seconds, median 38 seconds across two jobs |

Durations use successful job start and completion times from the unauthenticated public Actions API. The sample lists the 30 latest runs and includes completed Bun-era jobs from October 18 onward. One cancelled run in each workflow lasted about 220 seconds and is excluded from the medians. Several pull-request updates also ran CI on the feature-branch push, paying twice for the same change. [Public Actions runs](https://api.github.com/repos/ubiquity/checkout.ubq.fi/actions/runs?per_page=30)
