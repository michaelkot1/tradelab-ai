TradeLab: autonomous prediction-market research lab

Agents propose, test, and record trading strategies on historical prediction-market data
(NBA + Polymarket first, and looking to expand to more sports). A localhost dashboard shows strategies in progress, strategies that
worked, and strategies that failed. Each strategy keeps a dossier that later agents read before
proposing anything new.

Goal: agents run as autonomously as possible **inside** hard guardrails enforced in code.
Agents design and judge; deterministic Python executes and measures. LLMs are never the
authority on a number.

## Layout

```
AI-Workflow/                  
├── CLAUDE.md
├── docs/research/            # architecture + plans. Read before changing the lab.
├── docs/data_sources/        # NBA catalog, crosswalk exceptions, licensing, validation
├── nba_2024_25_kalshi_*.csv  # Kalshi CSVs. NOT in the lake. Do not treat as verified data.
└── tradelab-ai/              # the git repo; run everything from here
    ├── query/                # research access layer: catalog, session, SQL guard, temporal, provenance
    ├── lab/                  # Phase 0 deterministic experiment pipeline
    │   ├── contracts.py      # StrategySpec, ExperimentSpec, EvaluationReport (Pydantic)
    │   ├── cohort.py         # verified games, cutoffs, market price at cutoff
    │   ├── features/         # registry.py + templates/*.sql (point-in-time feature SQL)
    │   ├── splits.py models.py evaluation.py gates.py pipeline.py
    │   ├── runner.py         # run_experiment(): the entry point agents call as a tool
    │   ├── store.py          # writes lab.* tables
    │   └── specs/            # hand-written pilot specs (JSON)
    ├── ingestion/            # NBA + Polymarket lake ingestion
    ├── db/                   # migrations/00N_*.sql, migrate.py
    ├── scripts/              # CLIs (lab_run_experiment.py, research_workflow_demo.py, ...)
    └── tests/                # unittest; *_live.py hit real GCS/Postgres and skip when offline
```

Key docs (read on demand, not every session):
- `docs/research/roadmap.md`: the agreed phases, purchases, and what to build next. Read first.
- `docs/research/langgraph_architecture.md`: the agreed agent design. Source of truth for Phase 1+.
- `docs/research/lab_phase0_plan.md`: pipeline design, pilot results, open decisions.
- `docs/research/agent_usage.md`: how to query data through the catalog, with examples.
- `docs/research/research_access_layer.md`: sessions, SQL guard, provenance internals.

## Stack

- Python 3.14, `unittest`, Pydantic v2, pandas/polars, DuckDB, scikit-learn, XGBoost.
- PostgreSQL 18 in Docker (`127.0.0.1:55432`, db `tradelab`, creds in `tradelab-ai/.env`).
- Lake: Parquet in `gs://tradelab-data-lake`, read through DuckDB. GCS project `tradelab-storage`.
- Planned: LangGraph + `langgraph-checkpoint-postgres` (needs psycopg 3; repo uses psycopg2,
  both can coexist), LangChain only for chat-model wrappers, `@tool`, `with_structured_output`.
  FastAPI for the dashboard API. LLM provider: not chosen yet.

## Commands

Run from `tradelab-ai/`.

```bash
docker compose up -d                                        # Postgres + pgAdmin (:5050)
python3 -m unittest discover -s tests                       # all tests (live ones skip offline)
python3 -m unittest tests.test_lab_pipeline                 # one module
python3 scripts/lab_run_experiment.py run lab/specs/pilot_moneyline_2h.json --dry-run
python3 scripts/lab_run_experiment.py run lab/specs/pilot_moneyline_2h.json [--force]
python3 scripts/lab_run_experiment.py decide <run_id> rejected --by <name> --note "..."
python3 scripts/research_workflow_demo.py                   # end-to-end data access demo
python3 -m query.metadata_sync apply                        # sync column metadata to Postgres
python3 ingestion/polymarket_price_backfill.py              # daily: save 1-min/5-min Polymarket NBA prices before they expire
```

`python3 db/migrate.py` applies **every** pending migration. Ask before running it.
007 (`lab` schema) is applied; runs persist to `lab.*`. `lab_run_experiment.py import-local <spec>`
stores a run made before that, and `finding <spec> <outcome> --lesson ... --by ...` closes a strategy.
Use `python3.14` if the shell's `python3` is another install (anaconda lacks the project packages).

Artifacts: `~/.tradelab/research-outputs/lab/<run_id>/` (report, features, out-of-fold
predictions, bets, models, SHA-256 manifest).

## Non-negotiable rules

These protect the statistical validity of the whole lab. Never weaken them to make a result pass.

1. **Data access only through `query.research.ResearchCatalog` or `query.session.ResearchSession`.**
   Never open GCS paths, `read_parquet`, or attach Postgres directly from agent or lab code.
2. **Historical mode only.** `GLOBAL_MODE_APPROVALS` blocks pregame and live research in code.
   Agents get no tool to change research modes, dataset approvals, or licensing. Those are
   human code changes.
3. **No leakage.** Every feature uses only data published before `cutoff_utc`. Feature SQL
   must include a `< cutoff` predicate and output `source_max_ts`. Leakage is caught by gates,
   not by the SQL guard (it does not rewrite queries).
4. **Correctness gates fail a run automatically** (temporal eligibility, feature timestamps,
   point-in-time recomputation, holdout isolation). A failed gate means no performance numbers.
5. **Holdout vault**: the last 5 months of the verified cohort never reach training or design.
   Unlocking it requires a human approval ID.
6. **Pre-register.** Success criteria and confidence-tier cutoffs are fixed in the
   `StrategySpec` before results exist. Changing them is a new spec and a new trial.
7. **Count trials.** Every variant counts toward its research line; alpha = 0.05 / trial_count.
8. **Beat the market, not a naive baseline.** The benchmark is the Polymarket implied
   probability at the cutoff.
9. **Never write to `gs://tradelab-data-lake` or `raw.*` source data.** Outputs go to
   `~/.tradelab/research-outputs` or `lab.*`.
10. **Retrospective data is benchmark-only**: `nba.betting_lines` closing lines, season
    aggregates, `nba.player_game_status`. Injury rows only when `report_time < cutoff`.
11. **Never commit or print secrets** from `.env`. No API keys in code, logs, or provenance.
12. **No real money.** Simulation and paper trading only. Anything touching funds is out of scope.

## Data facts agents get wrong

- Cohort: `crosswalk.verified_games`, 2,727 one-to-one NBA–Polymarket games, Oct 2024 to Oct 2026.
  Leave documented crosswalk exceptions out of verified queries.
- `polymarket.prices` is **hourly**, **first outcome token only**, gaps not filled. Map outcome
  index 0 to home/away via `raw.polymarket_nba_markets.outcomes`; exclude ambiguous, never guess.
- `polymarket.trades` has `wallet`, `side`, `size`, `outcome_index`, `transaction_hash`.
  Wallet-level strategies are possible on historical data without third-party APIs.
- IDs (`game_id`, `team_id`, `player_id`) are **strings**. `season` is the end year (2025 = 2024-25).
- Scheduled tip is not actual tip-off. Play-by-play `time` is game-clock seconds, not UTC.
- A player missing from an injury report is not evidence they were healthy.
- Daily EPM, OpenRAPM, and team-rating panels start after the price window. Not usable as features.
- First NBA lake open takes ~23 s; each session has a 4 GB DuckDB limit; sessions are not
  thread-safe. One session per worker; cap data-heavy concurrency at 2.
- Query results cap at 10,000 rows (`truncated=True`). Agent tool output: ~50 rows plus summary.

## Current state

- **Phase 0 built**: deterministic pipeline, 3 pilot specs (moneyline at 30/60/120 min before
  start), 49 tests. Result: no model beat the market at any offset; no tier ROI interval
  excluded zero. Recorded as `failed` findings in `lab.findings` (tag `phase0_pilot`).
- **Phase 1 next** (see `docs/research/roadmap.md`): forward data recorder (Polymarket + Kalshi
  order books and trades, live game events with wall-clock time) on a GCP VM, plus Kalshi and
  Odds API backfills. Fine-grained Polymarket history expires daily, so the recorder comes first.
- Goal: strategies profitable in real time. Forward paper trading (Phase 4) is the real test and
  needs a human code change to research-mode approvals; recording data does not.

## Agent workflow (Phase 1 target)

```
will be discussed
```

| Role | Kind | May | May not |
|---|---|---|---|
| Strategist | LLM | Write a `StrategySpec`; search prior findings first | Run code or SQL that writes |
| Feasibility | Code + thin LLM | Interpret coverage gaps; draft data requests | Approve datasets or spend money |
| Experiment Designer | LLM | Pick features/models/offsets from registered menus | Write free-form code or new SQL |
| Runner / gates / simulation | Code | Train, tune within trial budget, measure | Choose what to research |
| Critic | LLM, separate context, ideally a different model | Lower a verdict, demand revisions | Override a failed gate |
| Historian | Code + LLM summary | Write `lab.findings` and the lesson | Delete or edit past findings |

Autonomy rules:
- Agents run unattended through propose → record. Humans are interrupted only for: new
  datasets or paid APIs, budget increases, holdout unlock, promotion to simulation.
- Every loop edge checks a `BudgetLedger` (tokens, cost, runs, trials, revisions; revise limit 2).
  Exhausted budget → `record_finding` with outcome `inconclusive_budget`. `recursion_limit` is the backstop.
- Graph state stays small (IDs and summaries). Never put DataFrames, rows, models, or a
  `ResearchSession` in state. The session goes in runtime context.
- Code before an `interrupt()` must be idempotent (key on `research_id` + request hash).
- Keep node names stable; store `graph_version` in state.
- Build and test with `GenericFakeChatModel` before wiring a real provider.

## Strategy dossier (what every strategy must record)

Postgres `lab.*` is the system of record and the dashboard source, not LangGraph checkpoints.
Each strategy must be reconstructable from these records alone:

- **Intent**: hypothesis, market, prediction-time rule, target, edge definition, pre-registered criteria.
- **Lineage**: parent strategy or finding it builds on; why it was proposed.
- **Data**: datasets used, temporal verdicts, cohort size, exclusions by reason.
- **Experiments**: spec hashes, feature templates, model families, trial count, seeds.
- **Models**: which LLM (provider, model, prompt version) played each role.
- **Results**: gate results, log loss/Brier vs market, calibration, per-tier P&L, artifact links.
- **Verdict**: stage, outcome (`in_progress`, `worked`, `failed`, `inconclusive_*`), human decision.
- **Lesson**: short "what worked / what didn't / don't retry X because Y" for future agents.

Dashboard buckets map to `lab.strategies.stage` and outcome. The API process reads `lab.*`
only; a separate runner process executes graphs. Live updates: `lab.run_events` +
Postgres `LISTEN/NOTIFY` + Server-Sent Events.

## Strategy sources

- **Internal**: data gaps, prior failed findings, feature-template combinations.
- **Whale / smart-money flow** (e.g. Polywhaler, polywhaler.com): tracks large Polymarket and
  Kalshi fills with a 0–100 trade ("insider") score. API needs a paid Quant plan, so it is a
  paid-API approval. Sports trade scores are capped at 50 and ignore underdog size, so the
  score is weak for NBA. Prefer testing wallet-following hypotheses on our own
  `polymarket.trades` first.
- Any external feed must be ingested through `ingestion/`, registered in the catalog with
  temporal rules, and validated before agents can query it. No direct API calls from agents.
- External signals are hypotheses, not evidence. They go through the same gates as anything else.

## Code conventions

- Match existing style: typed Python, `from __future__ import annotations`, Pydantic contracts
  as the interface between agents and services, small pure functions.
- New migrations: next number, additive, `IF NOT EXISTS`, historical-only CHECKs. Never edit an
  applied migration (checksums).
- New feature = SQL template in `lab/features/templates/` + registry entry declaring sources
  and temporal rule + a test that it passes the SQL guard and the timestamp gate.
- New agent = node or subgraph + verdict type + routing branch + routing test. Do not change
  the state shape or `lab` tables casually.
- Tests: fixture tests for logic; `*_live.py` for real data, skipping cleanly when offline.
  Routing tests assert the exact node sequence for pass, revise, reject, and budget-exhausted.
- Errors: scrub messages before persisting; mark failed runs `failed`; never fail silently.
- Comments only for constraints the code can't show.

## Git workflow

- Never commit to `main` directly. Branch as `<type>/<short-description>`:
  `feat/` new features, `fix/` bug fixes, `refactor/` restructuring without behavior change,
  `chore/` maintenance, build, config, `docs/` documentation only.
- Atomic commits: one logical change each. Keep a migration, a feature, and a docs edit in
  separate commits.
- Conventional Commits: `<type>: <imperative summary>`, summary under 50 characters
  (`feat: add password reset flow`, not `added stuff`). Types: feat, fix, refactor, chore, docs, test.
- WIP commits on a feature branch are fine. Merge to `main` with Squash and Merge on GitHub,
  so `main` gets one clean, descriptive commit per PR.
- If `main` moves, sync with `git pull --rebase origin main` and resolve conflicts locally
  before opening or updating the PR.
- Never commit `.env`, keys (`~/.tradelab/secrets/`), lake data, or research outputs.

## Working with me

- Plan before multi-file changes; propose, then implement after agreement.
- Ask before: applying migrations, installing packages into requirements, anything that
  costs money, any change to approvals or research modes.
- Report results plainly. "No edge found" is a good outcome when it is true.
- When I correct you repeatedly on something, propose adding it to this file.
