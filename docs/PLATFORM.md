# Stocks platform: stocks_lakehouse + paper-trader

> The shared overview of both repositories. The same file is in
> [stocks_lakehouse](https://github.com/bumblebee26/stocks_lakehouse/blob/main/docs/PLATFORM.md) and
> [paper-trader](https://github.com/bumblebee26/paper-trader/blob/main/docs/PLATFORM.md); change both together
> (only the diagram path differs). As of 19 Nov 2026.

> **Archived 1 Dec 2026:** every schedule is paused; see [SHUTDOWN.md](SHUTDOWN.md).

## Overview

Two repositories form one platform: **stocks_lakehouse** collects and analyses India and US market data, and
**paper-trader** uses that analysis to run a mock intraday trader with dummy money (an Rs 40,000 intraday pool of an Rs 2,00,000 dummy portfolio), with every
trade approved by you on Telegram.

- **stocks_lakehouse** fetches NSE, US (Massive), global (FRED) and NSE company news into S3 and Databricks,
  builds bronze → silver → gold tables, sends the 08:30 pre-market brief and serves the dashboard.
- **paper-trader** reads the same gold tables before the open to set the day's risk and focus list, runs two
  Claude Code sessions in GitHub Actions, and sends its journal and a portfolio snapshot back to the lakehouse
  at 15:45 for analysis and as a backup record. On Saturdays it also sends company financials for the Nifty 200,
  which the lakehouse scores for the long-term pool.
- Both run on one AWS account (free plan, Sydney), one Databricks Free Edition workspace, one Telegram bot,
  and the same GitHub CI/CD pattern.

## System diagram

**At a glance** (blue = stocks_lakehouse, orange = paper-trader):

![Platform at a glance: AWS Sydney, GitHub Actions and Databricks, meeting at the morning SQL read and the 15:45 journal export](diagrams/platform_overview.png)

No servers anywhere: scheduled Lambdas in AWS, GitHub Actions jobs for the trading session and the shadow
tests, and three Databricks pipelines. The systems meet at fixed points: the session reads the gold tables before the open and the news
file during the day, the guardian exports the journal and portfolio snapshot to the landing volume at 15:45,
and the Saturday fundamentals job pushes company financials.

**In detail** (purple = paper-trader; source `docs/diagrams/05_platform.mmd`, identical in both repos):

![Platform: stocks_lakehouse and paper-trader across AWS, GitHub Actions, Databricks and Telegram](diagrams/05_platform.png)

Secrets (SSM) and deployments (CI/CD) are left out of both pictures; they're covered below.

## A day in the life

On a trading day the lakehouse feeds the trader in the morning and the trader feeds the lakehouse in the
afternoon. All times IST; every step is scheduled, nothing needs you except the YES/NO taps.

| Time (IST) | Days | System | What happens |
|---|---|---|---|
| 08:00 | Mon | Lakehouse | NSE F&O stock list |
| 06:00 | Tue–Sat | Lakehouse | FRED: indices, FX, VIX, oil, rates (21-day window) |
| every minute 09:00–15:59; every 30 min 08:00–19:30 otherwise | Mon–Fri | Lakehouse | NSE company news to the news volume (`latest.jsonl`, read by the trader within about a minute); Business Standard markets every 4 min, RBI and SEBI every 5 min |
| 08:30 | Mon–Fri | Lakehouse | Pre-market brief (India first; global as support, live from Yahoo; sources missing their day left out) and the technical scanner to Telegram. First it saves a pre-open snapshot of 21 world markets from Yahoo to `landing/premarket/` |
| ~08:35 | Mon–Fri | Lakehouse | The snapshot starts job `stocks-market-preopen`: market pipeline, then the dashboard summaries, so Global markets is current by about 08:45, before NSE opens |
| 08:55 | Mon–Fri | Trader | Kicker Lambda starts the morning session (09:08 until 24 Nov); the plan waits for the pre-open auction |
| 09:00 | Mon–Fri | Trader | GitHub cron backup start (skips if already running) |
| ~09:10 | Mon–Fri | Trader | Plan + focus list + NSE pre-open gaps to Telegram (indicative read at 09:04 saved only) |
| 09:20–12:25 | Mon–Fri | Trader | Every 5 min, a few seconds after each candle closes: check positions, scan focus list, propose; you tap YES/NO. Between cycles stops and targets are checked every minute (from 20 Nov also the early exit on a real break of a trade's exit line), and a fresh filing on a tradable stock starts a cycle at once |
| 09:45 | Mon–Fri | Trader | Guardian: the scanner's strict picks checked against the first half hour |
| 11:00 | Tue–Sat | Lakehouse | Massive: previous US session, all US stocks (history only; the free plan releases it ~10:30 IST) |
| 12:27 | Mon–Fri | Trader | Afternoon session; new entries stop at 14:30 |
| 15:10 | Mon–Fri | Trader | Square-off, then day report to Telegram, with the day's paper tests (opening-range test; from 21 Nov the 09:15 opening buy, the gap fade and each fill vs the real minute) and, from 23 Nov, the selector's picks for tomorrow |
| 15:12 / 15:40 | Mon–Fri | Trader | Guardian backstops: square-off and report if the session didn't |
| 15:14 | Mon–Fri | Trader | Guardian puts the swing pool's idle cash into NIFTYBEES |
| 15:45 | Mon–Fri | Trader → Lakehouse | Journal export to `landing/trades/` portfolio snapshot to `landing/portfolio/` and pool buys/sells to `landing/pool_trades/`; job `stocks-trading` builds the trading and portfolio tables |
| 15:50 | Mon–Fri | Trader | Swing shadow tests: news breakouts from `gold.swing_signals`, the scanner's strict picks from `gold.technical_indicators`, and momentum + news from `gold.momentum_ranks` with its concentrated copy (top 3), bought and sold on paper, vs NIFTYBEES; stops and targets on your own swing trades checked |
| 16:10 | Mon–Fri | Trader (GitHub job) | Shadow models: volatility stop, trade filter, early cut and let winners run, plus stop variants, the 1.5R and yesterday's-level targets and skipping stretched breakouts (from 19 Nov), trained walk-forward on the 5-minute setups of every stock in `gold.intraday_universe`; today's real trades replayed under each (paper only) |
| 17:55 | Fri | Trader | Weekly report to Telegram (from 21 Nov with the auto-bar ladder, score sizing, the selector and the swing holding-period study) |
| 19:30 | Mon–Fri | Lakehouse | NSE bhavcopy, delivery file and index file (every NSE index, India VIX included: from 20 Nov the trader's risk per trade is set from it) for the day; job `stocks-market-close` runs the market then research pipelines (including the technical scanner and momentum ranks), then the dashboard's plain-words summaries |
| 23:30 | Mon–Fri | Trader → Lakehouse | Late export: the last 4 days' journals again, so late events reach the track record overnight |
| 07:15 | Sat | Trader → Lakehouse | Company fundamentals job: Nifty 200 financials to `landing/fundamentals/`, the list to `landing/index_members/` |
| 11:15 | Tue–Sat | Lakehouse | Job `stocks-market-morning`: market pipeline (overnight US prices, FRED), then the dashboard summaries |
| 08:00 | Sat | Lakehouse | Job `stocks-market-weekend`: market and research pipelines (fundamentals, Nifty 200 list) |
| 10:15 | Sat | Lakehouse → Trader | Long-term shadow job: reads this week's picks, "buys"/sells in the shadow ledger; the momentum shadows (top 15, and top 5 concentrated, from `gold.momentum_ranks`) rebalance on the first Saturday of the month; reports to Telegram |
| every 2 min | all week | Trader | Responder answers Telegram commands (and your own orders) when no session is live |

## Components

Every running part is either a scheduled Lambda in AWS Sydney, a Databricks object, or a GitHub Actions job;
there are no servers.

| Component | Repo | Runs on | What it does |
|---|---|---|---|
| Fetcher Lambdas (NSE bhavcopy + delivery + indices, NSE F&O list, Massive, FRED) | lakehouse | AWS Lambda | Download a day of data, archive it in S3, push the same file to the Databricks volume |
| News Lambda | lakehouse | AWS Lambda | Every minute 09:00–15:59, every 30 min otherwise (08:00–19:30): NSE announcements, results, board meetings and corporate actions (plus Business Standard markets, RBI and SEBI every few minutes) to the news volume (`/Volumes/stocks/bronze/news/`), kept out of the landing volume so it doesn't trigger a refresh |
| S3 landing bucket | lakehouse | AWS S3 | Permanent, untouched raw archive (private, encrypted, versioned) |
| Sync Lambda | lakehouse | AWS Lambda | Copies anything missing from S3 to the volume (backfills, repairs) |
| Landing volume | lakehouse | Databricks | `/Volumes/stocks/bronze/landing/<source>/date=…/`, what the pipeline reads |
| Pipelines `stocks-market`, `stocks-research`, `stocks-trading` | lakehouse | Databricks | Market data in and cleaned (39 tables, NSE trading holidays included); the heavy daily research: scanner, momentum ranks (5); paper-trader's journal, portfolio, shadows and pool trades (25). Bronze streaming tables, silver and gold materialized views. One runs at a time (Free Edition) |
| Jobs `stocks-market-close`, `stocks-market-preopen`, `stocks-market-morning`, `stocks-market-weekend`, `stocks-trading` | lakehouse | Databricks | When the NSE file lands: market → research; when the 08:30 pre-open snapshot lands: market only (world markets before NSE opens); 11:15 Tue–Sat: market only (overnight US prices); Saturday 08:00: market → research; when paper-trader's export lands: trading. Each then runs `sql/dashboard_summary.sql` (plain-words page summaries, `ai_summarize`). Pipeline tasks retry every 15 min if another pipeline is running |
| Dashboard | lakehouse | Databricks | Pages Desk, Intraday, Swing, Long term (each real pool vs its shadows, with a Show filter), Your calls and Global markets |
| Phone app | lakehouse | AWS Lambda + S3 | `app/index.html` and `desk.json` (the dashboard's own SQL, plus Yahoo history, NSE holidays and Mumbai fuel prices from CarDekho) written by the `app_export` Lambda about five times a weekday, served by the `app_web` Lambda function URL behind a secret path (SSM `/stocks/desk-app-url`). Holiday card, suggested trades, time ranges |
| Pre-market Lambda | lakehouse | AWS Lambda | 08:30: saves the pre-open Yahoo snapshot (21 world markets) to the landing bucket and volume, queries gold and a few live Yahoo figures, sends two Telegram messages (the brief, India first, and the technical scanner) |
| Trading session | paper-trader | GitHub Actions | Claude Code + paper-trader MCP tools; morning and afternoon runs |
| Trader engine and MCP tools | paper-trader | inside the session | Ledger, risk gate, Telegram approvals, simulated fills, exits (from 20 Nov including the early exit on a real break), report with the paper tests and the selector (paper, from 23 Nov); your own orders (`/buy`, `/short`, `/swing`, `/longterm`) while a session is live |
| Trader state bucket | paper-trader | AWS S3 | Ledger, journal, plans, reports, exports |
| Kicker Lambda | paper-trader | AWS Lambda | Starts each session on time via the GitHub API |
| Guardian Lambda | paper-trader | AWS Lambda | No Claude: 09:45 scanner check, 15:12 square-off, 15:14 swing pool into NIFTYBEES, 15:40 report, 15:45 journal + portfolio export to the lakehouse, 15:50 swing shadow tests (news breakouts, technical scanner, momentum + news and its concentrated copy) and your swing stops/targets, 23:30 late export, Fri 17:55 weekly report |
| Responder Lambda | paper-trader | AWS Lambda | Answers every Telegram command outside sessions within ~2 min, including `/analyze` (reads company figures over the SQL warehouse) and your own orders |
| Company fundamentals job | paper-trader | GitHub Actions | Saturdays 07:15, no Claude: Nifty 200 list + Yahoo financials to the landing volume |
| Long-term shadow job | paper-trader | GitHub Actions | Saturdays 10:15, no Claude: acts on `longterm_candidates` in a shadow ledger, and on `momentum_ranks` in the two momentum shadow ledgers (nothing real bought), report to Telegram |
| Shadow models job | paper-trader | GitHub Actions | Weekdays 16:10, no Claude, scikit-learn: trains and judges the intraday shadow models walk-forward, replays today's real trades; results to S3, the journal (`model_shadow`, `model_backtest`) and Telegram. Changes no trade |
| Backtests (swing, long-term) | paper-trader | GitHub Actions | Manual, no Claude: test pool rules on the lakehouse's NSE prices and company figures, summary to Telegram |
| Ledger reset | paper-trader | GitHub Actions | Manual (type `RESET`): every pool and shadow pool back to its starting cash; history kept. Used once, 17 Nov 2026 (Day 1 = 18 Nov) |
| Run Databricks jobs | lakehouse | GitHub Actions | Manual: runs named jobs one after another and waits for each (e.g. to rebuild every table after a pipeline change) |

## Data flows and contracts

The two systems touch in a few places, each with a fixed contract: the trader reads named gold tables in the
morning and the news file during the day, writes two JSON-lines files per day in the afternoon (journal and
portfolio), and two per week on Saturdays (fundamentals and the Nifty 200 list).

| Flow | From → to | Contract | When |
|---|---|---|---|
| Market data in | NSE (bhavcopy, delivery, indices, F&O list), Massive, FRED, the Yahoo pre-open snapshot (`premarket/`) → S3 + volume | One file per source per day under `<source>/date=YYYY-MM-DD/` | 06:00, 08:30, 11:00, 19:30, Mon 08:00 |
| Pre-market context | gold tables + Yahoo → trader (`premarket_context`) | Read-only SQL on `data_freshness`, `technical_screen`, `nifty_after_us_moves_summary`, `unusual_volume`, `intraday_universe` (news radar, tradable list with company names for the Groww buttons), `track_record`, and India VIX from `silver.nse_index_daily` (from 20 Nov; Yahoo's India VIX only as the backup); live S&P 500, Nasdaq, Brent, USD/INR and the ADRs from Yahoo, whose Nifty 50 and S&P 500 candles also say which session each source should have | ~09:10 |
| Company news | news volume `date=YYYY-MM-DD/latest.jsonl` → trader | Read through the Files API (today and the last day), cached 10 min; failure = "news unavailable" | every proposal, `/news` |
| Approvals | Trader ↔ Telegram | Proposal with YES/NO buttons; no reply in 3 min = skipped; `EXIT SYMBOL` closes | 09:20–14:30 |
| Commands | You → Telegram → session or responder | `/help` (also "what can you do?"), `/ledger`, `/plan`, `/exit`, `/news`, `/portfolio`, `/shadow`, `/screen`, `/auto`, `/analyze`, your own orders `/buy`, `/short`, `/swing`, `/longterm` (Confirm within 3 min), `/pause`, `/stop`, `/resume`. Telegram allows one reader: the session answers while live, the responder otherwise | any time |
| Ledger | Trader ↔ S3 `state/ledger.json` | Read, change, write back on every tool call; versioned 30 days | all session |
| Journal export | Trader → `landing/trades/date=YYYY-MM-DD/events.jsonl` | One line per event with unique `event_id` + `proposal_id`; last line `ledger_snapshot` | 15:45 |
| Portfolio snapshot | Trader → `landing/portfolio/date=YYYY-MM-DD/portfolio.jsonl` | One `pool` row per pool (capital, cash, holdings value, equity) and one `holding` row per holding; newest file per day wins | 15:45 |
| Pool trades | Trader → `landing/pool_trades/date=YYYY-MM-DD/trades.jsonl` | One row per buy or sell in every delivery pool (real swing and long-term, and the shadow pools): qty, price, value, fees, P&L, reason; `trade_id` is unique | 15:45, 23:30 |
| Long-term picks | `gold.longterm_candidates`, `gold.momentum_ranks` → shadow job | Read-only SQL: rank, `is_pick`, `target_weight_pct`, `reasons`, last close; long-term momentum rank (`lt_rank`) with 6- and 12-month returns | Sat 10:15 |
| Swing signals | `gold.swing_signals`, `gold.technical_indicators`, `gold.momentum_ranks` → guardian | Read-only SQL: yesterday's news breakouts with their stop; yesterday's scanner strict picks with entry zone, trigger, stop and T2; the top 12 swing momentum ranks with ATR | 15:50 |
| Model universe | `gold.intraday_universe` → shadow models job | Read-only SQL: the tradable stocks (`eligible`) | 16:10 |
| Technical scanner | `gold.technical_screen` → guardian, responder | Read-only SQL: today's strict picks and near-misses (`/screen`, `/analyze`, the 09:45 check) | 09:45, any time |
| Fundamentals | Trader job → `landing/fundamentals/date=YYYY-MM-DD/fundamentals.jsonl`, `landing/index_members/date=YYYY-MM-DD/nifty200.jsonl` | One line per company × metric × period; one line per Nifty 200 company (symbol, company, industry, ISIN) | Sat 07:15 |
| Trading analysis | `trades_raw` → `trade_events` → `gold.trad*` | Newest copy per `event_id`; net P&L = exit `pnl_rs` − entry `fees_rs` | after 15:45 |

**Reconciliation.** `gold.trading_daily` rebuilds each day's realized P&L from the events and compares it with
the ledger's own `realized_today` from the snapshot line: `ok` within Rs 1, `MISMATCH` otherwise. Two
independent records that must agree is the platform's main integrity check on the dummy money.

**Money on Telegram.** Every proposal shows the margin it needs against what's free; every fill and exit ends
with `Ledger: balance … | in use … | free … | today …`. In use = position value ÷ 5 (simulated intraday
margin), free = balance − in use.

**Gold tables for trading:** `trades` (each trade, R multiple), `trading_daily`, `trading_by_setup`,
`trading_by_hour`, `trading_decisions` (what skipped proposals would have made), `proposal_outcomes` and
`track_record` (how every proposal turned out by setup, hour, mood, sector, direction and more; read back every
session; real outcomes only), `rating_review` (your 👍/👎 vs what happened, for your own review), `custom_trades`
(your own Telegram trades). **For the tests on paper:** `shadow_rules_trades` and `shadow_rules_summary` (exit
rules and shadow models on your real trades), `orb_test` (opening-range test; from 21 Nov also the 09:15 opening buy and the gap fade), `model_backtest` (the models' daily
walk-forward backtest). **For the portfolio:** `portfolio_daily` (value of all pools vs NIFTYBEES),
`holdings_latest`, `shadow_pools_daily` (every shadow pool vs NIFTYBEES). Money tables start at the 18 Nov ledger
reset (`ledger_start`); the track record, ratings and rule tests keep all history. **For the news radar:**
`intraday_universe` (what the trader may trade), `swing_signals`. **For the momentum shadows:** `momentum_ranks`
(swing and long-term ranks over the Nifty 200). **For the long-term pool:** `company_fundamentals` (quality
tests), `longterm_candidates` (this week's picks and weights; shadow mode, nothing is bought yet).

## Status and roadmap

Where each phase of the system plan stands. The full plan (pools, rules, backtests, risks, decisions) is
[SYSTEM_PLAN.md](SYSTEM_PLAN.md), in both repos; this table is the short version.

| Phase | Status | Live parts | Next |
|---|---|---|---|
| 1 Intraday upgrades | Live from 10 Nov | 10 trades a day, 4R daily loss limit incl. open risk, weekly brake, cost filter, cool-off after 3 losses, exit rules on trial (from 19 Nov also a 1.5R target and yesterday's high/low as the target), realistic costs (STT, fees, GST, stamp), stocks-in-play focus at 09:25, VWAP and sector-strength checks, opening-range test on paper (from 19 Nov with a wait-for-the-retest version), "stretched" breakouts flagged on paper, cycles a few seconds after each candle with stops checked every minute (from 19 Nov), early exits only on a real break of the trade's exit line and India VIX from NSE's own index file (from 20 Nov), auto mode (places a trade only if the suggestion is over 55%, raised by 5 for a losing setup, mood, hour, sector or direction and to 60% for flips, the trading agent over 50% and the reviewer answered; 6 trades a day; off at the weekly brake) with a lakehouse track record (real outcomes only from 17 Nov) read every session, 36 stocks in 11 sectors plus a news radar over the Nifty 200 (liquidity guardrails, news-labelled track record), sector and position caps | Track-record review 23 Nov |
| 2 Foundations | Live | Company news on proposals, market mood, shadow rule variants, `/news` `/portfolio` `/stop`, data alerts, pool ledgers, circuit breaker, weekly report | One-tap reasons, idle-cash interest (later) |
| 3 Swing pool | Shadow test | Rs 60,000 held in NIFTYBEES (from 10 Nov 15:14); three rule sets on paper: news breakouts (16 Nov), technical scanner (17 Nov), momentum + news (18 Nov) and its concentrated copy (top 3) (`/shadow`) | Shadow review vs NIFTYBEES, mid-Dec |
| 4 Long-term pool | Shadow mode | Weekly figures for the Nifty 200, quality tests, 10 picks a week, backtest, Saturday shadow report; momentum shadows (top 15, and a concentrated top 5, monthly) from 21 Nov | Go/no-go 18 Dec, live buying from 21 Dec |
| 5 Track record and auto mode | Live from 12 Nov | Auto mode, `gold.track_record` (real outcomes only; your 👍/👎 kept for your review, not training) (by setup, hour, mood, sector, direction, suggestion band, reviewer, mode, news or watchlist) shown in every proposal and read every session; your own trades from Telegram from 16 Nov (`/analyze`, `/buy`, `/short`, `/swing`, `/longterm`, marked custom) | Review 23 Nov |
| 6 Shadow models (intraday) | Paper from 17 Nov | Four models (volatility stop, trade filter, early cut, let winners run) and stop variants, judged walk-forward daily (`models/results/`, `/shadow`, weekly report); from 21 Nov the 09:15 opening buy, gap fade, auto-bar ladder, score sizing and fill check on paper; from 23 Nov the selector (picks tomorrow's exit rule, auto bar and entry from the last 20 days, paper only) | Review with you before December go-live |

| Backtest | Period | Result | NIFTYBEES |
|---|---|---|---|
| Swing, original rules | 15 May 2025 – 6 Nov 2026 | -4% to -21% (four versions) | +3.0% |
| Swing, tuned then tested on unseen months | May – Nov 2026 | -3.8% (5 trades) | +4.1% |
| Long-term, picked from today's Nifty 200 (hindsight) | 1 Jul 2025 – 9 Nov 2026 | +19.7% (re-picked yearly: +25.5%) | +0.3% |
| Long-term, picked from the most traded stocks of Apr–Jun 2025 (no hindsight) | 1 Jul 2025 – 9 Nov 2026 | +1.9% (re-picked yearly: +8.4%), deepest fall ~9% vs ~14% | +0.3% |

The honest long-term edge is the no-hindsight row: modest, with smaller falls. The shadow weeks decide.

Every pool and shadow pool restarted from its starting cash on Wed 18 Nov (ledger reset of 17 Nov), so all
strategies are compared from the same day. Reviews on the calendar: cost review Sun 15 Nov, track record
Mon 23 Nov, long-term go/no-go Fri 18 Dec.

## Platform constraints and design decisions

The design follows from three free tiers; each row is a limit we hit or planned around, and what the platform
does about it.

| Limit | Where | Decision |
|---|---|---|
| Only S3, Lambda, EventBridge Scheduler, SSM, IAM roles, CloudWatch Logs | AWS free plan | No servers: every job is a scheduled Lambda; the first EC2 design was denied and rebuilt |
| Only Sydney, us-east-1, us-west-2 | AWS free plan | Everything in ap-southeast-2 (Sydney) |
| No IAM identity providers (no GitHub OIDC) | AWS free plan | CI uses IAM users with access keys stored in GitHub environments |
| Lambda runs at most 15 min | AWS Lambda | The 3-hour Claude Code sessions run in GitHub Actions instead |
| A job lasts at most 6 h; cron can start late or not at all | GitHub Actions | Morning + afternoon sessions; kicker Lambda starts them on time, cron as backup |
| Branch rules only on public repos (free plan) | GitHub | Both repos public; no secrets in code |
| Serverless compute quota | Databricks Free Edition | Files land a few times a day; the trader exports once at 15:45, not per trade |
| CloudFront needs account verification | AWS (case open for 538498973473) | The phone app is served by a Lambda function URL instead; `var.app_use_cloudfront` switches back once verified |
| Usage limits shared with your chats | Claude Pro/Max | One `run_cycle` + one wait per 5 min; guardian squares off if a session stops |
| Prices unofficial, may lag minutes | Yahoo Finance | Accepted for mock trading; tested from GitHub runners |

## Security, identities and secrets

Each identity can do one job; no secret lives in code, and the only person with full access is you through
`aws login`.

| Identity | Used by | Can |
|---|---|---|
| You (`AccountFullAccessRole` via `aws login`) | Local Terraform, setup | Everything in the project |
| `stocks-gha-plan` | Both repos: plan on PR | Read-only (no state lock) |
| `stocks-gha-apply` | Both repos: apply on merge | Manage project services; IAM only for `stocks-*` roles and `stocks-gha-*` users |
| `stocks-gha-trader` | Trading session, fundamentals, shadow, shadow-model, backtest and ledger-reset jobs | Read/write the trader state bucket (no delete); read Telegram + Databricks parameters |
| Lakehouse Lambda roles | Fetchers (incl. news), sync, pre-market | Their own bucket, parameters and the pusher token |
| `stocks-trader-guardian-role` | Guardian and responder Lambdas | Trader state bucket; Telegram + Databricks parameters (push token, SQL warehouse) |
| `stocks-trader-kicker-role` | Kicker Lambda | Read the GitHub dispatch token only |
| Claude in a session | Trading session | Only the paper-trader MCP tools; no shell, files or web |

| Secret | Lives in | Expires | Rotate |
|---|---|---|---|
| Telegram bot token, chat ID | SSM `/stocks/telegram-*` | Never | BotFather if leaked |
| Databricks pusher token | SSM `/stocks/databricks-pusher-token` | 180 days | Lakehouse runbook |
| Massive API key | SSM `/stocks/*` | Never | Massive dashboard if leaked |
| GitHub dispatch token | SSM `/stocks-trader/github-dispatch-token` | 1 year | New fine-grained token with **Actions: Read and write** on paper-trader, then `put-parameter` |
| Claude token | GitHub env `trading` | 1 year | `claude setup-token` |
| CI and session AWS keys | GitHub secrets / environments | Never | Yearly, two keys per user allowed |

Trades still need your YES: the engine refuses to execute anything not approved, whatever Claude asks.

## CI/CD and branch rules

Both repos ship the same way: work on `dev`, open a pull request to `main`, read the Terraform plan in the PR
comment, merge to apply.

1. Push to `dev` → CI: Python tests, `terraform fmt`, `terraform validate` per stack.
2. Pull request `dev` → `main` → `terraform plan` with the read-only identity, posted as a PR comment (the
   lakehouse also checks every dashboard and summary query against the SQL warehouse with `EXPLAIN`).
3. Merge → `terraform apply` in the `production` environment; the next scheduled run uses the new code.

| | stocks_lakehouse | paper-trader |
|---|---|---|
| Stacks | `aws`, `databricks` (+ `bootstrap` once) | `aws` |
| State | S3 bucket `stocks-lakehouse-tfstate-<account>` | Same bucket, key `paper-trader/aws/` |
| Required checks on `main` | `terraform fmt`, `terraform validate (aws)`, `terraform validate (databricks)` | `Python tests and MCP server`, `terraform fmt`, `terraform validate (aws)` |
| Ruleset `protect-main` | PR required, no force push, no deletion | same |
| Extra workflows | `run-job.yml` (manual: run Databricks jobs in order) | `trading-session.yml`, `model-shadow.yml` (weekdays 16:10), `fundamentals.yml` and `longterm-shadow.yml` (Saturdays), `history-backtest.yml` and `longterm-backtest.yml` (manual); environment `trading` |

Shared conventions: LF line endings (`.gitattributes`), committed `project.auto.tfvars` for non-secret
settings, committed `.terraform.lock.hcl`, docs in `docs/` (ARCHITECTURE, SETUP, OPERATIONS, TROUBLESHOOTING,
PLATFORM), Mermaid diagrams in `docs/diagrams/` with one shared theme.

## Operations, costs and where to find things

The platform is meant to run at no extra cost beyond your Claude plan; the first cost review is on
Sunday 15 Nov 2026, after a full trading week.

| Cost item | Expected | Watch |
|---|---|---|
| AWS (Lambda, S3, Scheduler, SSM) | Near zero, inside free-plan credits | AWS Settings → project credits |
| Databricks | Free Edition quota (three pipelines, SQL warehouse, `ai_summarize` after each refresh) | Pipeline runs per day |
| GitHub Actions | Free (public repos) | Session run time, ~6 h per trading day |
| Claude | Your Pro/Max plan | Sessions ending early on usage limits |
| Data (Massive, FRED, NSE, Yahoo) | Free tiers | Fetch failures in Lambda logs |

| Need | Go to |
|---|---|
| Lakehouse design, tables, setup, runbook | [stocks_lakehouse docs](https://github.com/bumblebee26/stocks_lakehouse/tree/main/docs) |
| Trader design, setup, runbook | [paper-trader docs](https://github.com/bumblebee26/paper-trader/tree/main/docs) |
| Live money (balance, in use, free, open positions) | Send `LEDGER` on Telegram during a session, or S3 `stocks-trader-state-538498973473/state/ledger.json` |
| Session logs | paper-trader → Actions → Trading session |
| Journal, reports | S3 `stocks-trader-state-538498973473` (`journal/`, `reports/`) |
| Trading results | Databricks dashboard → Desk and Intraday pages (after 15:45) |
| All pools and holdings | Send `/portfolio` on Telegram, or Databricks dashboard → Desk page (after 15:45) |
| Long-term picks | Databricks dashboard → Long term page (company quality, real vs shadow pools; after the Saturday fundamentals run); Saturday shadow report on Telegram |
| Swing and intraday tests on paper | `/shadow` on Telegram, or Databricks dashboard → Swing and Intraday pages (Show filter: real, shadow or both) |
| Backtest results | S3 `stocks-trader-state-538498973473/backtests/` (`swing/`, `longterm/`) |
| Kicker problems | `aws logs tail /aws/lambda/stocks-trader-kicker --since 3h --region ap-southeast-2` |
| Pause trading | Disable the Trading session workflow; set `dispatch_enabled = false` via PR |
