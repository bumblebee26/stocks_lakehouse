# NSE Paper Trading Platform: full context and rebuild instructions

> For a new single repository that rebuilds **bumblebee26/stocks_lakehouse** and **bumblebee26/paper-trader**
> as one, with **Upstox** as the market-data source wherever it can replace Yahoo or NSE. Everything else
> (inputs, rules, pools, outputs, schedules) stays the same unless a section says otherwise.
> State as of **Thu 26 Nov 2026, 17:45 IST**; the platform was paused on 1 Dec 2026 and the repositories archived
> (see SHUTDOWN.md). Written from the code, the docs in both repos and the build log of
> 18–26 Nov. Dummy money only; nothing here is investment advice.

How to use this file:
1. Put the instructions in section 1 into the new repo's `CLAUDE.md`, word for word.
2. Treat sections 2–17 as the specification: what exists, the exact rules and numbers, and why.
3. Build in the order in section 18. Each step is one pull request the owner approves.
4. Section 19 is the change log of the last week. Section 20 lists known problems and lessons, so they aren't
   repeated.

---

## 1. Owner's working rules (copy into CLAUDE.md)

```
# Working in this repo (Claude)

Dummy money only. No bank, broker or demat link. Never investment advice.
Merge only when the owner says "merge" (or "merge when ready"). Plan first, then ask before building.

## Workflow
- Discuss the outcome, give a short plan, then ask the owner to proceed. Don't build before "go".
- Show screenshots of every UI change (light and dark) before merging.
- Repo settings changes: tell the owner; the owner makes them. Checkov skips only with the owner's explicit OK.
- No after-tax P&L.
- After every review (1 Dec, mid-Dec, 18 Dec, then monthly): (1) list one-off jobs, dry runs and retired code to
  clean up and remove only what the owner picks, (2) update the docs, (3) update the Stocks Platform Field Guide.
- Live rules change only at reviews. A paper variant goes live only if it passes the pass bar (section 9).

## Code: smallest complete change (ponytail rules)
- Read the task and the code it touches. List every place the change must reach: callers, tests, fixtures,
  config, infra, docs. That is the scope; extra features are not.
- Take the first option that fully works: not needed at all > already in this codebase > standard library or
  platform feature > an installed dependency > one clear line > the minimum code that works. Never add a
  dependency for a few lines.
- No abstraction, option, config or "for later" code nobody asked for. Deletion beats addition. Keep the
  existing structure and conventions.
- Finish everything the change breaks (callers, tests, fixtures, Terraform, docs).
- Bug fix: find every caller first, fix the root cause once in the shared code.
- New non-trivial logic (a branch, a loop, a parser, money, risk or security) gets a small test.
- A shortcut with a known limit gets a comment: `shortcut: <the limit>, <when to upgrade>`.
- Never cut: validation at trust boundaries, error handling that prevents data loss, security, the risk gate.
- End the PR description with one line on what was skipped or not checked.

## Writing
Commits, PRs, docs and code comments: plain, complete English for a non-specialist owner.

## Replies to the owner
Answer precisely to the question. Next action first, numbered steps, short. Full sentences for questions and
warnings. No preamble or closers.

## App style
₹ sign; dates as "25 Nov"; no "since 18 Nov" text; Groww-style ‹ › column switches; folded "Legend (n)" on every
multi-line chart (tap a name to highlight, tap the chart to read values); top 5 + "Show all"; ★ = best shadow,
one note at the end of the tab; no instruction text on widgets unless really needed; light and dark themes.
```

---

## 2. Goal and principles

**Goal (docs/GOAL.md):** learn, with dummy money, whether any rule set makes money after all costs, and only
consider real money if strict written criteria are met (section 9.8). Default answer is "no go".

Principles:
1. **Dummy money only.** No broker, demat or bank link. Real money would need a separate decision and SEBI's
   retail algo rules (registered app ID, whitelisted static IP, daily 2FA, ≤10 orders/second).
2. **The owner approves every trade** on Telegram, unless a pool is in auto mode; then its written rules act and
   every move is reported. Automatic exits only by rules set in advance.
3. **Plain words first.** Every proposal opens with a suggestion and a plain-English summary.
4. **Independent review.** A second Claude that never sees the proposer's pitch argues against every trade.
5. **Earn the next step.** Backtest, then shadow (paper) mode, then live only after a review.
6. **Code guards money.** The risk gate is ordinary code; Claude can't talk around a limit.
7. **Two records must agree.** The journal and the ledger are reconciled every day (within ₹1).

---

## 3. Platform today (two repos) and the target (one repo)

### 3.1 Today
- **stocks_lakehouse:** fetches NSE, US (Massive), global (FRED) and company news into S3 and Databricks; builds
  bronze → silver → gold tables; sends the 08:30 pre-market brief; serves the Databricks dashboard and the phone
  app.
- **paper-trader:** reads the gold tables before the open; runs two Claude Code trading sessions a day in GitHub
  Actions (MCP tools); runs Lambdas (kicker, guardian, responder); exports its journal and portfolio to the
  lakehouse at 15:45 and 23:30; runs shadow jobs (models, council, long-term) and backtests.
- **Shared:** one AWS account (538498973473, free plan, Sydney `ap-southeast-2`), one Databricks Free Edition
  workspace, one Telegram bot, the same GitHub CI/CD pattern, a shared Terraform state bucket
  (`stocks-lakehouse-tfstate-<account>`).

### 3.2 Target: one repository
Suggested layout. It keeps both repos' module boundaries, so code moves with few changes:

```
/CLAUDE.md                 section 1
/docs/                     ARCHITECTURE, DATA_MODEL, DECISIONS, OPERATIONS, PLATFORM, SETUP, SYSTEM_PLAN,
                           TROUBLESHOOTING, GOAL, VARIANTS.csv, diagrams/, wiki/
/trader/                   from paper-trader/trader (engine, server, telegram_bot, reviewer, advisor, pools...)
/jobs/                     from paper-trader/jobs (model_shadow, council_shadow, fundamentals, longterm_shadow)
/models/  /backtest/       from paper-trader
/prompts/trading_rules.md  from paper-trader
/fetchers/                 from stocks_lakehouse/fetchers (+ new upstox.py, shared by trader and fetchers)
/pipeline/{market,research,trading}/   from stocks_lakehouse/pipeline
/sql/  /scripts/           from stocks_lakehouse
/app/                      from stocks_lakehouse/app (phone app)
/infra/aws/                both repos' aws stacks merged (one state key)
/infra/databricks/         from stocks_lakehouse
/infra/bootstrap/          from stocks_lakehouse (state bucket, run once)
/infra/modules/secure_bucket/
/tests/                    both test suites
/.github/workflows/        ci, security, terraform, trading-session, model-shadow, fundamentals,
                           longterm-shadow, history-backtest, longterm-backtest, run-job
```

Merge notes:
- One shared `upstox.py` client (standard library `urllib` only), imported by the trader, the fetchers and the
  app export, so symbol→instrument-key mapping lives in one place.
- Two copies of `http_client`/`common` collapse into one module.
- One Terraform AWS stack: keep every resource name (`stocks-*`, `stocks-trader-*`) so existing S3 buckets,
  SSM parameters and Lambdas can be imported, not recreated. Plan `terraform import`/`moved` blocks; never
  destroy the state bucket, the trader state bucket or the landing bucket.
- One CI workflow running both test suites; required checks renamed accordingly (the owner updates the ruleset).
- `PLATFORM.md` and `SYSTEM_PLAN.md` exist in both repos today as copies; keep one copy.

---

## 4. Daily timeline (IST; Mon–Fri unless noted)

| Time | System | What happens |
|---|---|---|
| 06:00 Tue–Sat | Lakehouse Lambda | FRED: indices, FX, VIX, oil, rates (21-day window) |
| 08:00 Mon | Lakehouse Lambda | NSE F&O stock list |
| every minute 09:00–15:59; every 30 min 08:00–19:30 otherwise | Lakehouse news Lambda | NSE announcements, results, board meetings, corporate actions → news volume `latest.jsonl` (trader reads it within ~1 min); Business Standard markets every 4 min; RBI and SEBI every 5 min |
| 08:30 | Lakehouse pre-market Lambda | Pre-open Yahoo snapshot (21 world markets) to `landing/premarket/`; brief (India first) + technical scanner to Telegram. On NSE holidays: "closed today", no buy buttons |
| ~08:35 | Databricks job `stocks-market-preopen` | Market pipeline + dashboard summaries (Global markets current by ~08:45) |
| 08:55 | Kicker Lambda | Starts the morning trading session (GitHub cron 09:00 as backup; a session claims its phase once a day) |
| 09:04 / ~09:09:30 | Session | NSE pre-open reads (indicative saved; final sent with the plan) |
| 09:10 | App export | App refresh |
| ~09:10 | Session | Plan + focus list + pre-open gaps to Telegram |
| 09:25 | Session | Stocks in play (opening relative volume), top 5 with scores, opening read |
| 09:30–14:30 | Session | Entries allowed. Every 5 min, 3 s after each candle closes: manage positions, scan, propose. Stops/targets checked every minute between cycles; a fresh filing on a tradable stock starts a cycle at once |
| 09:45 | Guardian | Scanner's strict picks checked against the first half hour |
| 11:00 Tue–Sat | Lakehouse Lambda | Massive: previous US session (all US stocks) |
| 11:15 Tue–Sat | Databricks `stocks-market-morning` | Market pipeline (overnight US, FRED) + summaries |
| 11:40 Tue–Sat | App export | App refresh |
| 12:27 | Kicker | Afternoon session |
| 12:30 | Session | Auto-mode midday summary |
| 15:10 | Session | Square-off, day report (paper tests, selector picks for tomorrow) |
| 15:12 / 15:40 | Guardian | Backstop square-off / report if the session didn't |
| 15:14 | Guardian | Swing pool's idle cash into NIFTYBEES |
| 15:45 | Guardian | Export last 4 days of journals + portfolio snapshot + pool trades to the lakehouse volume → job `stocks-trading` |
| 15:50 | Guardian | Swing shadow tests + swing real auto mode + owner's swing stops/targets |
| 16:10 | Kicker (from 27 Nov) | Model shadow workflow: shadow models + council test, scoring the last finished session |
| 16:15 | App export | App refresh |
| 17:55 Fri | Guardian | Weekly report |
| 19:30 | Lakehouse Lambda | NSE bhavcopy + delivery + index file → `stocks-market-close` (market → research → summaries) |
| 20:30 | App export | App refresh |
| 23:30 | Guardian | Late export (last 4 days again, so evening 👍/👎 reach the lakehouse) |
| 00:20 Tue–Sat | App export | App refresh (after the late export's pipeline run) |
| 07:15 Sat | GitHub job | Company fundamentals (Nifty 200 financials, list) |
| 08:00 Sat | Databricks `stocks-market-weekend` | Market + research pipelines |
| 08:45 Sat | App export | App refresh |
| 10:15 Sat | GitHub job | Long-term shadows (quality picks weekly; momentum monthly, first Saturday) |
| every 2 min, all week | Responder Lambda | Answers Telegram when no session is live |

---

## 5. Components

| Component | Today in | Runs on | Does |
|---|---|---|---|
| Fetchers: NSE (bhavcopy, delivery, indices), NSE F&O, Massive, FRED | lakehouse `fetchers/` | Lambda | Download a day, archive in S3, push the same file to the Databricks landing volume |
| News fetcher | lakehouse `fetchers/news.py` | Lambda | NSE RSS feeds (+ BS markets, RBI, SEBI) → news volume (not landing, so it doesn't trigger refreshes) |
| Sync | lakehouse `fetchers/sync.py` | Lambda | Copies anything missing from S3 to the volume |
| Pre-market brief | lakehouse `fetchers/premarket.py`, `snapshot.py`, `nse_holidays.py` | Lambda | 08:30 snapshot + brief + scanner to Telegram |
| App export / app web | lakehouse `fetchers/app_export.py`, `app_web.py`, `app/index.html` | Lambda + S3 | Builds `app/data/desk.json` (dashboard SQL + Yahoo series + NSE holidays + IBJA bullion + CarDekho fuel + trader files); serves the app from a Lambda function URL behind a secret path (SSM `/stocks/desk-app-url`) |
| Pipelines `stocks-market`, `stocks-research`, `stocks-trading` | lakehouse `pipeline/` | Databricks (Lakeflow) | Bronze streaming tables (Auto Loader), silver and gold materialized views. One runs at a time (Free Edition) |
| Jobs `stocks-market-close/preopen/morning/weekend`, `stocks-trading` | lakehouse `infra/databricks/pipeline.tf` | Databricks | File-arrival or scheduled; each ends with `sql/dashboard_summary.sql` (`ai_summarize`) |
| Dashboard | lakehouse `infra/databricks/dashboard.tf` | Databricks | Pages Desk, Intraday, Swing, Long term, Your calls, Global markets |
| Trading session | paper-trader `.github/workflows/trading-session.yml`, `trader/server.py` | GitHub Actions + Claude Code | Morning + afternoon sessions; Claude uses only the MCP tools |
| Kicker | paper-trader `trader/handlers.py:kicker` | Lambda | Dispatches a workflow via the GitHub API (session phases; from 26 Nov also `model-shadow.yml`) |
| Guardian | `handlers.guardian` | Lambda | Scanner check, square-off, park, report, export, swing shadows, late export, weekly |
| Responder | `handlers.responder` | Lambda | Telegram commands, ratings (👍/👎) and owner's orders outside sessions |
| Model shadow + council | `jobs/model_shadow.py`, `jobs/council_shadow.py`, `models/` | GitHub Actions | Paper only; scikit-learn walk-forward models; council judging |
| Fundamentals, long-term shadow | `jobs/fundamentals.py`, `jobs/longterm_shadow.py` | GitHub Actions (Sat) | Financials to landing; shadow ledgers |
| Backtests | `backtest/` | GitHub Actions (manual) | History (NSE 2019–2026), long-term |
| Run Databricks jobs | lakehouse `run-job.yml` | GitHub Actions (manual) | Runs named jobs in order |

MCP tools exposed to the trading agent (`trader/server.py`): `premarket_context`, `start_day`, `wait_for_open`,
`account_status`, `market_snapshot`, `scan_setups`, `run_cycle`, `company_news`, `propose_trade`,
`wait_for_decision`, `execute_approved_trade`, `monitor_positions`, `close_position`, `notify`,
`wait_for_next_candle`, `end_of_day_report`. The agent's instructions are `prompts/trading_rules.md` (hard rules:
never trade without `approved`; anything else = no trade; never invent facts; don't re-propose the same setup on
the same stock within 30 min; one `run_cycle` + one `wait_for_next_candle` per cycle; never move a stop to get past
a limit).

---

## 6. Data sources, and what Upstox replaces

**Upstox access:** use the **Analytics token** (read-only, valid 1 year, no daily login; it cannot place
orders, which enforces the dummy-money rule). Generate it in the Upstox developer apps page → Analytics tab.
It needs an active Upstox account segment: the owner's account was dormant on 25 Nov ("No segments for these
users are active"); reactivate Equity in the Upstox app first (KYC, 24–48 h).
Store it as SSM `/stocks/upstox-analytics-token` (SecureString) and a GitHub environment secret.
Instrument keys: `NSE_EQ|<ISIN>` for stocks, `NSE_INDEX|Nifty 50` style for indices; map symbol → key from the
Upstox instrument master file (daily JSON). Verify every endpoint, limit and field name against
https://upstox.com/developer/api-documentation before coding (figures below are from the 25 Nov reading:
quotes up to 500 instruments per call; daily candles back to 2000; minute candles back to Jan 2022; rate limit
about 2,000 calls per 30 minutes for standard APIs).

| Input today | Used for | Upstox replacement | Decision |
|---|---|---|---|
| Yahoo chart 5-min candles + last price (`trader/market.py`) | Live intraday prices, stale-data check, exits, scans | Intraday candles V3 + market quotes (LTP/OHLC/full) | **Replace.** Real-time instead of Yahoo's minutes of lag. Run both side by side for 2 sessions, log differences, then switch with Yahoo as fallback |
| Yahoo daily candles (trader; lakehouse `fetchers/yahoo.py` Indian series) | Swing/long signals, Nifty/Sensex/VIX history in the app | Historical candles V3 (days) | **Replace for Indian stocks and indices** |
| Yahoo S&P 500, Nasdaq, Nikkei, Brent, USD/INR, ADRs, pre-open world snapshot | World tiles, brief, plan support | — | **Keep Yahoo** (no Upstox coverage) |
| NSE holiday-master (`nse_calendar.py`, `nse_holidays.py`) | Trading-day calendar | Market holidays + market status | **Replace** (NSE blocks scripts often) |
| Yahoo fundamentals (`jobs/fundamentals.py`) | Long-term quality tests | Upstox fundamentals (ratios, statements, shareholding) | **Replace**, compare picks before/after for one week |
| NSE equity list / F&O lot sizes | Symbols, lots | Instrument master | **Replace** |
| NSE + BSE announcements, RSS (`fetchers/news.py`) | News on proposals, news radar | Upstox news API | **Shadow first**; keep official NSE filings |
| — | — | Corporate actions | **Add** (split/bonus days) |
| NSE bhavcopy + delivery (`fetchers/nse.py`) | Whole-market close, delivery % | One call per stock, no delivery % | **Keep NSE** |
| NSE pre-open API (`trader/preopen.py`) | Pre-open gaps (information only) | Not clearly covered | **Keep NSE** |
| Nifty 200 list (niftyindices.com) | Universe, industries | Not offered | **Keep** |
| Massive (US stocks), FRED (macro), IBJA (gold/silver), CarDekho (fuel), RBI, SEBI, Business Standard | US history, macro, bullion, fuel, regulator news | Not offered | **Keep** |
| Live sector moves (planned) | Groww-style live "All Sectors" | One quote call for ~200 stocks | **Add after Upstox** (app shows "at the close" until then) |

Upstox build order (planned 25 Nov, paused until the token exists):
0. Owner creates the token. 1. Client + symbol map + tests. 2. Live prices side-by-side, then switch.
3. Calendar + Indian daily candles + indices. 4. Fundamentals. 5. Pull 2022–26 minute history (36 watchlist
stocks ≈ 1,700 calls ≈ 30 min; Nifty 200 ≈ 9,600 calls ≈ 2.5 h) and backtest every intraday rule: train on
2022–2024, check on 2025–2026; score = net P&L after fees, worst drawdown, ≥100 trades; the winner is proposed
at a review, never switched on automatically. 6. News as a shadow; corporate actions. 7. Docs.

---

## 7. Data model (Databricks catalog `stocks`)

**Landing volume** `/Volumes/stocks/bronze/landing/<source>/date=YYYY-MM-DD/` (same layout in S3
`stocks-lakehouse-landing-<account>`): `nse/` bhavcopy, `nse_delivery/`, `nse_indices/` (every NSE index incl.
India VIX), `nse_fo/`, `massive/`, `fred/`, `premarket/` (Yahoo pre-open), `trades/events.jsonl` (trader
journal), `portfolio/portfolio.jsonl`, `pool_trades/trades.jsonl`, `fundamentals/`, `index_members/nifty200.jsonl`.
**News volume** `/Volumes/stocks/bronze/news/date=…/snap_HHMM.jsonl` + `latest.jsonl`.
**trader_morning volume:** `latest.jsonl`, `council.jsonl` (written by the app export for the dashboard).

**Bronze** (Auto Loader streaming; lineage columns `_source_file`, `_file_modified_at`, `_ingested_at`,
`trade_date`): `nse_bhavcopy_raw`, `nse_delivery_raw`, `nse_indices_raw`, `nse_fo_raw`, `massive_grouped_raw`,
`premarket_raw`, `fred_observations_raw`, `news_raw`, `index_members_raw`, `portfolio_raw`, `pool_trades_raw`,
`fundamentals_raw`, `trades_raw`. The three trader feeds use `cloudFiles.allowOverwrites = true` (from 26 Nov;
section 20).

**Silver:** `nse_eq_daily`, `us_daily`, `daily_bars` (India + US), `trading_days`, `fred_daily`, `trade_events`
(newest copy per `event_id`), `news`, `index_members`, `portfolio_pools`, `portfolio_holdings`, `nse_delivery`,
`nse_index_daily`, `fno_symbols`, `shadow_holdings`, `shadow_pools`, `pool_trades` (newest per `trade_id`),
`fundamentals`, `country_etfs`, `adr_pairs`, `global_daily`, `premarket_quotes`. Dedupe rule: the most recently
modified file wins.

**Gold:** market — `unusual_volume`, `market_breadth`, `nifty_after_us_moves(_summary)`, `adr_premium`,
`global_markets_daily`, `global_snapshot`, `india_vs_global`, `data_freshness`; trading — `trades`,
`trading_daily` (with reconciliation), `trading_by_setup`, `trading_by_hour`, `trading_decisions`,
`proposal_outcomes`, `track_record` (90 days; read by every session), `rating_review`, `custom_trades`;
paper tests — `shadow_rules_trades` (tests `exit rules` and `models`), `shadow_rules_summary`, `orb_test`,
`model_backtest`; portfolio — `portfolio_daily`, `holdings_latest`, `shadow_pools_daily`; research —
`intraday_universe`, `swing_signals`, `technical_indicators`, `technical_screen`, `signal_performance`,
`momentum_ranks`, `company_fundamentals`, `longterm_candidates`; summaries — `dashboard_summary(_facts)`.
Full column lists: lakehouse `docs/DATA_MODEL.md` (copy it as-is).

Pipeline settings: `stocks.india_proxy` NIFTYBEES, `stocks.us_proxy` SPY, `stocks.big_move_pct` 1.0,
`stocks.volume_spike_ratio` 3.0, `stocks.min_avg_volume` 50000, `stocks.ledger_start` 2026-11-18.

Definitions: return = close/prev_close − 1; India gap = NIFTYBEES open/prev_close − 1; trade net P&L = exit
`pnl_rs` − entry `fees_rs`; R multiple = net P&L / `risk_rs`; reconciliation `ok` within ₹1 of the ledger's
`realized_today`.

---

## 8. Money, pools and costs

| Pool | Capital | Holds | Ledger | Status |
|---|---|---|---|---|
| Intraday | ₹40,000 | minutes–hours, closed by 15:10 | `state/ledger.json` | Live (paper), auto mode on by default |
| Swing | ₹60,000 | 3–20 trading days | `state/pools/swing.json` | Auto mode from 24 Nov: momentum + news rules, 7 stocks at 25% (real pool), idle cash in NIFTYBEES; includes the owner's PRESTIGE |
| Long-term | ₹1,00,000 | months–years | `state/pools/long_term.json` | Cash until buying starts; auto mode built, off until the 18 Dec go/no-go |

All pools restarted from starting cash on Wed 18 Nov (`LEDGER_START`). Circuit breaker: all pools 12% below
their combined peak stops new buys until `/resume`.

Costs: intraday ₹20 brokerage a side + 0.05% slippage + STT 0.025% on sells + exchange 0.00297% + SEBI
0.0001% + GST 18% on fees + stamp 0.003% on buys (≈0.26% of position per round trip). Delivery 0.12% a side +
₹16 DP charge per sell + slippage. Intraday margin = position ÷ 5.

---

## 9. Intraday trading rules

### 9.1 Settings (`trader/config.py` defaults)
Risk per trade 1% (from India VIX: 0.75% at 20+, 0.5% at 30+; 0.75% when no VIX for the last session) ·
max open 5 · max trades/day 10 · daily loss limit 4R incl. open risk (lifts when a winning exit brings the day
back under) · weekly brake 8R → half risk until Monday · cost filter: costs ≤ 30% of risk · cool-off 30 min after
3 losses in a row · one trade ≤ 30% of balance as margin · sector caps 1 open, 2 trades/day · lagging-sector
filter live (no trade with a stock weaker than its sector, mirrored for sells) · exit rule live `current` ·
focus list 15 (≥6 sectors) + 5 news extras · in-play at 09:25 (first 2 bars) · pre-open reads 09:04:00 and
09:09:30 · cycles 3 s after each candle, wait ≤25 s · monitor every 60 s · min price ₹50 · min R:R 1.5 ·
approval timeout 180 s · reviewer Sonnet, 90 s timeout · auto bar 55%, agent ≥50%, reviewer must answer, 6 auto
trades/day, +5 bar for each losing group (8+ trades), 60% for a flip · fill within 0.3% of proposed entry ·
entries 09:30–14:30 · square-off 15:10 · stale data after 15 min.

### 9.2 Universe
36-stock watchlist in 11 sectors (`trader/sectors.py`) + news radar over the Nifty 200
(`gold.intraday_universe`: EQ series, ₹50+, ₹50 crore+/day; flagged by fresh filing, 3%+ move or 2x volume; up
to 12 offered in the morning, up to 5 added live on a fresh filing).

### 9.3 Setups
ORB (opening-range breakout long/short), VWAP reclaim/loss, PDH/PDL break (previous day's high/low).
Stocks in play re-ranked at 09:25 by opening relative volume (+1 for a scanner strict pick).

### 9.4 Proposal flow (`engine.propose`)
1. Risk gate (in order): stop/target sides; `/stop`; circuit breaker; `/pause`; stale prices; entry window;
   not already held; open-position cap; trades/day; cool-off; sector caps; daily loss limit; R:R ≥ 1.5; enough
   margin; cost filter. A failure is journaled `blocked_by_risk_gate`.
2. Sizing: qty = smallest of (balance × risk% / risk per share), the 30% margin cap, free margin × 5 / entry.
3. Suggestion % = average of three, kept within 5–95%: live checks (`trader/advisor.py`: Nifty, Sensex, sector
   index, how far the price ran, time left, plan bias, VWAP side, strength vs sector), the agent's own YES %, the
   independent reviewer (`trader/reviewer.py`: `claude -p --tools ""`, Sonnet, facts only incl. gate margins,
   JSON `{yes_pct, verdict, why}`).
4. **Human mode (auto off), from 26 Nov:** the proposal goes to Telegram first with "reviewer checking…"; the
   reviewer's verdict follows as a reply with "answered in N s" and the updated suggestion. **Auto mode:** waits
   for the reviewer (it needs its check), then places the trade if the bar is met, else skips and records what it
   would have made.
5. Every proposal ends with a timing line (from 26 Nov):
   `⏱ after the 10:40 candle: scan +38 s · agent +71 s · checks 4 s · reviewer 2 s · sent +80 s`
   (journal `proposal_timing`: start, checks, reviewer_sec, ready, scan, sent). Measured: the reviewer takes ~2 s.
6. Message content: headline (BUY/SHORT, setup, news pick), suggestion with its three scores, auto decision and
   why, trade line (qty, entry, sell-by), 🎯 target and 🛑 stop in ₹, margin vs free, room to the nearest level in
   R and weekly RSI, chart patterns (information only), For / Against / Agent / Reviewer lines, market check with
   ✅/⚠️, track record by setup/band/mood/hour/sector/direction, news, exit-early condition. Buttons: YES/NO (human)
   or 👍/👎 (✅ on the chosen one, also via reactions), EXIT while open, links, ℹ️ Full reasons (kept 7 days).
7. Approval: YES within 3 min; NO or no reply = no trade (`passed_outcome` records what it would have made).
8. Fill: only if the live price is within 0.3% of the proposal and the stop isn't hit; fill = price + 0.05%.

### 9.5 Exits
Stop, target (2R), the owner's EXIT, 15:10 square-off. From 20 Nov live: **early exit on a real break** of the
trade's exit line (two 5-min closes past it, or one close 0.2%+ past it). Trailing stop built but on paper
(`EXIT_RULE_LIVE` switches it).

### 9.6 Track record and auto mode
`gold.track_record` (real outcomes only from 17 Nov; never the owner's ratings) by setup, hour, mood, sector,
direction, suggestion band, reviewer, mode, decision, source, scanner. The agent adjusts its own score only where a
row has 8+ outcomes. The owner's 👍/👎 is kept only for the "Your calls" review.

### 9.7 Paper tests (never touch a real trade)
- Exit rules (14): stop variants (none, 1.5x, 2x wider same ₹ risk, 5-min close), trailing, breakeven at +1R, half
  at +1R, 60-min time stop, 1.5R target, yesterday's level target, fixed 2R (no early exit), early exit on any
  close, early exit on a real break, trailing with the early exit.
- Opening-range test (10): 5-/15-min ranges × 2R / 1.5R / level / held to 15:10 / retest; 09:15 opening buy of
  plan picks; gap fade (short a 3%+ gap-up breaking its first 15-min low before 11:00).
- Auto-bar ladder 50–70% and score sizing (0.5x/1x/1.5x); fill check vs the real minute; stretched flag; selector
  (picks tomorrow's exit rule, bar and entry from the last 20 days; 30+ trades, shrunk, ₹40/trade edge to switch).
- Shadow models (16:10 job): volatility stop, trade filter, early cut, let winners run, combined, skip stretched;
  walk-forward (each day judged by models trained on earlier days); today's real trades replayed.
- Council test (same job): council = live reviewer + Tape reader (one Sonnet call) + base rate (code, earlier days
  only, shrunk); control = reviewer ×3 averaged; same fill for all (next minute's open + slippage); Brier score,
  rupees on YES trades, hit rate, rupees on disagreements; judged after 30+ disagreements. Saved facts:
  `council/<day>.json`; results `council/results.csv`, `council/scorecard.json`.
- Families and the pass bar (`trader/families.py`, `docs/VARIANTS.csv`): variants grouped; luck line from 2,000
  day-level resamples; "too early" under 100 trades; **pass bar** 200+ trades, above the luck line, and still above
  it in the weeks after being picked; **kill rule** after 200 trades if the upper 95% bound vs baseline < 0. No new
  exit/filter variants on the same setups; new ideas must be new entries.

### 9.8 Real-money criteria (written 23 Nov; default no go)
≥200 intraday trades since 18 Nov with positive net after all costs; profit factor ≥1.2 and the lower 95% bound of
average R above 0; largest fall under 8R; latest walk-forward backtest of the live rules ≥0R; no reconciliation
mismatch in the last 10 trading days.

---

## 10. Swing and long-term

**Swing real pool (auto from 24 Nov, `trader/pool_auto.py`, `/swing auto off`):** momentum + news rules from
`gold.momentum_ranks`: strongest Nifty 200 stocks by 1- and 3-month return and closeness to the 52-week high,
ranked up for a fresh positive filing or a strict scanner pick, down for regulatory/pledge filings; uptrend only
(close above 50- and 200-day averages), RSI < 80. Buy at next open, best first; stop 2×ATR under entry, then
trailing 2×ATR under the highest close; out after 20 trading days. Real pool: 7 stocks at 25%, spare cash in
NIFTYBEES. History backtest (NSE 2019–2026): +32.2% vs NIFTYBEES +106.3% (2020–24); −19.1% vs +10.8% (2025–26).
Owner kept it on (dummy money); 1 Dec review.

**Swing shadows:** news breakouts (`swing_shadow`, from 16 Nov: filing within 2 days, close above 20-day high on 2x
volume, up 2%+, above 50-day average; stop 5-day low ≤8%; target 2R; 10 days); technical scanner
(`swing_tech_shadow`, from 17 Nov: six filters — above 20/50/200 averages, RSI 50–65, MACD above signal, ADX>20
rising, volume ≥1.5x, R:R ≥2; next day at the scanner level; stop/T2/15 days); momentum + news shadow
(`swing_mom_shadow`, 6 stocks at 1/6, 2% risk) and concentrated (`swing_mom_conc_shadow`, top 3, 3% risk). Shadows
hold cash (no NIFTYBEES parking).

**Long-term (`gold.longterm_candidates`):** Nifty 200; tests — ROCE ≥15% (ROA ≥1.2% for banks/lenders), debt
<0.5x equity, operating cash flow positive in ≥3 of 4 years, revenue and profit growth >10%/yr over 3 years, P/E in
the cheaper half; quality score ≥0.6; score = 100×quality + growth bonus − P/E penalty; top 10, max 2 per industry,
90% invested equally (max 15%). Shadows: quality picks weekly (`long_term_shadow`), momentum top 15 monthly
(`long_term_mom_shadow`, Momentum 30 method, no loss-makers or debt >1.5x outside banks) and top 5
(`long_term_mom_conc_shadow`). Go/no-go 18 Dec; buying from 21 Dec if approved.

---

## 11. Telegram

Messages: 08:30 brief; ~09:10 plan; 09:25 in-play top 5; proposals, fills, exits, alerts; ~15:20 day report;
15:50 swing moves; after 16:10 model and council notes; Fri 17:55 weekly; Sat 10:15 long-term shadows.

Commands: `/help`, `/ledger` (`/balance`, `/status`), `/plan`, `/exit SYMBOL`, `/news SYMBOL`, `/portfolio`,
`/shadow`, `/screen [SYMBOL]`, `/auto on|off`, `/analyze SYMBOL [intraday|swing|longterm]`, owner's orders `/buy`,
`/short`, `/swing buy|sell`, `/swing auto off`, `/longterm buy|sell` (`/lt`) with Confirm within 3 min, `/pause`,
`/stop`, `/resume`, YES/NO. One bot reader at a time: the session while live, the responder otherwise (within
~2 min). Every message is prefixed `[MOCK]`.

**Stock links (being standardised; owner to pick the buttons).** Groww pages are named after the company, not the
symbol, so guessed links break on renamed/demerged stocks (TMCV opened TMPV). Use symbol-based links:
- TradingView `https://www.tradingview.com/chart/?symbol=NSE%3A<SYM>` ("&" and "-" → "_")
- Google Finance `https://www.google.com/finance/quote/<SYM>:NSE` ("&" → %26)
- Screener.in `https://www.screener.in/company/<SYM>/` ("&" → %26)
- NSE `https://www.nseindia.com/get-quotes/equity?symbol=<SYM>` ("&" → %26)
- Groww only for the 36 hand-checked watchlist stocks (`trader/links.py`).
Apply the same rule in Telegram, the app ("chart ↗") and the pre-market brief.

---

## 12. Phone app (`app/index.html`, single file, no framework)

Tabs: **Desk** (story card with the day, Market at a glance tiles, pools, Today's decisions, holdings), **Intraday**
(KPIs, plan and stocks in play, Real/Shadows/Both switch, P&L chart, Rules compared grouped by kind with best 5 +
Show all, Council test, Auto bar and sizing), **Swing** and **Long** (auto banner one line, P&L chart, scoreboard by
value with ★ best shadow, holdings, suggestions top 5 + Show all with the exit rule in the group header, quality
picks expand to their tests, trades split real vs shadow, "★ = best shadow" note at the end), **Markets** (India
tiles, World tiles, gold/silver (IBJA, incl. 3% GST, per 10 g / kg), fuel (CarDekho Mumbai), Sectors at the close
with Grid/List switch and Groww-style names and icons, charts with a series switch).

Conventions: Groww-style `‹ ›` column switches (state in localStorage "views"); folded "Legend (n)" on multi-line
charts; tap-to-inspect cursor; ranges 1D/1W/1M/1Y/5Y/All; ₹; dates "25 Nov"; light/dark toggle top right.

Tiles: level in large type, then change in points and % (India and World; points = level × % / (100 + %)).
Fuel: change at the last price change and its date, or "unchanged". Today's decisions: columns trade | You
(👍/👎 icon or "Unrated") | result; after midnight it shows the last session's decisions with "Recent trades.
Today's proposals load after the close." Holidays: a holiday card; values kept till midnight, cleared at the
morning update.

Data: `app/data/desk.json` from the app-export Lambda: the dashboard's SQL datasets (desk_*, intra_*, swing_*,
longterm_*, sector_board, sector_stocks, markets_kpis incl. levels and Brent %, india_kpis, council_test, …), Yahoo
series (Nifty, Sensex, USD/INR, gold, silver, Accenture; whole history + last month merged; a refresh never drops
a day the previous one had), NSE holidays, IBJA bullion, CarDekho fuel (with previous price and change date),
paper-trader files (morning plan, pre-open gaps, council scorecard). Refreshes: Mon–Fri 09:10, 16:15, 20:30;
Tue–Sat 11:40 and 00:20; Sat 08:45. Served by `app_web` (CloudFront needs account verification, so a Lambda URL).

---

## 13. Dashboard (Databricks)

Pages Desk, Intraday, Swing, Long term, Your calls, Global markets; each page: tiles, one main chart, breakdowns,
tables; a Show filter (real/shadow/both) on Intraday, Swing, Long term; "In plain words" summaries from
`ai_summarize`. All datasets are SQL in `infra/databricks/dashboard.tf` (`dashboard_datasets` map; shared SQL
pieces end in `_sql`, e.g. `sector_name_sql`, `strategy_scoreboard_sql`); `scripts/check_sql.py` runs every query
with EXPLAIN against the warehouse on each PR.

---

## 14. Infrastructure, identities, secrets, CI/CD

Free-tier constraints that shape everything: AWS free plan (only S3, Lambda, EventBridge Scheduler, SSM, IAM roles,
CloudWatch Logs; Sydney; no OIDC → IAM users with keys in GitHub environments); Lambda ≤15 min (sessions run in
GitHub Actions); GitHub jobs ≤6 h and cron can be hours late (start from the kicker, cron only as backup);
Databricks Free Edition (one pipeline at a time, compute quota); Claude plan usage shared with chats.

| Identity | Can |
|---|---|
| Owner (`aws login`) | Everything |
| `stocks-gha-plan` | Read-only plan on PRs |
| `stocks-gha-apply` | Apply on merge; IAM only for `stocks-*` roles and `stocks-gha-*` users |
| `stocks-gha-trader` | Trader state bucket read/write (no delete), Telegram + Databricks parameters |
| Lakehouse Lambda roles | Own bucket, parameters, pusher token |
| `stocks-trader-guardian-role` | Trader state bucket, Telegram + Databricks parameters (push token, warehouse) |
| `stocks-trader-kicker-role` | GitHub dispatch token only |
| Claude in a session | Only the MCP tools; no shell, files or web |

Secrets (SSM unless noted): `/stocks/telegram-bot-token`, `/stocks/telegram-chat-id`,
`/stocks/databricks-pusher-token` (180 days), `/stocks/databricks-workspace-url`, `/stocks/databricks-warehouse-id`,
`/stocks/massive-api-key`, `/stocks/fred-api-key`, `/stocks-trader/github-dispatch-token` (1 year, Actions
read/write), `/stocks/desk-app-url`; GitHub env `trading`: `CLAUDE_CODE_OAUTH_TOKEN` (1 year; billing the
subscription, never an API key), AWS keys. New: `/stocks/upstox-analytics-token`.

S3: `stocks-lakehouse-landing-<account>` (raw archive, versioned), `stocks-trader-state-538498973473` (ledger,
journal, plans, reports, exports, council, models, preopen, opening), the Terraform state bucket.

CI/CD: work on a branch → PR to `main` → CI (pytest, `terraform fmt`, `validate`), Checkov + CodeQL security,
`terraform plan` posted on the PR (lakehouse also `check_sql.py`) → owner says "merge" → squash merge →
`terraform apply` in `production`. Ruleset `protect-main` (PR required, no force push, no deletion). Repos public
(branch rules on the free plan). LF endings, committed `project.auto.tfvars` and `.terraform.lock.hcl`, pinned
action SHAs.

Python: trader runtime is standard library + boto3 (`mcp>=1.30.0` for the session); model job adds scikit-learn
and numpy; Python 3.13 in workflows. App tests: Playwright (Chromium) render tests with fixed clock.

---

## 15. Reviews and governance

1 Dec (swing auto, 23 Nov changes, reviewer speed options using `reviewer_sec`), ~8 Dec (scanner signals), mid-Dec
(swing shadows vs NIFTYBEES), 18 Dec (long-term go/no-go), then monthly. After each: clean up, docs, Field Guide.
Decisions are logged in `docs/DECISIONS.md` (sections 1–20 today; copy both repos' registers into one).

---

## 16. Key decisions (short)

- Pools 20/30/50 of ₹2 lakh (9 Nov). Ledger reset 17 Nov (Day 1 = 18 Nov).
- Swing original rules failed backtests → NIFTYBEES (9–24 Nov) → auto momentum + news from 24 Nov.
- Ratings never train the system (17 Nov).
- Trailing stop stays on paper; lagging-sector filter live; 5 open positions (23 Nov council).
- Friend's review ideas shown as information only (levels, patterns, weekly RSI, pre-open auction, TradingView
  buttons, goal page); no options (24 Nov).
- History backtests 2019–2026: nothing beat NIFTYBEES (24 Nov).
- Trader-skill ideas rebuilt: gate margins for the reviewer, holdings news alert, drift band (not adopted) (24 Nov).
- No tax part (owner).
- Council shadow on every proposal; caveman answers dropped for the live reviewer (25 Nov).
- Proposals in human mode no longer wait for the reviewer (26 Nov).
- Model shadow job started from AWS, scoring the last finished session (26 Nov).

---

## 17. Open items

1. Upstox migration (paused until the account is reactivated and the token exists).
2. Standardise stock links (Telegram, app, brief) — waiting on the owner's button choice.
3. Live sector moves (after Upstox).
4. Reviewer speed options 3–6 dropped in practice (reviewer ~2 s); the timing line shows the real wait (agent).
5. "Models" group in Rules compared and the council's numbers: first data after the 26 Nov backfill reaches the
   app (00:20 refresh, 27 Nov).
6. Check the 👍 on ITC (25 Nov) appears after the Auto Loader fix and backfill export.
7. Reviews: 1 Dec, ~8 Dec, mid-Dec, 18 Dec.

---

## 18. Build order for the single repo

Each step is one PR; the owner says "go" before building and "merge" before merging.

1. **Skeleton:** layout from 3.2, CLAUDE.md (section 1), copy docs, merge CI; both test suites pass unchanged.
2. **Infra merge:** one AWS stack importing every existing resource (no recreation); Databricks stack unchanged;
   one state key; plan must show no destroys of buckets, SSM parameters or Lambdas.
3. **Shared modules:** one HTTP client, one Telegram module, one storage module; tests.
4. **Upstox client** (`fetchers/upstox.py`): token from SSM, instrument master → symbol map (cached daily), quotes,
   intraday and historical candles, holidays/market status; rate-limit aware; tests on recorded sample responses.
5. **Live prices** behind one function in `trader/market.py`: Upstox first, Yahoo fallback; log both for 2 sessions,
   then switch.
6. **Calendar and daily candles** (trader + app Yahoo Indian series) to Upstox.
7. **Fundamentals** to Upstox; compare one week of picks.
8. **Minute-history backtest** (section 6 step 5); results to the next review.
9. **News shadow, corporate actions, live sectors.**
10. **Docs, diagrams, Field Guide.**

Acceptance checks after each step: all tests pass; one full trading day runs with no reconciliation mismatch; app
renders every tab in light and dark with no page errors; `check_sql.py` passes; Telegram messages unchanged except
where the step says.

---

## 19. Change log, 18–26 Nov 2026 (PR numbers)

**stocks_lakehouse**
- #97–#99 app layout v2, IBJA gold/silver, today-only values, last-close fixes; #100 `nse_index_daily` table fix;
  #101 morning cards, UI, theme toggle; #102 cleanup + seeding volumes; #103 CLAUDE.md; #104 council card;
  #105 NIFTYBEES per shadow; #106 scoreboard by value; #107 Groww switches, short names, real swing rename.
- #108 20-item polish: ₹, short dates, no "18 Nov", thumbs icons, glance levels, Selector card removed, Rules
  compared grouped + Show all, one-line banners, short suggestion SQL, top 5 + Show all, quality pick tests on tap,
  ★ notes, trimmed notes, legends.
- #109 folded legends everywhere; reaction column (Unrated).
- #110 World levels + points, India points, fuel change tracking.
- #111 last session's decisions after midnight; Sensex keep-last-day; late refresh 23:55 → 00:20.
- #112 Auto Loader `allowOverwrites` for trader feeds (evening ratings were lost); portfolio newest-file fix.
- #113 Yahoo series: merge last month into whole history (Sensex stopped at 23 Nov).
- #114 Sectors list view with icons; Bank/Finance and Pharma/Health split (`sector_name_sql`).

**paper-trader**
- #97 reviewer gate margins, holdings news, drift-band backtest; #98 docs; #99 cleanup; #100 CLAUDE.md;
  #101 council shadow.
- #102 human-mode proposals sent first; reviewer reply with its time.
- #103 timing line on every proposal; journal scan/sent.
- #104 model shadow + council score the last finished session; 16:10 AWS kick; `day` input; backfill 18–26 Nov run.

---

## 20. Known problems and lessons (don't repeat)

1. **Auto Loader skips overwritten files** unless `cloudFiles.allowOverwrites` is on. Re-exports overwrite a day's
   file, so the 23:30 export and evening ratings never arrived until 26 Nov. Any re-written landing file needs it.
2. **Databricks file-arrival triggers may ignore overwritten files** (unconfirmed). If evening exports don't start
   `stocks-trading`, write a new file name per export (silver already keeps the newest copy).
3. **GitHub scheduled workflows can run 8–11 hours late.** Start anything time-critical from the AWS kicker; jobs
   that score "today" must score the last finished session instead.
4. **Yahoo's whole-history daily answer can lag days**; merge its one-month answer. A refresh must never drop a day
   the previous refresh had.
5. **Groww links built from company names break** on renamed/demerged stocks; use symbol-based links.
6. **Reviewer latency was guessed (20–40 s), measured at ~2 s.** Measure before optimising (timing line).
7. **NSE sites block scripts** at times; keep fallbacks and say "unavailable" honestly; never fill with older data.
8. **Free-tier limits:** Databricks runs one pipeline at a time (tasks retry every 15 min); CloudFront needs account
   verification; no GitHub OIDC on the AWS free plan.
9. **Session claims:** a session claims its phase once a day, so the kicker and the cron backup can't double-run.
10. **Journal appends need a lock** when threads write (fixed 25 Nov).
11. **Repo write access can drop** after long pauses (GitHub App/connector); reconnect at claude.ai connectors.
12. **Upstox account dormancy** blocks token generation until a segment is reactivated.

Sources for Upstox: https://upstox.com/developer/api-documentation/api-overview,
https://upstox.com/developer/api-documentation/analytics-token,
https://upstox.com/help-center/how-to-reactivate-an-upstox-account-that-has-been-dormant-for-more-than-24-months-250113/
