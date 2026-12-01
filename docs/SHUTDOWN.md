# Shutdown and archive (1 Dec 2026)

> The same file is in [stocks_lakehouse](https://github.com/bumblebee26/stocks_lakehouse/blob/main/docs/SHUTDOWN.md)
> and [paper-trader](https://github.com/bumblebee26/paper-trader/blob/main/docs/SHUTDOWN.md).

The owner wound the platform down on 1 Dec 2026 to stop its Claude usage. This page records the final state,
what the experiment found, how to save the data, how to delete the cloud resources, and how to restart.

## Final state

| Part | State |
|---|---|
| Trading sessions (Claude) | Stopped 27 Nov 12:33 IST; the workflow is disabled |
| Model shadow and council test (Claude) | Disabled 27 Nov |
| Company fundamentals, long-term shadow (GitHub, Saturdays) | Disabled 1 Dec |
| Kicker, guardian, responder (AWS) | Schedules off from 1 Dec (`dispatch_enabled`, `guardian_enabled`, `responder_enabled` = false) |
| Lakehouse fetchers, news, 08:30 brief, app refresh (AWS) | Schedules off from 1 Dec (`schedules_enabled = false`) |
| Databricks jobs | All schedules and file-arrival triggers paused from 1 Dec (`jobs_paused = true`) |
| Data | Still in S3 and Databricks until the steps below are done |
| Repositories | To be archived (read-only) after the steps below |

Last trading data: intraday until 27 Nov (morning), swing pool auto mode until 1 Dec, shadow models and the council
test backfilled for 18–26 Nov.

## What the experiment found

- **Intraday:** over 2,093 backtested setups every rule set lost money before the live trial (current rules
  −445R, the best model −98R). The paper results from 18 Nov are on the dashboard (Intraday page); no variant
  reached the pass bar (200+ trades, above the luck line), and the real-money criteria in
  [SYSTEM_PLAN.md](SYSTEM_PLAN.md) were never close to met. Decision stays **no go**.
- **Swing:** the momentum + news rules (live in auto mode from 24 Nov) trailed simply holding NIFTYBEES on NSE
  2019–2026 (+32.2% vs +106.3% on 2020–24; −19.1% vs +10.8% on 2025–26). No other swing idea beat NIFTYBEES.
- **Long-term:** a modest edge with smaller falls in the no-hindsight backtest (+1.9%, +8.4% re-picked, vs
  +0.3%); the momentum versions trailed NIFTYBEES on 2025–26. The 18 Dec go/no-go was not reached.
- **Engineering lessons** (also in the rebuild spec): Auto Loader skips overwritten files unless
  `cloudFiles.allowOverwrites` is on; GitHub scheduled workflows can start hours late (start them from AWS);
  Yahoo's long history can lag days; Groww links built from company names break on renamed stocks; measure
  before optimising (the reviewer took ~2 s, not the guessed 20–40 s).

A full description for rebuilding the platform as one repository on Upstox data is in
[REBUILD_SPEC.md](REBUILD_SPEC.md).

## 1. Save the data (owner, from your computer)

Needs the AWS CLI. Run `aws login` first.

```bash
mkdir -p stocks-archive && cd stocks-archive
# The trader's journal, ledgers, plans, reports, council and model results, backtests (small)
aws s3 sync s3://stocks-trader-state-538498973473 ./trader-state --region ap-southeast-2
# The phone app's last data file (every dashboard dataset in one JSON)
aws s3 sync s3://stocks-desk-app-538498973473/app ./app --region ap-southeast-2
```

Gold tables as CSV: in Databricks, open **SQL Editor**, run each query below and use **Download → CSV**:

```sql
SELECT * FROM stocks.gold.trades;
SELECT * FROM stocks.gold.trading_daily;
SELECT * FROM stocks.gold.proposal_outcomes;
SELECT * FROM stocks.gold.track_record;
SELECT * FROM stocks.gold.shadow_rules_summary;
SELECT * FROM stocks.gold.orb_test;
SELECT * FROM stocks.gold.model_backtest;
SELECT * FROM stocks.gold.portfolio_daily;
SELECT * FROM stocks.gold.shadow_pools_daily;
SELECT * FROM stocks.silver.pool_trades;
SELECT * FROM stocks.gold.rating_review;
```

The raw landing archive (NSE history 2019–2026 and the daily files) is not saved in this plan; add
`aws s3 sync s3://stocks-lakehouse-landing-538498973473 ./landing` if you change your mind before step 2.

## 2. Delete the cloud resources (owner, from your computer)

Needs Terraform ≥ 1.10, the AWS CLI with `aws login`, and a Databricks personal access token
(Databricks → Settings → Developer → Access tokens). Do the steps in this order.

1. **Databricks tables first.** In the SQL Editor: `DROP CATALOG stocks CASCADE;`
   (the catalog isn't set to delete itself while it holds tables).
2. **Empty the two data buckets.** AWS console → S3 → `stocks-lakehouse-landing-538498973473` → **Empty**;
   the same for `stocks-trader-state-538498973473`. (They keep old versions, which the console's Empty removes.)
3. **Databricks stack** (stocks_lakehouse):
   ```bash
   cd stocks_lakehouse/infra/databricks
   cp backend.hcl.example backend.hcl            # put the account id in the bucket name
   cp terraform.tfvars.example terraform.tfvars  # put the workspace URL in
   export DATABRICKS_TOKEN=<your token>
   terraform init -backend-config=backend.hcl
   terraform destroy
   ```
   Resources already removed by step 1 are skipped. If one says "not found", run `terraform state rm <address>`
   for it and run `terraform destroy` again.
4. **Lakehouse AWS stack:** `cd ../aws`, then the same `cp backend.hcl.example backend.hcl`, `terraform init
   -backend-config=backend.hcl`, `terraform destroy`.
5. **Trader AWS stack:** `cd paper-trader/infra/aws`, same three commands.
6. **State bucket last:** `cd stocks_lakehouse/infra/bootstrap && terraform init && terraform destroy` (empty the
   bucket in the console first if it refuses).

## 3. By hand (owner)

- Revoke the Claude token used by the sessions (it was made with `claude setup-token`; Claude settings), and
  delete the GitHub secret/environment `trading` in paper-trader.
- Revoke the GitHub fine-grained token used by the kicker (GitHub → Settings → Developer settings).
- Databricks: delete your bootstrap access token; optionally the workspace.
- GitHub: delete the `production` environments' AWS keys in both repos (the IAM users are gone after step 2).
- Telegram (optional): BotFather → `/deletebot`.
- Check AWS → Billing that nothing is left running.

## 4. Archive the repositories (owner)

GitHub → each repo → Settings → General → **Archive this repository**. Archive only after steps 1–3: workflows
can't run in an archived repo.

## How to restart instead (before step 2)

1. GitHub → Actions: enable Trading session, Model shadow, Company fundamentals, Long-term shadow (paper-trader).
2. paper-trader `infra/aws/project.auto.tfvars`: the three switches back to `true`; lakehouse
   `infra/aws/project.auto.tfvars`: `schedules_enabled = true`; lakehouse `infra/databricks/variables.tf`:
   `jobs_paused` default `false`. Merge, and Terraform applies them.
