# FraudVision AI - Project Progress Report

Date: 2026-12-03
Scope: fraud detection on SLT OCS daily data usage using the Databricks medallion architecture
(bronze, silver, gold), rules and thresholds first, models later.

New readers: start with section 14. It explains the whole logic (data, rules, percentages, score, model and decision) in plain words, with a worked example.

---

## 1. Summary

| Item | Status |
|---|---|
| Source reports reviewed (4 files) | Done |
| Model approach decided | Done (rules, then Isolation Forest, combined into a decision) |
| Real data schema and quality profiled (6 daily parquet files, 8,694,703 rows; the first 3 files were profiled locally) | Done |
| Threshold logic validated against the reports | Done (25 Oct P97 figures match; flag counts within about 10% of the report) |
| Project code (bronze, silver, gold, rules, scoring, features, model, decisions) | Written and **run on Databricks** |
| Databricks workspace folder `FraudVision_AI` | Done: 6 short notebooks, `fraudvision/` package, `config.yml` |
| Notebooks 01 to 06 run on Databricks (serverless) | **Done** for 25-30 Oct (6 days, 614,224 subscribers). The daily job starts by itself when a new file arrives in `landing_files` (section 13.8) |
| Tables in `fraud_detection` (bronze, silver, gold) | Created |
| Isolation Forest | Trained and stored in the `gold.models` volume |
| Final decisions | BLOCK 184, REVIEW 1,437, NORMAL 612,603 (6 days, 25-30 Oct). The decision now comes from one total score (30% rule score + 70% model percentile) and has three outcomes (see section 14.7). The first run gave BLOCK 573, REVIEW 6,706, MONITOR 23,100, NORMAL 573,471 |
| Unit tests | 2 model tests pass locally; the Spark tests are not run locally (no Java or PySpark) |
| Weights and bands | Replaced by an applied proposal (see `Rule_Weights_Proposal.md`); **not validated against real fraud cases** |
| FraudVision AI web app (Databricks App) | **Built and deployed** (see section 13): subscriber lists, risk analytics, demasking, users and access, activity log |
| App tests | 82 backend tests and 13 frontend tests pass |
| Real phone numbers for demasking | **Not loaded yet.** The mapping table is empty and must come from SLT |

---

## 2. Source documents reviewed

| File | What it contains |
|---|---|
| `Rules_Analysis.docx` (Report 1) | Baseline rules 01-07 run on the data, subscriber scores, risk tiers, package rankings. Uses binary GiB. |
| `Rules and thresholds.docx` (Report 2) | Audit of rule realism and thresholds, percentile sweeps, recommended thresholds and scoring. Uses decimal GB. |
| `SLT_P97_Thresholds_and_Fraud_Review.pdf` (Report 3) | How the P97 thresholds were produced, good and bad cases, production guardrails. |
| `Report_Comparison.pdf` | Side by side comparison of the three reports and the final recommended thresholds. |

The four files were moved to `docs/reference/`.

Key points taken from them:
- P97 flags about 3% of rows by design, mostly legitimate heavy users, so it is a screening rule and not proof of fraud.
- 79% of rule 4 alerts have an upload under 1 GB, and rules 1 and 2 overlap by 88%.
- The reports disagree on units (GiB or decimal GB) and on how to handle small cohorts.
- No confirmed fraud labels exist, so a supervised model cannot be trained yet.

---

## 3. Approach and model decision

1. **Rules and thresholds** (built now). Explainable baseline, based on the Report 2 recommendations.
2. **Unsupervised anomaly model** (phase 2). Isolation Forest or an autoencoder on the subscriber feature table, to catch patterns the rules miss.
3. **Supervised model** (phase 3). LightGBM or XGBoost, only after analysts confirm cases and labels exist.

---

## 4. Databricks workspace findings

Workspace: `dbc-e8e24682-6ed4.cloud.databricks.com` (Free Edition, serverless only). Inspected through Chrome, read only.

- Catalog `fraud_detection` has schemas `default` (no tables), `information_schema` and `raw`.
- `raw` holds one volume, `landing_files`, at `/Volumes/fraud_detection/raw/landing_files` with three files:

| File | Size |
|---|---|
| `FACT_OCS_DAILY_DATA_USAGE_20261025_masked.parquet` | 107.80 MB |
| `FACT_OCS_DAILY_DATA_USAGE_20261026_masked.parquet` | 115.89 MB |
| `FACT_OCS_DAILY_DATA_USAGE_20261027_masked.parquet` | 116.13 MB |

- No bronze, silver or gold tables exist yet.
- Actions taken in the workspace: created the folder `FraudVision_AI` under the user's home folder (`/Workspace/Users/sanujidewmini29@gmail.com/FraudVision_AI`). Nothing else was changed. No files were uploaded and no notebooks were run.

---

## 5. Data profile (6 daily files in Databricks; the first 3 were profiled locally)

| Day | Rows | Subscribers with usage |
|---|---|---|
| 2026-10-25 | 1,398,104 | 558,633 |
| 2026-10-26 | 1,453,448 | 587,229 |
| 2026-10-27 | 1,451,613 | 581,931 |
| 2026-10-28 | 1,464,390 | 586,287 |
| 2026-10-29 | 1,461,906 | 585,477 |
| 2026-10-30 | 1,465,242 | 585,529 |
| Total | 8,694,703 | 614,224 different subscribers |

All 8,694,703 rows passed the silver checks (quarantine is empty).

- About 558K distinct subscribers per day. `calling_party_number`, `pri_identity` and `charging_party_number` are identical (masked), so `calling_party_number` is the subscriber key.
- `offer_category` is BASE or ADDON. `customer_segment` is almost all RETAIL. `pay_type` is always POSTPAID.
- Volumes `up_flux`, `down_flux`, `total_flux` are in bytes. `total_flux = up_flux + down_flux` on every row. The `*_mb` columns are bytes / 1024^2.
- There is no separate free-unit volume column. A row's `total_flux` is the usage drawn from the free unit named in `free_unit_type_name`. Rows with `consumption_type = PAY_AS_YOU_GO` (about 17.8K over the first three days) have no free unit.
- About 70 cohorts per day (date, segment, primary offer, category) have at least 1,000 rows. They cover about 95% of rows.

### Validation against the reports (25 Oct, decimal GB)

| | Recomputed | Report |
|---|---|---|
| BASE P97 | 24.05 GB (n = 557,470) | 24.05 GB (n = 557,470) |
| ADDON P97 | 14.77 GB (n = 120,778) | 14.77 GB (n = 120,778) |

The aggregation logic (customer, date, segment, primary offer, category, with ADDON supplementary offers summed) reproduces the reports exactly.

---

## 6. Column handling

The raw files have 47 columns.

### 6.1 Columns used by the rules (mapped to canonical names)

| Canonical name | Raw column | Used for |
|---|---|---|
| subscriber | `calling_party_number` | All rules |
| usage_date | `usage_date_key` | All rules (int yyyyMMdd converted to date) |
| customer_segment | `customer_segment` | Cohort and peer keys |
| primary_offer | `primary_offer_code` | Cohort and peer keys |
| supp_offer | `supplementary_offer_code` | Rules 6 and 7 |
| offer_category | `offer_category` | Cohort key (BASE or ADDON) |
| upload_bytes | `up_flux` | Rules 1-4 |
| download_bytes | `down_flux` | Rules 1-4 |
| free_unit_type | `free_unit_type_name` | Rule 5 (type parsed with a regex) |
| free_unit_bytes | `total_flux` | Rule 5 (only on rows that have a free unit) |

Two of these mappings are my interpretation, because the reports do not name the columns: `up_flux` and `down_flux` for upload and download, and `total_flux` on free-unit rows for free-unit consumption.

### 6.2 Columns removed

**Removed at bronze (5 columns, 100% null).** They are null-typed in the parquet and Delta cannot store a NullType column.

`reserved_1`, `reserved_2`, `reserved_3`, `reserved_4`, `reserved_5`

**Dropped in silver (12 columns, 99.6% null or more).** Dropped at the user's request. The pay-as-you-go signal is still available through `consumption_type`.

| Column | Null fraction |
|---|---|
| `calling_vpn_top_group_number` | 99.92% |
| `calling_vpn_group_number` | 99.92% |
| `current_balance` | 99.97% |
| `currency_id` | 99.97% |
| `charged_amount` | 99.59% |
| `debit_amount` | 99.59% |
| `debit_from_prepaid` | 99.59% |
| `debit_from_advance_prepaid` | 99.59% |
| `debit_from_postpaid` | 99.59% |
| `debit_from_advance_postpaid` | 99.59% |
| `debit_from_credit_postpaid` | 99.59% |
| `total_tax` | 99.59% |

Order of decisions: the first draft dropped everything at 95% null or more, then the rule was narrowed to 100% null only, then the user asked for `charged_amount` and the `debit_*` columns to be removed, and finally for all 12 columns above.

### 6.3 Columns kept

All other raw columns are carried into the silver clean table (under 1% null), including `bill_cycle_id`, `remaining_amount`, `consumption_type`, `rating_group`, `user_state`, `pay_type`, the offer names, the free-unit columns and the `*_mb` columns.

`ul_dl_ratio` (5.24% null) is also kept in the clean table. The pipeline does not use it. It recomputes the ratio from daily totals, because the ratio is undefined when download is zero.

Each run writes `silver.column_null_report`, which flags any column at 95% null or more, as a drift check for future feeds.

`pri_identity` and `charging_party_number` (identical to the subscriber key on all 4,303,165 rows) are dropped from silver, so `subscriber` is the only identity column. The `*_mb` columns are still kept, though redundant.

---

## 7. Columns and tables added by the pipeline

### 7.1 Bronze (`bronze.ocs_usage`)
Raw columns as strings, plus lineage columns `_ingest_ts` and `_source_file`.

### 7.2 Silver

| Table | Contents |
|---|---|
| `ocs_usage_clean` | Typed, valid rows. Canonical columns plus all carried raw columns. Adds the parsed `free_unit_type` (for example `MidNightThriller`). |
| `ocs_usage_quarantine` | Rejected rows with `_dq_reason`: missing_subscriber, invalid_usage_date, invalid_offer_category, missing_primary_offer, no_volume_columns, negative_volume |
| `column_null_report` | column_name, null_count, null_fraction, warn |
| `daily_usage` | One row per subscriber, date, segment, primary offer, category. Adds `upload_gb`, `download_gb`, `total_gb`, `ul_dl_ratio` (null when download is under 1 MiB), `zero_dl_pos_ul`, `supp_offer_count`. ADDON supplementary offers are summed. |
| `daily_supp_usage` | Per subscriber, date, supplementary offer: `total_gb` |
| `daily_free_units` | Per subscriber, date, category, `free_unit_key`: `free_gb`. All ADDON free units are summed into `ADDON_ALL`. |

### 7.3 Gold

| Table | Contents |
|---|---|
| `cohort_thresholds` | Per cohort: row counts and thresholds for total, download, upload, ratio. A threshold is null when the cohort has fewer than 1,000 eligible rows. |
| `peer_thresholds` | Peer P99 per primary offer, supplementary offer, segment, category (at least 30 peers) |
| `free_unit_thresholds` | Per free unit: weekly Medium, weekly High, single-day spike |
| `rule_hits` | One row per rule hit: rule_id, level, value, threshold, multiple |
| `zero_download_review` | Zero download with positive upload, kept out of the ratio rule |
| `subscriber_risk` | `volume_points`, `other_points`, `risk_score`, `risk_band`, `rules_hit`, `n_rules_hit`, `max_multiple`, `max_days_hit` |
| `subscriber_features` | Behaviour features (active days, average and maximum daily usage, standard deviation, ratio statistics, offer counts, add-on use), per-rule hit counts, flagged days, flag rate, score and band. Input for phase 2. |

---

## 8. Rules, thresholds and scoring as configured

All values live in `conf/config.yml`.

| Rule | Setting |
|---|---|
| 1-3 Daily total, download, upload | Cohort P99 (the original spec was P97), cohorts under 1,000 rows not scored |
| 4 Upload/download ratio | Cohort P97, download at least 1 MiB, upload at least 1 GB |
| 5 Free units | Weekly Medium = 7 x daily P95, weekly High = 7 x daily P99, spike = daily P99.9. BASE units Free and MidNightThriller; ADDON summed per customer. |
| 6 Peer comparison | At least 3x peer P99 (BASE) or 2x (ADDON), at least 1 GB, at least 30 peers |
| 7 Supplementary offer count | BASE at least 3, ADDON at least 6 (Report 2: at least 5 flags 77 customers, the documented 2 corresponds to 6) |

Scoring (applied, see Rule_Weights_Proposal.md): points depend on where the hit happened (base package or add-on): rules 1-3 give 1.5 / 6.5 each (capped at 19.5 combined), rule 4 gives 3 / 13, rule 5 gives 3 / 13, rule 6 gives 7.5 / 32.5, rule 7 gives 12 / 52; maximum 100. Each day is scored on its own and a subscriber keeps the worst day. Bands: Critical 60 or more, High 50-59, Medium 30-49, Low 10-29. The original report weights (rules 1-3 4/6, rule 4 8/12, rule 5 5, rule 6 20, rule 7 25; bands 50/30/20/4) were replaced because they could not exceed 77 points. Full run on 25-27 Oct: BLOCK 573, REVIEW 6,706, MONITOR 23,100, NORMAL 573,471.

Deliberate deviations from the original specification, all taken from the Report 2 recommendations: P99 instead of P97 for rules 1-3, the 1 GB upload floor on rule 4, add-on count of 6, and the 15 point cap.

Unit: decimal GB (1 GB = 1,000,000,000 bytes), because it reproduces the report figures. It can be switched to GiB with one setting.

---

## 9. Project deliverables

Location: `C:\Users\dewmi\Downloads\FraudVision_AI`

| Path | Purpose |
|---|---|
| `databricks_import/` | The folder uploaded to the workspace: 6 short notebooks (01 to 06), `fraudvision/*.py` and `config.yml` |
| `src/fraudvision/` | Package: config, io, bronze, silver, thresholds, rules, scoring, pipeline |
| `conf/config.yml` | Column mapping, unit, thresholds, scoring, drop lists |
| `notebooks/` | Thin notebooks for the bundle job |
| `databricks.yml`, `resources/jobs.yml` | Databricks Asset Bundle and job definition |
| `tests/` | pytest tests (model tests run locally; Spark tests need PySpark) |
| `tools/build_workspace_folder.py` | Regenerates `databricks_import/` from `src/` and `conf/` |
| `docs/null_profile.md` | Column null profile |
| `docs/Rule_Weights_Proposal.md` | Applied rule weights and bands, with the 25 Oct comparison |
| `docs/reference/` | The four source reports |
| `app/` | The FraudVision AI web app: `fraudvision_app/` (Python API), `frontend/` (the screens), `tests/`, `app.yaml` |
| `README.md` | Architecture, layout, run instructions, open items |

---

## 10. Verification status

- The full pipeline (notebooks 01 to 06) ran on Databricks serverless on 25-27 Oct and every cell succeeded. The daily job later ran by itself for 28-30 Oct (file-arrival trigger), and notebooks 03 and 06 were run once more after the rule points changed.
- Bug fixed on the first gold run: `count("*")` inside a pivot is rejected by Spark Connect. Replaced by conditional counts.
- Scoring changed from window-wide to per day (each day scored alone, subscriber keeps the worst day), because adding hits across days inflated scores.
- 25 Oct alone against the report (report points): flagged at score 4 or more 13,820 vs 14,141; at 30 or more 504 vs 548; at 50 or more 7 vs 13; highest score 52 vs 60. The remaining small gap is not explained yet.
- Not verified: the weights, bands, total score cut-offs and the 184 BLOCK customers against confirmed fraud cases (none are available).
- The app was checked on the live data (first 603,850 subscribers, now 614,224 over 6 days): lists, filters, the subscriber window, package and add-on tables, charts and the demasking screen load and show correct numbers. 82 backend tests and 13 frontend tests pass.
- Not verified: demasking with real phone numbers (the mapping table is empty), and the silver column change (see section 11, item 11).

---

## 11. Open items and risks

1. **No fraud labels.** Weights, bands and the model cut-offs are judgment. BLOCK needs human approval.
2. **831 REVIEW subscribers** (total score 75 to 85) is the analyst queue. A subscriber needs a rule score above 0 to reach REVIEW, and base package hits give few points, so the queue is small. Move the REVIEW cut-off in `config.yml` to change it.
3. **Interpretation of two column mappings** (upload and download, free-unit volume). Worth confirming with the report authors.
4. **Small gap to the report** on 25 Oct (about 8 to 10% fewer flagged). Possible causes: cohort minimum size, rule 4 upload floor, rule 7.
5. **Absolute volume floors** for rules 1-3 are 0 (disabled). They need calibration on 30-90 days of history.
6. **Only 6 days of data.** Cohorts are per day for now. With a longer history, switch to rolling cohorts.
7. **Rule 7 period.** The reports suggest a billing cycle. `bill_cycle_id` exists, but rule 7 counts over the whole window.
8. **Scheduling.** `resources/jobs.yml` uses classic job clusters, which Free Edition does not support. Notebooks are run manually, and the bundle notebooks in `notebooks/` do not cover steps 04 to 06.
9. **Workspace setup cell.** After editing a `.py` file in the workspace, run `dbutils.library.restartPython()` before re-running a notebook, or the old code stays in memory.
10. **High score is a lead, not proof of fraud.** Heavy but legitimate use will score. Feed confirmed outcomes back as labels.
11. **Duplicate subscriber columns.** `pri_identity` and `charging_party_number` are identical to `calling_party_number`. They are now in the silver drop list in `config.yml`, but the pipeline has not been re-run, so existing silver rows still have them.
12. **Demasking needs real numbers.** The table `fraud_detection.secure.msisdn_mapping` is empty. SLT must supply the masked id to phone number list. An admin loads it from a restricted place, never through chat or the repository.
13. **MONITOR was removed.** The pipeline now gives only BLOCK, REVIEW and NORMAL. The table `gold.fraud_decisions` still holds the old MONITOR rows until notebook 06 is run again. Until then the app reads MONITOR as NORMAL, so every screen already shows three decisions.
14. **Add-on names come from the silver clean table** (`silver.ocs_usage_clean`). If that table is rebuilt without the supplementary offer columns, the add-on section will be empty.
15. **The app has no fraud labels either.** Its evidence strength (Weak, Moderate, Strong) is a reading aid, not a verdict.
16. **Sign out is only partly possible.** The app runs behind the Databricks sign-in, so it cannot end that session. The Sign out button clears the saved settings in the browser and shows a signed-out page. Passwords belong to the Databricks sign-in, so Reset password opens the Databricks page.

---

## 12. Next steps

1. Review the Critical and High subscribers and the 128 BLOCK customers with the fraud team. Sample the REVIEW subscribers that have a rule score of 0 first, because the model alone put them there.
2. Confirm or change the weights and bands in `config.yml`, then re-run notebook 03 (set `start_date` and `end_date`) and notebooks 05 and 06.
3. Load more days (a full month) and re-check the rule shares, cohorts and floors.
4. Switch rule 7 to the billing cycle and calibrate the volume floors.
5. Make the job serverless-compatible and schedule it, including steps 04 to 06.
6. Feed confirmed fraud outcomes back as labels for a supervised model.
7. Load the real phone number mapping into `secure.msisdn_mapping`, then test demasking with a small batch.
8. Re-run the pipeline once to apply the silver column change, and check the app still shows add-ons.
9. Re-run notebook 06 so the gold table stores NORMAL directly instead of the old MONITOR rows.

---

## 13. The FraudVision AI web app

### 13.1 What it is

A web app that runs inside Databricks. It reads the gold tables and lets analysts review the results without writing SQL. It is called `fraudvision`. Only people who can sign in to Databricks can open it, and the app has its own list of approved users.

### 13.2 Screens

| Screen | What it shows |
|---|---|
| Executive summary | Subscriber counts, BLOCK and REVIEW totals, six "Where to focus" cards, key findings in plain words, rule hits per day, and each day's top 5 packages by usage (see 13.7) |
| Subscribers | Every subscriber in pages of 25, 50 or 100. A dropdown (BLOCK is the default; also REVIEW, NORMAL and all), search by id, score range, sort, and CSV or Parquet download. A second tab shows risk by customer segment |
| Subscriber window | Opens when an id is clicked: fraud evidence, total usage, daily usage per package as a line chart (with a dropdown), package-wise analytics, add-ons and supplementary offers, upload and download per day, why it was flagged and the rule hits |
| Risk analytics | Rule statistics, package risk, blocked subscribers by package, a table of the three decisions, a table of total score bands (0-10 up to 90-100) by decision, score distribution and fraud patterns |
| Demasking | Reveals a real phone number for one id or a batch, with an audit record |
| Users and access | Admins approve people and choose which screens each person can open |
| Activity | Who opened, searched, exported and demasked |

All screens share the same filters: period, customer segment and package. Package names are shown instead of codes. The colours follow SLT (blue and green), and there is a light and a dark theme. Decisions are shown as plain coloured words: BLOCK red, REVIEW yellow, NORMAL green. The layout has a dark blue sidebar (it can collapse to icons) with the SLT-Mobitel logo and the FraudVision AI name, and an account menu with Reset password and Sign out.

### 13.3 How a case is judged

The subscriber window has a short "Fraud evidence" panel. It counts five signals:

1. Three or more rules were hit.
2. Rules fired on every active day.
3. Usage is far above other subscribers on the same package (above the 99th percentile and at least 3 times the average, with at least 30 peers).
4. The anomaly model puts the subscriber in the top 1%.
5. The risk band is Critical or High.

Four or more signals is Strong, two or three is Moderate, fewer is Weak. This only helps the analyst read the case. It does not decide anything, and BLOCK always needs human approval.

Package-wise analytics compare each package with every other subscriber on the same package: total, average per day, how many times the package average, the busiest day, and upload share against peers.

Add-ons: each subscriber has one base package per day. The usage is also charged to a base offer and sometimes to add-ons such as Extra GB. These come from the silver clean table and are shown in their own tables and as lines in the chart. For a base package the supplementary offer code names the same product as the base package, so an offer that is only the base package again is not repeated in the add-on section. The Total usage cards show how many base packages and how many add-ons or supplementary offers the subscriber used.

### 13.4 Demasking and access control

- The data uses masked ids. Demasking turns an id back into a phone number from `secure.msisdn_mapping`.
- Only admins listed in the app settings (or approved demask users) can do it.
- The audit record is written before the number is returned. If the record cannot be written, no number is shown.
- Limits: 20 reveals per person per day and 500 ids per batch. A ticket number and a reason are required.
- The phone number column has a Databricks column mask, so only the app reads real values.
- New people who open the app wait for approval. Roles are viewer, analyst and admin, and each person gets only the screens they need.

### 13.5 Technology

Python (FastAPI) for the API, React and TypeScript for the screens, and a Databricks SQL warehouse for the data. All queries use parameters, not text built into SQL. Results are cached for a short time. The app can also run on demo data for tests.

### 13.6 Where it runs

- App: `fraudvision` in the Databricks workspace.
- Code: `FraudVision_AI/app` in the workspace folder, and `app/` in the project folder.
- Tables the app created: `gold.app_users`, `gold.app_activity`, `gold.demask_audit`, the view `gold.offer_names`, and the schema `secure` with the empty table `msisdn_mapping`.

### 13.7 Changes in this version

| Change | What it does |
|---|---|
| Decision by total score | The decision is now BLOCK at total score 85 or more, REVIEW at 75 or more, NORMAL below that, where total score = 30% rule score + 70% model percentile. Chosen by testing weights on the real data (section 14.7). The app works the decision out from the two scores, so it matches the pipeline before notebook 06 is re-run. The Subscribers list has a Total score column and sort, and Risk analytics has a table of total score bands (0-10 up to 90-100) by decision |
| Screens follow the new decision | The subscriber window has a Total score card (with the rule score and model percentile behind it) and a line in the evidence panel with the total score and the cut-offs. The old rule level x model level matrix on Risk analytics was removed, because the decision no longer comes from the levels. It is replaced by a table of the three decisions (subscribers, total score range, average rule score, average model percentile) and the total score band table. The decision help texts give the cut-offs. Everything else (decision counts, queues, package risk, patterns, findings) reads the same decision, so it changed by itself |
| Clearer words | "Flagged" meant two things, so labels now say what they count. **Hit a rule** = at least one rule was hit (rule score above 0, 36,004 subscribers). **BLOCK or REVIEW** = the decision needs attention (the segment and package tables, the finding about the highest rate). The rule band chart and the days-with-a-rule-hit chart are named in the same way |
| Top 10 packages include add-ons | The two Top 10 package charts on Risk analytics (by BLOCK subscribers and by subscriber count) are built from the supplementary offer column, which holds the base package and the add-ons together: on BASE rows (214 offers, name prefix POP_SO_M) it is the base package, on ADDON rows (45 offers, prefix POP_SO_A) it is an add-on. 35 of the 45 add-ons were found by name in the shared add-ons file. Each bar says (base package) or (add-on), and a subscriber counts once in each they used |
| Base package and add-on points | Rule points now depend on the category of the hit: base package hits count 30% of the old points and add-on hits 130% (config `scoring.points`, rule score capped at 100). The pipeline was re-run on 25-27 Oct (notebooks 03 and 06): BLOCK 101, REVIEW 831, NORMAL 602,918. My earlier estimate from the raw hits (BLOCK about 112, REVIEW about 3,650) was too high for REVIEW. The Rule statistics table shows both point values |
| Top 15 packages | The two package charts on Risk analytics show the top 15. Blue bars are base packages and orange bars are add-ons, and the hover names the type |
| High, medium and low risk | In the app the decisions are shown as High risk (BLOCK), Medium risk (REVIEW) and Low risk (NORMAL). The Executive summary cards are Total subscribers, High risk, Medium risk and Low risk, the Total usage per day chart is removed, and the Subscribers list keeps one score column, Risk % (the total score), without the rule score and model percentile columns. The From and To date pickers show the days that have data in green, and the cards follow the chosen days. The stored values in the data are still BLOCK, REVIEW and NORMAL |
| Three decisions | MONITOR is gone. BLOCK, REVIEW and NORMAL only. A weak signal is NORMAL. The decision table, code, tests and docs were updated, and the app reads old MONITOR rows as NORMAL |
| Where to focus cards | Work on these first (BLOCK or REVIEW with rules Critical or High and the model in the top 5%); Critical risk band count; BLOCK share of all subscribers; share of traffic used by BLOCK and REVIEW subscribers; average GB of a BLOCK subscriber compared with a NORMAL one; the package with the highest share of BLOCK or REVIEW subscribers (at least 30 subscribers) |
| Top 5 packages per day | For each day the five biggest packages by GB are taken, so the top 5 can change from day to day. The rest of that day is "Other". The colour shows the rank and the hover names the package and says whether it is a base package or an add-on or supplementary offer. A dropdown picks all subscribers, BLOCK and REVIEW, or BLOCK only |
| Add-on section | A supplementary offer that is the same product as a base package is not listed twice. The chart still shows a total line per offer, and the hover shows download and upload |
| Package counts | Two cards show the number of base packages and of add-ons or supplementary offers used |
| Subscribers list | The sort order "Low to high" with all decisions failed because subscribers with no rules hit have an empty rules list. This is fixed |
| Reset and Refresh data | Reset also clears the Subscribers page controls. Refresh data shows Refreshing, then Data refreshed |
| Account menu | Reset password (opens the Databricks sign-in page) and Sign out (clears browser settings and shows a signed-out page). It cannot end the Databricks session itself |

### 13.8 Latest changes, run and answers to common questions

**Pipeline and data**
- **Automatic run:** the job `fraudvision-daily` has a file-arrival trigger on `/Volumes/fraud_detection/raw/landing_files/`. When a new day file (`FACT_OCS_DAILY_DATA_USAGE_<yyyymmdd>_masked.parquet`) arrives it runs bronze, silver, gold rules and scoring, model scoring and decisions, and the app shows the result after Refresh data (the app keeps results for 5 minutes).
- **Days loaded:** 25 to 30 Oct (6 days). Processed dates are in `gold.processed_dates`.
- **Total subscribers** is the number of different customers across all days (614,224), so it grows only a little with each extra day. New customers per day: 558,633 on the first day, then 38,271, 6,946, 4,656, 3,123 and 2,595. Usage records and total GB grow with the days (4,291,339 records and 19.1 million GB for 6 days).
- **Re-scoring:** after the rule points changed, notebooks 03 (rules and scoring, with `start_date` and `end_date` to force a range) and 06 (decisions) were run once as a job. Notebooks 04 and 05 do not use the rule points, so they were not needed.

**Rules, scoring and decision**
- **Rule points depend on the category of the hit** (`scoring.points` in `config.yml`): a base package hit counts 30% of the old points, an add-on hit 130%. R1 to R3: 1.5 / 6.5 each, R4: 3 / 13, R5: 3 / 13, R6: 7.5 / 32.5, R7: 12 / 52. R1 to R3 together are capped at 19.5 and the rule score at 100. Reason: high usage on an add-on is the stronger signal, high usage on a base package is mostly normal.
- **Decision from the total score:** total score = 30% rule score + 70% model percentile. BLOCK at 85 or more, REVIEW at 75 up to 85, NORMAL below 75 (`decision` in `config.yml`). The model alone cannot reach 75, and the rules alone cannot reach 75 either (they give at most 30).
- **Base package and add-on** come from the supplementary offer column. On BASE rows (214 offers, name prefix `POP_SO_M`) it is the base package. On ADDON rows (45 offers, prefix `POP_SO_A`) it is an add-on. 35 of the 45 add-ons were found by name in the shared add-ons file; Extra GB, YouTube Addon, Loyalty Data and 7 others are not in that file.
- **Derived attributes** are listed in section 14.12.
- **Upload/download ratio** is worked out from the day's summed upload and download volumes, and left empty when the day's download is under 1 MiB.

**App changes**
- Risk analytics: top 15 packages by BLOCK subscribers and by subscriber count, with base packages (blue) and add-ons (orange) in one list and the type in the hover; a table of the three decisions and a table of total score bands.
- Executive summary: a "Total subscribers" card with Block, Review and Hit a rule; the Usage records and Total usage cards were removed.
- Subscriber window: a Total score card, a total score line in the evidence panel, "Total GB by package" with base package and add-on bars, and faster loading (a pool of 4 database connections and the queries run side by side: about 3.8 seconds before, about 1 second now).
- Words: "Hit a rule" (rule score above 0) and "BLOCK or REVIEW" replace the old word "Flagged".

**Reference files** from SLT-Mobitel are in the project folder `reference/` (`Package_Details_Shared.xlsx`, `ADDONS_shared.csv`). They are not loaded into the pipeline yet.

---

## 14. How it all works: the full logic in plain words

This section explains the complete logic from raw data to the final decision. You do not need to read the other sections to follow it.

### 14.1 The idea in one paragraph

Telecom fraud on data usage looks like a subscriber using far more data than other people on the same package, uploading far more than they download, or using many extra offers at once. We do not know in advance who is cheating, because there are no confirmed fraud cases yet. So the project does two things and then combines them. First, **rules** check seven clear warning signs and give points. Second, a **model** looks for subscribers who behave unusually compared with everyone else. The two are added into one **total score** (30% rules, 70% model), and cut-offs on that score give BLOCK, REVIEW or NORMAL. A BLOCK needs a high score on both sides, and a human always approves it.

### 14.2 Step by step

| Step | What happens | Notebook |
|---|---|---|
| 1. Bronze | Raw OCS parquet files are read as they arrive and stored as they are | 01 |
| 2. Silver | Columns are cleaned (duplicate and empty columns removed, units fixed), then usage is summed into one row per subscriber, date, segment, base package and category (BASE or ADDON) | 02 |
| 3. Gold: thresholds | For each group of similar subscribers, the "too high" limits are calculated | 03 |
| 4. Gold: rules and score | Each subscriber is checked against the seven rules and given points | 03 |
| 5. Features | Behaviour numbers per subscriber are built (average usage, maximum usage, upload ratio and so on) | 03 |
| 6. Model | The Isolation Forest is trained and gives every subscriber an anomaly percentile | 04, 05 |
| 7. Decision | Rule score and model percentile are added into a total score, and its cut-offs give BLOCK, REVIEW or NORMAL | 06 |

Each daily run only processes new files and new dates. Scores are rebuilt over the last 30 days, so the cost stays flat as history grows. Usage is in decimal GB (1 GB = one billion bytes). This reproduces the numbers in the original reports.

### 14.3 Words used in this report

| Word | Meaning |
|---|---|
| Cohort | A group of similar subscribers: same day, same customer segment, same base package and same category (BASE or ADDON). A subscriber is only compared with the people in their own cohort |
| Percentile | The share of the group that is below a value. The 99th percentile (P99) is the value that 99 out of 100 people stay under. Only the top 1% is above it |
| Peer | Another subscriber on the same package |
| Anomaly percentile | The model's score from 0 to 1. 0.9998 means the subscriber is more unusual than 99.98% of all subscribers |
| Band | A name for the risk score: Critical, High, Medium, Low or none |
| Hit a rule | The subscriber hit at least one of the seven rules (rule score above 0). Most of them stay under 30 points and are not high risk |
| BLOCK or REVIEW | The subscriber needs attention under the decision (total score 75 or more). This is the "high risk" group |
| Total score | 30% rule score + 70% model percentile, from 0 to 100. It decides BLOCK, REVIEW or NORMAL |

### 14.4 The seven rules and their percentages

A rule is "hit" when a subscriber is above its limit. Rules 1 to 4 only run for cohorts with at least 1,000 subscribers. Smaller groups would give noisy limits, so they are not scored.

| Rule | What it checks | The limit | Points (hit on a base package / on an add-on) |
|---|---|---|---|
| R1 Daily usage | Total GB in a day | Above the **99th percentile** of the cohort | 1.5 base / 6.5 add-on |
| R2 Download | Download GB in a day | Above the **99th percentile** of the cohort | 1.5 base / 6.5 add-on |
| R3 Upload | Upload GB in a day | Above the **99th percentile** of the cohort | 1.5 base / 6.5 add-on |
| R4 Upload/download ratio | Upload divided by download | Above the **97th percentile**, and upload at least 1 GB | 3 base / 13 add-on |
| R5 Free units | Use of free data | Weekly total above 7 times the daily 95th percentile (Medium) or 7 times the daily 99th (High), or one day above the **99.9th percentile** | 3 base / 13 add-on |
| R6 Peer comparison | Usage against other subscribers on the same package | At least **3 times** the peers' 99th percentile (2 times for add-ons), at least 1 GB, and at least 30 peers | 7.5 base / 32.5 add-on |
| R7 Supplementary offers | How many different extra offers are used in a day | **3 or more** (6 or more for add-ons) | 12 base / 52 add-on |

Why 99% and not a smaller number: a 99th percentile limit flags about 1% of each cohort by design. The original reports suggested 97%, but 99% was chosen to cut the number of false alarms. This is a judgement, and it is not tested against real fraud.

### 14.5 How the risk score is worked out

1. For one subscriber on one day, add the points of every rule that was hit.
2. A hit on a **base package** counts for 30% of the old points and a hit on an **add-on** for 130%, because high usage on an add-on is the stronger fraud signal and high usage on a base package is mostly normal. A rule that was hit on both uses the add-on points.
3. Rules 1, 2 and 3 measure the same behaviour (heavy usage), so together they can give at most **19.5 points**.
4. The score is capped at **100**. A subscriber with only base package hits can reach about 30 at most.
5. Every day is scored on its own. The subscriber keeps the score of their **worst day**. Adding hits across days inflated scores, so this was changed.
6. The score gives a band:

| Risk score | Band |
|---|---|
| 60 or more | Critical |
| 50 to 59 | High |
| 30 to 49 | Medium |
| 10 to 29 | Low |
| below 10 | none |

The risk score is made from the rules only. The model is not part of it.

### 14.6 The model (Isolation Forest)

- **What it does:** it learns what a normal subscriber looks like and gives each subscriber a score for how easy they are to separate from the rest. Subscribers who stand out are given a high anomaly percentile.
- **What it uses:** behaviour numbers only: average, maximum and spread of daily usage, average upload, upload/download ratio, how far usage is from the package median, active days, number of base packages, number of extra offers and whether add-ons are used.
- **What it does not use:** the rule hits and the rule score. This keeps the model independent. If it used the rules, it would only copy them and add nothing.
- **Setup:** 300 trees, a sample of 8,192 subscribers per tree, a fixed random seed (42) so results can be repeated. Packages with fewer than 1,000 subscribers use the overall median instead of their own.
- **Output:** the anomaly percentile, and the one feature that explains the score most (shown as "top driver" in the app).
- **Two cut-offs:** 0.99 or more (the top 1%) is model level 2, 0.95 or more (the top 5%) is model level 1, and below that is level 0.

### 14.7 The decision (rules and model combined)

**The total score.** Each subscriber gets one number from 0 to 100:

total score = 0.3 x rule score + 0.7 x (model percentile x 100)

The rule score is 0 to 100 and the model percentile is 0 to 1, so a rule score of 85 and a model percentile of 1.0 give 0.3 x 85 + 0.7 x 100 = 95.5.

| Total score | Decision |
|---|---|
| 85 or more | **BLOCK** (a recommendation, a person always approves it) |
| 75 or more | **REVIEW** (an analyst should look at it) |
| below 75 | **NORMAL** (nothing needs action) |

The first version used a table of rule level and model level instead, and the first score mix was 50% and 50%. That mix is gone. The old MONITOR decision is gone too: weak signals are NORMAL.

**How the weights and cut-offs were chosen.** There are no confirmed fraud cases, so a weight cannot be proven right. Seven rule weights (20% to 80%) were tested on the real data of the first 3 days (603,850 subscribers). Each was compared with the first decision table:

| Rule weight | Of the top 573 by total score, how many were BLOCK before | Of the top 7,279, how many were BLOCK or REVIEW before |
|---|---|---|
| 20% | 563 | 4,652 |
| 30% | 562 | 4,558 |
| 40% | 562 | 3,916 |
| 50% | 562 | 3,656 |
| 60% to 80% | 562 | 3,656 |

- The strongest cases hardly change with the weights (562 of 573 every time), so the weights mostly decide who sits at the edge of REVIEW.
- Giving the model more weight (70%) reproduces the earlier decisions best, and still lets the rules lift a score by up to 30 points. A rule score of 0 can only reach a total of 70, so a subscriber needs at least a small rule score (more than 0) to reach REVIEW.
- BLOCK was set at 85 and REVIEW at 75 (round numbers chosen by the project owner). Fewer BLOCK subscribers is better for the human approval queue: at 85 there are 128 (118 of them were BLOCK before).
- Cut-offs of 90 and 70 were also tested. They give only 1 BLOCK subscriber with these weights, because the highest rule score in the data is 85, so the highest total score is under 93.
- With the base and add-on points, REVIEW at 75 gives 831 subscribers. Lowering the REVIEW cut-off in `config.yml` makes the queue larger.

**What changed compared with the table**

| | First table | Total score |
|---|---|---|
| BLOCK | 573 | 101 |
| REVIEW | 6,706 | 831 |
| NORMAL | 596,571 (incl. 23,100 old MONITOR) | 602,918 |

- Subscribers with strong rules and a normal model (25 of them) are now NORMAL, because 30 points from the rules cannot reach 75 alone.
- Subscribers whose only signal is the model, and whose rule score is 0, are now NORMAL too. Those with even a small rule score and a very high model percentile still reach REVIEW.
- Both numbers (weights and cut-offs) are in `config.yml` under `decision`, so they can be changed without code. The app has the same numbers in `settings.py`, and a test checks the two are equal.

### 14.8 A worked example

The example below was worked out with the first points (the same for base packages and add-ons), so its rule score would now be different. The method is the same.

Subscriber 94713320334, 27 Oct:

| Rule hit | The subscriber's value | The limit | Points |
|---|---|---|---|
| R1 Daily usage | 457.34 GB | 95.75 GB | 5 |
| R2 Download | 440.36 GB | 80.77 GB | 5 |
| R5 Free units | 41.83 GB | 17.79 GB | 10 |
| R6 Peer comparison | 457.34 GB | 287.59 GB | 25 |
| R7 Supplementary offers | 3 | 3 | 40 |

- The score is 5 + 5 + 10 + 25 + 40 = **85**, so the band is **Critical**.
- The model percentile is 0.9998, which is in the top 1%.
- The total score is 0.3 x 85 + 0.7 x 99.98 = **95.5**, which is above 85, so the decision is **BLOCK**.

Another case: a subscriber with a Critical rule score of 60 but a model percentile of 0.50 has a total score of 0.3 x 60 + 0.7 x 50 = 53, so the decision is **NORMAL**. Both signals are needed for a high total score.

### 14.9 Results on the real data (25 to 30 Oct, 614,224 subscribers)

| Decision | Subscribers | Share |
|---|---|---|
| BLOCK | 184 | 0.03% |
| REVIEW | 1,437 | 0.23% |
| NORMAL | 612,603 | 99.74% |

The first run (25 to 27 Oct, 603,850 subscribers) gave BLOCK 101, REVIEW 831 and NORMAL 602,918. The counts changed after 3 more days were added because the model percentile is a rank among everyone scored in the same run.

**Other results on the 6 days (rules, bands and model)**

| Rule | Days hit (hits) | Subscribers who hit it |
|---|---|---|
| R1 Daily usage | 40,974 | 27,639 |
| R2 Download | 40,712 | 27,778 |
| R3 Upload | 39,505 | 25,846 |
| R4 Upload/download ratio | 28,848 | 17,321 |
| R5 Free units | 77,160 | 25,209 |
| R6 Peer comparison | 5,415 | 4,114 |
| R7 Supplementary offers | 238 | 162 |

| Rule band (rule score) | Subscribers |
|---|---|
| Critical (60 or more) | 117 |
| High (50 to 59) | 136 |
| Medium (30 to 49) | 771 |
| Low (10 to 29) | 12,163 |
| None (below 10) | 601,037 |

- 65,052 subscribers hit at least one rule (rule score above 0). 253 are Critical or High and 1,024 are Medium or higher. The highest rule score is 78.
- Model: raw anomaly score from 0.343 to 0.792 (average 0.393). The top 1% is 6,143 subscribers (raw score about 0.58 or more) and the top 5% is 30,712.
- Of the 184 BLOCK subscribers, 131 are in the model's top 1%. Every BLOCK and REVIEW subscriber has a rule score above 0.
- A model-only case cannot be BLOCK or REVIEW: 549,172 NORMAL subscribers have a rule score of 0, 5,386 of them in the model's top 1%.

### 14.10 How the app helps an analyst judge a case

The app adds a "Fraud evidence" panel to each subscriber. It counts five signals: three or more rules hit, rules fired on every active day, usage far above the package peers (above the 99th percentile and at least 3 times the average, with at least 30 peers), the model's top 1%, and a Critical or High band. Four or more is Strong, two or three is Moderate, and fewer is Weak. It also shows package-wise numbers and add-on usage. See section 13.

### 14.11 What the logic cannot tell you

- **No fraud labels.** The weights (5, 10, 25, 40), the bands (60, 50, 30, 10) and the cut-offs (99%, 97%, top 1%, top 5%) are judgement taken from the reports. They are not checked against confirmed fraud cases, because none exist yet.
- **A high score is a lead, not proof.** A heavy but honest user can score high. A person must check before any action.
- **Percentile limits flag a share by design.** About 1% of every cohort is above its own 99th percentile even if nobody is cheating.
- **Only 6 days of data.** Cohorts are built per day for now. With a longer history they should use rolling cohorts, and the volume floors should be calibrated.
- **The match to the original report is close but not exact.** On 25 Oct this system flagged about 8 to 10% fewer subscribers than the report. The cause is not known yet.
- **Improvement path:** collect confirmed fraud outcomes, use them as labels, and then tune the weights and train a supervised model.

### 14.12 Derived attributes

Derived attributes are values the pipeline works out from the raw OCS rows. The raw data only has bytes, dates and offer codes. Everything below is built from that.

**1. Per day (silver, `daily_usage`)**: one row per subscriber, day, segment, primary offer and category.

| Attribute | How it is worked out |
|---|---|
| `upload_gb`, `download_gb` | Sum of that day's upload bytes and download bytes, in GB |
| `total_gb` | Upload plus download |
| `ul_dl_ratio` | Upload divided by download, on the day's summed volumes. Empty if the day's download is under 1 MiB |
| `zero_dl_pos_ul` | Flag: no download but some upload |
| `supp_offer_count` | Number of different supplementary offers used that day |

**2. Per subscriber (gold, `subscriber_features`)**

| Attribute | How it is worked out |
|---|---|
| `active_days` | Number of days with usage |
| `avg_daily_total_gb`, `max_daily_total_gb`, `std_daily_total_gb` | Average, maximum and spread of daily total GB |
| `avg_daily_upload_gb` | Average daily upload GB |
| `avg_ul_dl_ratio`, `max_ul_dl_ratio` | Average and maximum of the daily ratio |
| `has_zero_dl_pos_ul` | 1 if any day had zero download with upload |
| `n_primary_offers` | Number of different primary offers used |
| `max_supp_offer_count` | Most supplementary offers on any one day |
| `uses_addon` | 1 if any usage was on an add-on |
| `primary_offer`, `customer_segment` | The pair that carries the most volume for the subscriber |

**3. Compared with the same package**: each subscriber's value is divided by the median of their primary offer. Offers with fewer than 1,000 subscribers use the overall median.

| Attribute | How it is worked out |
|---|---|
| `total_rel` | Average daily total divided by the package median |
| `max_total_rel` | Maximum daily total divided by the package median |
| `upload_rel` | Average daily upload divided by the package median |

**4. From the rules**

| Attribute | How it is worked out |
|---|---|
| `r01_hits` to `r07_hits` | Days on which each rule was hit |
| `flagged_days`, `flag_rate` | Days with any rule hit, and that divided by active days |
| `risk_score`, `risk_band`, `n_rules_hit` | The rule score, its band, and the number of rules hit |

**5. From the model and the decision**

| Attribute | How it is worked out |
|---|---|
| `anomaly_score` | The raw Isolation Forest score |
| `anomaly_pct` | Rank of the score from 0 to 1 among all subscribers scored in the same run |
| `top_feature`, `top_feature_z` | The feature that pulled the subscriber out most, and by how many standard deviations |
| `combined_score` | The total score: 30% rule score + 70% model percentile |
| decision, `requires_human_approval` | BLOCK, REVIEW or NORMAL, and whether a person must approve it |

**What the model uses:** only the behaviour attributes from sections 2 and 3 (`features_log`, log-transformed, and `features_plain` in `config.yml`). Rule hits and the rule score are left out on purpose, so the model stays independent of the rules.
