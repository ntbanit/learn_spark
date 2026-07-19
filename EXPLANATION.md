# Answer Key — Code Review Findings & Fixes

15 issues, mapped to the concepts from your interview prep. Each entry: **what was wrong → why it matters → the fix** (see the fixed files in this folder).

---

### `config.py`

**1. Hardcoded credentials in source code**
Plaintext DB password committed to Git — visible to anyone with repo access, and stays in Git history forever even if later removed.
**Fix:** read from environment variables (injected by CI/CD secrets, Airflow Connections, or a secrets manager). See `config.py`.

---

### `extract.py`

**2. SQL injection via f-string**
`f"... WHERE created_at LIKE '{date}%'"` builds SQL by string interpolation — if `date` ever comes from anywhere less trusted than a hardcoded call, it's an injection vector.
**Fix:** parameterized query (`%s` + `params=[...]` in `pd.read_sql`).

**3. `LIKE 'date%'` on a datetime column**
Can't use a B-tree index efficiently — forces a broader scan than a range filter. This is the exact "40-minute query" problem from Q5 in your prep doc.
**Fix:** `WHERE created_at >= %s AND created_at < %s` — sargable, index-friendly range comparison.

**4. `SELECT *`**
Pulls every column (including ones the pipeline doesn't use, possibly PII) and adds unnecessary I/O.
**Fix:** explicit column list.

**5. Connection not guaranteed to close on error**
`conn.close()` is called after `pd.read_sql` — if that call raises, the connection leaks.
**Fix:** `contextmanager`-based `get_connection()` with `try/finally`.

**6. `extract_orders_for_backfill` pulls the entire table, then filters in pandas**
For a 500M-row table, this reads everything over the network just to discard most of it in memory — the filter should be pushed down to the database, not applied after the fact.
**Fix:** reuse the same indexed range query as `extract_orders`.

**7. No CDC — full customer table re-read every run**
Re-reading the whole `customers` table on every run adds unnecessary load to production MySQL and can't naturally represent deletes.
**Fix (noted, not fully implemented for scope):** stream changes via Debezium/DMS binlog CDC instead of re-querying (see your CDC notes from Q5).

---

### `transform.py`

**8. Inner join silently drops unmatched orders**
`orders.join(customers, ..., "inner")` — if the customer dimension hasn't refreshed yet, any order for a new customer vanishes from the output with **no error, no warning**. This is precisely the "revenue is 15% low" root cause you debugged in Q4.
**Fix:** `LEFT JOIN` + an explicit count/log of unmatched rows so it's visible instead of silent.

**9. No broadcast hint on a small dimension table**
`customers_df` (~5k rows) joined against `orders_df` (~200M rows) without `broadcast()` — Spark shuffles the huge table across the network for no reason.
**Fix:** `orders_df.join(broadcast(customers_df), ...)`.

**10. No AQE configuration**
No adaptive query execution — Spark can't auto-correct a bad join strategy or split a skewed partition at runtime (the "30% discount day" skew scenario from Q1).
**Fix:** enable `spark.sql.adaptive.enabled`, `.skewJoin.enabled`, `.coalescePartitions.enabled`.

**11. `.collect()` used just to count rows**
`row_count = joined.collect(); len(row_count)` pulls the *entire* DataFrame to the driver's memory just to measure its length — a guaranteed OOM risk at scale (this is Q2's OOM scenario, self-inflicted).
**Fix:** `joined.count()` — an action that returns just a number, no data transfer to the driver.

**12. `dropDuplicates()` with no key — dedupes on every column**
Silently different behavior than intended if even one column differs (e.g., a timestamp with different precision) between two "duplicate" rows.
**Fix:** `dropDuplicates(["order_id"])` — dedupe on the actual business key.

**13. `.repartition(1)` forcing a single output file, writing CSV**
One file for a large aggregate is a write bottleneck (all data funnels through one task) and doesn't scale. CSV also has no compression, no columnar pruning, and no schema enforcement — the wrong format for anything analysts will query repeatedly (Q3's format comparison).
**Fix:** `.repartition(4)` (sized to data volume) writing **Parquet under an Iceberg table**.

**14. In-place overwrite of raw files (not atomic)**
`write.mode("overwrite").csv(path)` on a plain path deletes-then-rewrites files directly — a concurrent reader can see a partial/mixed state mid-write (Q3's backfill-inconsistency problem), and the "always overwrite the whole table" version in the original `run_transform` rewrites **every historical day**, not just today's partition — hugely wasteful and dangerous for a daily job.
**Fix:** Iceberg atomic partition overwrite (`replaceWhere` on just that day's partition) — readers always see a consistent snapshot, and only the target day is touched.

---

### `validate.py`

**15. Validation function is a no-op stub**
`# TODO: add real validation later` — the pipeline has no data quality gate at all, meaning any of the failure modes above (dropped rows, nulls, negative revenue) would sail straight to production undetected. This is exactly why "unit tests alone aren't enough" (Q7) — there isn't even a validation gate here, unit or otherwise.
**Fix:** real checks — row count floor, null-rate threshold, negative-value check, schema compatibility check — that **raise** rather than just print, so a failure actually stops the pipeline.

---

### `pipeline.py`

**16. No logging — only `print()`**
No structured logs, no way to correlate log lines across a run, no way to ship this to a monitoring system.
**Fix:** `logging` module with a `run_id` attached to every line (traceability, Q4/Q9's observability theme).

**17. No error handling**
If any step raises, the script crashes with a raw traceback and no context about which date/stage failed, and nothing alerts anyone.
**Fix:** `try/except` around each date's run, explicit `sys.exit(1)` on failure so an orchestrator (Airflow/CI) can detect and alert on it, distinguishing `ValidationError` (bad data) from other crashes.

**18. Hardcoded single date, no backfill support**
`main("2026-07-19")` — can't be re-run for a date range, which is exactly what you need for the "fix Day 1–5 after the holiday" scenario in Q3.
**Fix:** CLI args (`--start-date`, `--end-date`) with a loop that processes each day in order, matching the chronological backfill requirement discussed earlier.

**19. Validation gate never actually called before writing output** *(original `pipeline.py` calls it but ignores the return value / doesn't fail on it)*
Even though `validate_output()` was called, its stub always returned `True` and the pipeline printed "finished" regardless — a gate that can't fail isn't a gate.
**Fix:** `validate_output()` now **raises** `ValidationError` on failure, and `pipeline.py` catches it and exits non-zero — this is what makes it usable as a real CI/CD pre-deploy gate (Q10), not just a decorative function call.

---

## Bonus: how this maps to a CI/CD pre-deploy gate (Q10)

```yaml
# .github/workflows/deploy.yml
jobs:
  validate:
    steps:
      - run: python pipeline.py --start-date 2026-07-18 --end-date 2026-07-18
        env:
          DB_HOST: ${{ secrets.STAGING_DB_HOST }}
          DB_USER: ${{ secrets.STAGING_DB_USER }}
          DB_PASSWORD: ${{ secrets.STAGING_DB_PASSWORD }}
          DB_NAME: staging_salesdb
        # non-zero exit (from validate.py's ValidationError) fails this step,
        # which blocks the deploy job below via `needs: validate`
  deploy:
    needs: validate
    steps:
      - run: ./deploy.sh prod
```

Because `pipeline.py` now exits non-zero on a validation failure instead of printing "finished" regardless, it's usable as an actual CI/CD gate — the exact mechanism from your Q10 answer.

## Scorecard
If you found:
- **12+ issues** — strong senior-level review, ready for this JD.
- **8–11** — solid, but revisit the join/memory/storage-format sections (Q1–Q3 territory).
- **Under 8** — worth re-reading the earlier concepts doc before the real interview; these bugs are deliberately drawn straight from those scenarios.
