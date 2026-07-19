# Code Review Exercise — Daily Revenue Pipeline

## Context
You've just joined a data engineering team. This small pipeline (`config.py`, `extract.py`,
`transform.py`, `validate.py`, `pipeline.py`) extracts orders from MySQL, joins them with a
customers dimension table in Spark, aggregates daily revenue, and writes the result to the
data lake. It "works" — it ran in production for months — but it has accumulated a number of
bad practices.

## Your task
Review all 5 files. For each issue you find, note:
1. **What's wrong** (be specific — which line/function)
2. **Why it's a problem** (what breaks, when, and under what conditions)
3. **How you'd fix it** (concept + rough code sketch is fine)

Aim to find as many issues as you can across these areas — the pipeline has problems touching
most or all of them:

- Credential / secrets management
- SQL query safety and efficiency
- Spark join strategy (skew/size awareness)
- Spark memory usage
- Storage format & write strategy (atomicity, backfills, file sizing)
- Data validation / quality gates
- Observability & logging
- Error handling
- Pipeline parameterization (supporting backfills/date ranges)

## Deliverable
A written list of issues + fixes, or a rewritten version of the files. Take as long as you'd
like — there's no single "correct" fix for every issue, but there are clearly better and worse
approaches for each one.

Good luck!
