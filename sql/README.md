# sql/ layout

```
build/    bronze.sql  silver.sql  gold.sql  export.sql
checks/   bronze.sql  silver.sql  gold.sql
```

`build/` files contain DDL and DML only and run top to bottom with nothing
extra. Each one is the body of a Snowflake Task. `checks/` files contain
only SELECTs, and become `TASK_VALIDATE` between the Gold build and the
export.

Run order: bronze → silver → gold → (checks) → export.

## Changes from the previous single-file-per-layer version

Two bugs fixed.

`CREATE OR REPLACE TABLE` on the three Bronze tables and on
`LEAD_ACTIVITIES_PROCESSED` is now `CREATE TABLE IF NOT EXISTS`. As a Task
body the old form dropped and recreated the table before each load,
destroying the merged history. Bronze is the only durable copy of the
source's rolling 60-day window, so the first scheduled run would have lost
everything older than 60 days. Transients and `LEADS_ACTIVITIES_SUMMARY`
remain `CREATE OR REPLACE`: those are derived and meant to be rebuilt.

`SOURCE_DATE_UPDATED` is now declared in the `CLOSE_CRM_USERS_PROCESSED`
DDL rather than added by a later `ALTER TABLE`. The users merge orders on
that column, so the old file could not build from an empty database.

Removed as superseded or scratch: the first dictionary branch
(`CUSTOM_ACTIVITY_TYPES`, `CUSTOM_ACTIVITY_FIELDS` and their extract views,
all dropped in the original file at the point `CUSTOM_ACTIVITIES` replaced
them); two of the three users merges, one of which was byte-identical to
the live one; the pre-dedup transient DDL; the three generations of
`RPT_OUTBOUND_SETTER` and `RPT_INBOUND_SETTER` from the activity-date and
cohort attribution attempts, along with `OUTBOUND_SETTING_DIAL` and
`INBOUND_SETTING_TRIAGE` which only those dead versions used; the
`LEADS_RAW` load with an inline file format and a hardcoded single-day
path; the duplicate `CLOSE_CRM_USERS_RAW` create-and-load; and the
`VALIDATE()` call that Snowflake rejects on a COPY carrying a transform.

One behaviour change: `RPT_OBJECTIONS_FACED` excludes calls whose only
objection is No Show. The field carries 13 labels and the prescribed model
has 12 count columns, so a no-show-only call added 1 to `total_calls` and 0
to every count, understating every percentage. Measured effect: the
denominator falls from 4,836 to 1,594 and `Money%` moves from 19.0% to
57.5%, with all twelve counts unchanged.

Statement order in `silver.sql` is now the dependency order. The live
sequence was previously scattered across 1,400 lines with dead code between
each step.
