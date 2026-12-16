# Sales Analytics Pipeline

A medallion-architecture pipeline on Snowflake that turns raw Close CRM activity JSON into four
daily sales-performance reports. Built as an end-to-end project for Data Engineer Academy.

## The problem

Close CRM data lands in PostgreSQL as raw JSON — 13,032 payload rows per daily snapshot, which
flatten to roughly 168,000 individual activities spanning a 61-day window. The business needs four
reports: inbound and outbound setter performance, closer performance, and objections faced.

Two things make it harder than a flatten-and-aggregate job.

**The source cannot push to Snowflake.** The database user has no role grants and no execute
permission on any `aws_s3` function, so the Postgres-to-S3 hop the brief assumes is unavailable.
Ingestion is therefore client-side: Python reads from Postgres and uploads to S3, and Snowflake
reads from there.

**Two of three source tables arrive malformed.** Their payloads are JSON with every `"` blind-
replaced by `'` — single-quoted strings but lowercase `false` and `null`, so neither valid JSON nor
a valid Python literal. The replacement is lossy: an apostrophe inside a value is indistinguishable
from a closing delimiter, so no parser is provably correct on it. A full recursive-descent parser
was written, then discarded as disproportionate. The data is decoded instead with anchored regex
extraction plus count assertions that fail loudly when a pattern drifts.

## Architecture

    PostgreSQL (raw schema)
      |  export.py    psycopg3 server-side cursor -> gzipped NDJSON
      |  upload.py    boto3 -> S3, same region as Snowflake
      v
    Snowflake
      BRONZE   raw JSON, one row per source payload, envelope normalised at COPY time
      SILVER   flattened, deduplicated, MERGE on MD5 hash change
      GOLD     five business views + four report views
      v
    S3 external stage -> four CSV reports

Change detection is an MD5 hash over the 18 source columns, deliberately excluding the three audit
columns — which is why re-running a merge reports 0 inserted / 0 updated rather than rewriting
every row and looking like working code.

## Layout

    export.py / upload.py / verify.py / check.py   ingestion, Postgres -> S3
    sql/bronze.sql                                 integration, stage, raw tables, COPY INTO
    sql/silver.sql                                 flattening, dictionary decode, merges
    sql/gold.sql                                   business views, four reports, CSV unload
    docs/                                          architecture design, diagrams

## Running it

Create a `.env` with the Postgres and AWS settings (never committed), then:

    python export.py     pull one snapshot from Postgres, gzip to out/
    python verify.py     confirm line counts and JSON shape before upload
    python upload.py     push to S3, skipping files already there
    python check.py      confirm what landed

The SQL is idempotent — every merge is hash-guarded and every view is `CREATE OR REPLACE`, so the
scripts can be re-run end to end without duplicating data.

## State

Bronze, Silver and Gold are built and verified on a single load day. All four reports reconcile
against independently measured counts. Orchestration (Streams and Tasks), the 30-day backfill and
the 7-day production run are still to come.

## Notes on the data

A few findings that shaped the design:

- The activity window is 61 days, not the 30 implied by the source's retention — 30 is how many
  daily *snapshots* are kept, which is a different thing.
- Custom field names are not unique. `Closer` appears under four distinct field ids across eleven
  activity types, so every dictionary join is on id, never on name.
- Snowflake regex is POSIX ERE: no lazy quantifiers. A `(.*?)` pattern silently matched from the
  first id to the last, returning 1 capture instead of 235. Count assertions caught it.
- Strategy calls are attributed to the dial that set them, not to the date they happened. The lag
  between the two has a mode of +2 days, so same-day attribution captured under 8% of the linkage.
