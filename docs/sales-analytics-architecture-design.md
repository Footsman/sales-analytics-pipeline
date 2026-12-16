# Sales Analytics Pipeline — Phase 1 architecture design

For SME review. Every design choice traces to a measurement from the source profiling
(`sales-analytics-profiling-method.md`) or to a stated constraint in the brief.

Prepared 2026-12-10. Revised 2026-12-14 after design review of the source grain.

---

## 1. Scope and constraints

| Constraint (brief §5) | How this design satisfies it |
|---|---|
| No Spark, PySpark, Databricks or dbt | All transformation is Snowflake SQL plus one Python UDF |
| Bronze → Silver → Gold medallion | Four layers: Bronze, Silver, Gold, Export |
| Handle schema evolution and nested custom activity structures | Bronze stores the whole payload as `VARIANT` and drops nothing; `LATERAL FLATTEN` imposes no fixed source schema; a key-set check reports new fields as they appear (§6, §11) |
| Deduplicate — every daily batch contains full history | `MERGE INTO` on `MD5_HASH`. Measured duplication: 25:1 on activities, **417:1 on users** |
| Run daily for 7 consecutive days | Snowflake Streams + Tasks, no external orchestrator |
| Purge processed files from stages with dynamic date patterns | `REMOVE @stage/<table>/dt=YYYY-MM-DD/` after the Bronze load is confirmed (§4) |

**Target model is prescribed.** `Snowflake_Complete_Data_Model.pdf` fixes table names and columns at
every layer. This document specifies the *mechanism* that populates them and the *relationships*
between them — the two things the PDF does not provide. One addition to the model is proposed in
§5.1 and flagged for approval.

---

## 2. Architecture overview

```
PostgreSQL (RDS)
      │  aws_s3.query_export_to_s3()      ← only non-Snowflake component; a plain dump
      ▼
S3 landing  s3://<bucket>/sales_analytics/<table>/dt=YYYY-MM-DD/
      │  External Stage + JSON file format
      ▼
BRONZE   3 tables · JSON_OBJECT VARIANT, INSERT_DATE · per-table COPY, then REMOVE
      │  Streams
      ▼
SILVER   3 transient staging tables → flatten · repair · dedup · hash · MERGE
      │
      ▼
GOLD     5 views — one per funnel stage
      │
      ▼
EXPORT   4 reports → COPY INTO @stage/dea_*_report/
```

Daily flatten volume: 189,808 activity rows, 190,835 user records, 264 dictionary records —
roughly 380k rows a day. One XS warehouse runs everything; this is not a sizing problem, and a
single warehouse keeps credit accounting simple for a 7-day run.

---

## 3. Stage 0 — PostgreSQL → S3

`aws_s3.query_export_to_s3()`, already installed on `dea_analytics_dev`. **The export performs no
transformation.** One statement shape for all three tables:

```sql
SELECT raw_data, insert_date FROM raw.<table>
```

One file per source table per day:

```
s3://<bucket>/sales_analytics/lead_activites_raw/dt=2026-12-14/part_000.json
s3://<bucket>/sales_analytics/custom_activites_raw/dt=2026-12-14/part_000.json
s3://<bucket>/sales_analytics/close_crm_users_raw/dt=2026-12-14/part_000.json
```

Shape normalisation happens in Bronze (§4), not here. An earlier draft of this design normalised
the three envelopes during the export; that was changed at review because it placed transformation
logic outside Snowflake — outside the task DAG, outside anything monitored, and outside the layer
we can replay. See §11.

### Source retention is 30 days, and it rolls

Measured twice:

| Observed on | Load window | Days |
|---|---|---|
| 2026-12-09 | 2026-11-09 → 2026-12-08 | 30 |
| 2026-12-14 | 2026-11-15 → 2026-12-14 | 30 |

The window slid forward by six days while the day count stayed at 30. PostgreSQL is **dropping old
loads, not accumulating them.**

**Consequence: nothing older than 30 days can ever be re-exported.** Bronze is not merely the
convenient replay path — it is the only durable history this pipeline will have. This raises the
cost of any Bronze design that discards information, and it is the main reason envelope
normalisation moved out of the export.

**Confirm with the SME:** is 30-day retention intentional and fixed, or an artefact of the
practice environment?

**Dependency:** AWS credentials and bucket access, pending SME approval. Until then this stage is
specified but not built.

---

## 4. Stage 1 — Bronze

External stage over the S3 prefix, `TYPE = JSON` file format.

```
CUSTOM_ACTIVITIES_RAW    JSON_OBJECT VARIANT, INSERT_DATE TIMESTAMP_NTZ
LEAD_ACTIVITIES_RAW      JSON_OBJECT VARIANT, INSERT_DATE TIMESTAMP_NTZ
CLOSE_CRM_USERS_RAW      JSON_OBJECT VARIANT, INSERT_DATE TIMESTAMP_NTZ
```

### The three source tables do not agree on shape

| Source table | `raw_data` contains |
|---|---|
| `lead_activites_raw` | `{"data": [ …activities… ]}` — clean `jsonb`, the payload directly |
| `custom_activites_raw` | `{"INSERT_DATE": …, "JSON_OBJECT": "…"}` — already carries the Bronze envelope |
| `close_crm_users_raw` | same — already wrapped |

Two of the three have been through an export cycle before and already carry the envelope. Bronze
resolves this with a per-table `SELECT` in the `COPY INTO`. The difference between the two patterns
is one path segment:

```sql
-- lead activities
JSON_OBJECT = $1:raw_data               INSERT_DATE = $1:insert_date

-- custom activities and users
JSON_OBJECT = $1:raw_data:JSON_OBJECT   INSERT_DATE = $1:insert_date
```

### `INSERT_DATE` always comes from the Postgres column

This rule exists because the alternative is a silent correctness bug. `close_crm_users_raw` carries
an *inner* `INSERT_DATE` of 2026-07-16 while the row's own `insert_date` column reads December —
capture time versus load time. Taking Bronze's `INSERT_DATE` from the inner envelope for two tables
and from the column for the third would give three Bronze tables whose `INSERT_DATE` means
different things, and every cross-table comparison and every Stream gate would be quietly wrong.

The inner value is not lost; it stays inside `JSON_OBJECT` for anyone who needs capture time.

### Purge is a separate step

`COPY INTO` runs **without** `PURGE`. A `REMOVE @stage/<table>/dt=YYYY-MM-DD/` follows once the
Bronze row count for that batch is confirmed. Same end state, but no window in which the stage
files are gone and the load did not land.

Purging is not optional housekeeping: Snowflake remembers loaded files for 64 days and skips them,
so a file left in the stage past that window can be loaded a second time and duplicate Bronze rows.

Bronze performs **no other transformation** — it is the replayable record of what arrived, and
per §3 it is the only such record that exists.

---

## 5. Stage 2 — Silver

Three branches run in parallel off Bronze Streams, then converge. All three now follow the same
shape: *transient staging → flatten or repair → dedup → `MERGE`*.

### 5.1 Users branch

`CLOSE_CRM_USERS_RAW` → `CLOSE_CRM_USERS_TRANSIENT` → extraction UDF → `CLOSE_CRM_USERS_PROCESSED`

**`CLOSE_CRM_USERS_TRANSIENT` is not in the prescribed data model. It is proposed here, and
flagged for approval.** The model gives transient staging to the activities and dictionary branches
but not to users. Measurement shows that omission does not hold up:

| Measured on the 2026-12-14 load day | Value |
|---|---|
| Bronze rows | ~675 |
| Payload shape | `{'data': [ {user}, {user}, … ]}` — an array, 86 to 457 users per row |
| Payload size | 41,527 to 206,438 characters |
| Flattened user records | **190,835** |
| **Distinct `user_id`** | **457** |
| Intra-day duplication | **417:1** |

The users branch is one-to-many exactly like the other two, and its flatten volume (190,835) is the
same order as lead activities (189,808) — not the "19,755 small rows" an earlier draft assumed.

The 417:1 ratio also changes how the `MERGE` should work. Deduplicate **inside the transient
table**, not at merge time:

```sql
QUALIFY ROW_NUMBER() OVER (PARTITION BY USER_ID ORDER BY DATE_UPDATED DESC) = 1
```

That turns a 190,835-row merge against a 457-row target into a 457-row merge. Extract `id`,
`first_name`, `last_name`, `email`, `date_created`, `date_updated`. `MERGE` on `USER_ID`.

### 5.2 Dictionary branch

`CUSTOM_ACTIVITIES_RAW` → `CUSTOM_ACTIVITIES_TRANSIENT` → extraction UDF → `CUSTOM_ACTIVITIES`

One Bronze row per load day, holding all 264 definitions in a single 114,171-character payload.
Produces the id → name map that makes every downstream column readable:

| Target column | Holds |
|---|---|
| `CUSTOM_ACTIVITY_ID` / `CUSTOM_ACTIVITY_NAME` | the 29 activity definitions |
| `CUSTOM_ACTIVITY_OUTCOME_ID` / `CUSTOM_ACTIVITY_OUTCOME_NAME` | the 235 **field** definitions |

Note what those columns actually mean: `OUTCOME` here is the *field*, not the outcome value. The
dictionary contains no `choices` key — outcome vocabularies come from the activity data itself.

`MERGE` on activity id + field id.

### 5.3 Activities branch

`LEAD_ACTIVITIES_RAW` → `LEAD_ACTIVITIES_PROCESSED_TRANSIENT` → `LATERAL FLATTEN` →
`LEAD_ACTIVITIES_PROCESSED`

```sql
FROM LEAD_ACTIVITIES_PROCESSED_TRANSIENT t,
     LATERAL FLATTEN(input => t.JSON_OBJECT:data) f
```

189,808 activity rows per load day. Two side tables branch off:

- `LEAD_ACTIVITIES_EMAIL` — rows where `_type = 'Email'`
- `CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS` — the `custom.*` keys preserved as `WRAPPED_ACTIVITIES`

### 5.4 The summary table

`LEADS_ACTIVITIES_SUMMARY` = `LEAD_ACTIVITIES_PROCESSED` × `CUSTOM_ACTIVITIES` ×
`CLOSE_CRM_USERS_PROCESSED`

**This is the single table the entire Gold layer reads from.** It is where `custom.cf_dhJR4N7…`
becomes "Strategy Call Outcome" and `user_bC0YC1M3…` becomes a person's name.

Three joins that are easy to get wrong:

- **Join the dictionary on field id, never on field name.** Names are not unique — `Closer` has
  four ids, `Notes` five.
- **Names must come from `CLOSE_CRM_USERS_PROCESSED`.** The activity's own `user_name` /
  `created_by_name` fields are hashed (`user_b4fd400b04a6bba41e29235574ef40f0`).
- **Name resolution needs a fallback chain.** Some user records carry `first_name: null` and
  `last_name: null` while others carry real names. Use
  `COALESCE(NULLIF(TRIM(first || ' ' || last), ''), email, user_id)` so a null-named user resolves
  to something a report reader can act on rather than a blank.

---

## 6. Deduplication and the `MD5_HASH`

### What we measured

Across 10 leads over 30 daily loads:

| Change type | Fields |
|---|---|
| **Key drift** (field appears/disappears) | `opt_out_language_appended` only — 151 activities |
| **Value drift** | `date_updated` (62), `status` (25), `date_sent` (24), `activity_at` (24), `outcome_*` (20 each), `updated_by` / `updated_by_name` (18), `message_ids` / `envelope` (14), `cost` (10), `Setter` (3), `attendees` (2), `Pipeline Stage` (1) |

### The decision

**Hash the 21 target columns of `LEAD_ACTIVITIES_PROCESSED`** — not `DATE_UPDATED` alone, and not
the full payload.

| Strategy | Outcome |
|---|---|
| Full payload | Churns on the SMS opt-out flag — 151 pointless updates per lead |
| `DATE_UPDATED` only | **Misses** `activity_at`, `status`, `updated_by`, `attendees` |
| **21 target columns** | Catches every in-scope change, ignores the noise |

### Why a fixed column list does not conflict with schema evolution

This was challenged at review, correctly, since the brief requires handling schema evolution and a
named column list cannot see a field that did not exist when it was written.

The resolution is that **the hash is about detection, not retention.** Bronze stores the whole
payload as `VARIANT` and drops nothing, and `LATERAL FLATTEN` imposes no fixed source schema — so a
new source field is already captured and already survives. When the target model later gains a
column, it is backfilled from Bronze. Switching to a payload-minus-exclusions hash would make
`UPDATE_DATE` move when a new field appeared, but the field would still have no column to land in;
it buys a signal, not data.

The signal is better supplied directly, by comparing today's key set against the previous load:

```sql
SELECT DISTINCT kv.key
FROM LEAD_ACTIVITIES_RAW r,
     LATERAL FLATTEN(input => r.JSON_OBJECT:data) f,
     LATERAL FLATTEN(input => f.value) kv
WHERE r.INSERT_DATE::date = CURRENT_DATE
```

Any difference raises a **non-failing alert** (§10a). That names the new field, which the hash
never would.

### Merge pattern

```sql
MERGE INTO LEAD_ACTIVITIES_PROCESSED t
USING staged s ON t.ACTIVITY_ID = s.ACTIVITY_ID
WHEN MATCHED AND t.MD5_HASH <> s.MD5_HASH
  THEN UPDATE SET …, t.UPDATE_DATE = CURRENT_TIMESTAMP()
WHEN NOT MATCHED
  THEN INSERT (…, INSERT_DATE) VALUES (…, CURRENT_TIMESTAMP());
```

`INSERT_DATE` is set once; `UPDATE_DATE` moves only on a real change. That gives the auditability
brief §4.1 asks for, and makes "what actually changed last night" answerable.

There is deliberately **no `WHEN NOT MATCHED BY SOURCE`**. Because every batch is full history, an
activity disappearing from the feed *is* detectable — so not acting on it is a choice, not an
oversight. A disappeared activity keeps its last known state rather than vanishing from history.

Deduplication within a batch keeps the latest by `activity_at`, with `date_updated` breaking ties —
`activity_at` itself drifts on a small number of activities, so it is not unique on its own.
`LEADS_ACTIVITIES_SUMMARY` additionally hashes its custom-field columns, because `Setter` and
`Pipeline Stage` drift.

---

## 7. The repair UDF

Two source tables hold stringified JSON that no parser accepts: the single quote serves as both
string delimiter and literal apostrophe, with no escaping.

```
'name': 'Prospect's Name'
'description': 'If [Call Outcome] is any of 'Reschedule,' or 'No Show'or ' Cancellation' then …'
```

Measured: 0 double quotes, 10,207 single quotes in one payload; in-word apostrophes on 30 of 30
dictionary rows and 19,695 of 19,755 user rows.

### Approaches ruled out

| Approach | Why it fails |
|---|---|
| `REPLACE(payload, '''', '"')` | Content apostrophes become delimiters; corrupts ~100% of rows |
| Regex substitution | Whether a `'` is structural depends on parse state; regex has no state |
| `ast.literal_eval` | `'Prospect's Name'` is not valid Python either |

### The approach taken: extract, don't parse

The pipeline does not need these objects — it needs specific fields:

| Table | Records per payload | Fields required |
|---|---|---|
| `custom_activites_raw` | 264 | activity id → name (29), field id → name (235) |
| `close_crm_users_raw` | up to 457 | `id`, `first_name`, `last_name`, `email`, `date_created`, `date_updated` |

Keys sit in **alphabetical order** inside each object — verified in the live payloads of both
tables — so `id` and the field next to it are separated by exactly one predictable key. That
regularity makes targeted regex extraction reliable without any parsing.

### Why a UDF rather than SQL regex

This is the part worth leading with, because SQL can do regex and the question will be asked.

Each payload is a **single string holding hundreds of records**: 264 for the dictionary, up to 457
for users. SQL can only attack that with two independent `REGEXP_SUBSTR_ALL` scans — one returning
every id, one returning every name — which are then paired by array position. Nothing binds an id
to its own name except the assumption that both arrays came back the same length. One malformed
record shifts every pair after it, silently, and both arrays still look well-formed.

A UDF iterates record by record, so an id and its name are captured in the same step and stay
bound. A malformed record yields one null, neighbours are unaffected, and nulls are countable —
which is what makes the §10a dictionary check possible at all.

This also satisfies brief §4.1's "custom UDF to repair malformed strings", but that is the
footnote, not the argument.

The users payload has the inner shape `{'data': [ … ]}` — the same envelope as lead activities,
stringified. The UDF returns an array of extracted records, flattened in the transient table.

No quarantine table and no parse-coverage metric: there is nothing to quarantine when we never
attempt a full parse. `lead_activites_raw` and `leads_raw` are clean JSON and need no repair.

---

## 8. Stage 3 — Gold

Five views, each one funnel stage, all reading `LEADS_ACTIVITIES_SUMMARY`.

| View | Selects | Key columns |
|---|---|---|
| `OUTBOUND_PROSPECT_DIALS` | `1) Prospecting Activity` | outcome, setter, dial date |
| `OUTBOUND_STRATEGIES_BOOKED` | those with outcome `2. Strategy Call Scheduled` | setter, prospect call date, SC booked |
| `INBOUND_STRATEGIES_BOOKED` | `3) Triage Call` with outcome `1. Strategy Call Scheduled` | setter, triage outcome, triage date |
| `ALL_STRATEGIES_DETAILS` | `5)` + `6)` | outcome, offer presented, closer, setter |
| `SALES_DETAILS` | `7)` + `8)` | contract value, cash collected, closer, setter |

⚠️ **Match on activity type id, never on name.** `16) CSM Prospecting Activity` and
`17) CSM Strategy Call Activity` contain the words "Prospecting" and "Strategy Call"; a substring
match pulls customer-success work into the sales funnel.

**Views rather than tables, because Gold is read once per day** — by the export step, and by
nothing else. A materialised table whose only reader runs once a day is a cache with a refresh
problem attached: it needs its own `MERGE`, its own place in the task ordering, and it can go
stale. At 380k rows a day the recomputation is free. The decision flips if BI tools start querying
Gold directly, or if volume rises by an order of magnitude; Dynamic Tables would be the route then.

Attended / not-attended classification, the inbound/outbound split and the sale definition are
specified in `sales-analytics-funnel-logic.md` and implemented here.

---

## 9. Stage 4 — Export

Each report aggregates Gold views to its grain and unloads to its prescribed path.

| Report | Grain | Primary view | Also joins |
|---|---|---|---|
| Inbound Setter | daily | `INBOUND_STRATEGIES_BOOKED` | `ALL_STRATEGIES_DETAILS`, `SALES_DETAILS` |
| Outbound Setter | daily | `OUTBOUND_PROSPECT_DIALS` | `OUTBOUND_STRATEGIES_BOOKED`, `ALL_STRATEGIES_DETAILS`, `SALES_DETAILS` |
| Closer | **monthly** | `ALL_STRATEGIES_DETAILS` | `SALES_DETAILS` |
| Objections Faced | daily | `ALL_STRATEGIES_DETAILS` | — |

`COPY INTO @stage/dea_setter_report/inbound/` and the three other prescribed paths. Export column
names match the data model exactly, **including its typos** (`avg_vaue`,
`Wsn't Lkng Fr Wht We Offrd%`) — a reviewer diffing against a reference should see no differences.

Objections are extracted with `LATERAL FLATTEN`, not a string split: the value is a JSON array
(`["Partner"]`), so one call can carry several objections and the percentage columns will not sum
to 100%.

---

## 10. Stage 5 — Orchestration

**Snowflake Streams and Tasks.** No Airflow, no external scheduler — which also keeps the design
clearly inside the no-Spark/no-dbt constraint.

```
TASK_ROOT_INGEST          daily — COPY INTO the 3 Bronze tables, then REMOVE the day's prefix
   ├── TASK_SILVER_USERS        WHEN SYSTEM$STREAM_HAS_DATA('STREAM_USERS_RAW')
   ├── TASK_SILVER_DICTIONARY   WHEN SYSTEM$STREAM_HAS_DATA('STREAM_CUSTOM_RAW')
   └── TASK_SILVER_ACTIVITIES   WHEN SYSTEM$STREAM_HAS_DATA('STREAM_ACTIVITIES_RAW')
          └── TASK_SILVER_SUMMARY        (after all three)
                 └── TASK_VALIDATE       (§10a — fails the run before anything is exported)
                        └── TASK_EXPORT_REPORTS (4 unloads)
```

A Stream on each Bronze table gives the task DAG a natural gate: `SYSTEM$STREAM_HAS_DATA` returning
`FALSE` means nothing landed, so the task skips and costs nothing.

**What Streams are and are not doing here.** They are not performing change detection — the
hash-based `MERGE` does that. They provide dependency gating, so the DAG wiring is Snowflake's
problem rather than ours. The honest trade is staleness: a Stream not consumed inside the source
table's retention window becomes unreadable and must be recreated. That is irrelevant over a 7-day
run, and the recovery is to re-run the Silver `MERGE` against all of Bronze — the `MERGE` is
hash-keyed and therefore idempotent, so reprocessing everything is safe, just slower.

### Scheduling — the brief answers the timezone question

`insert_date` is `timestamp without time zone` with no recorded zone, and loads land at ~11:01.
The brief states data lands by **07:30 EST**. Only one reading is consistent with that:

| If `insert_date` is | 11:01 becomes | Against the brief's 07:30 EST |
|---|---|---|
| EST | 11:01 EST | **after** — contradicts the brief |
| UTC | 06:01 EST | before — consistent |

So `insert_date` is UTC, and `TASK_ROOT_INGEST` runs after **12:30 UTC**. This is a deduction from
the brief's own SLA, not a buffer against an unresolved question.

---

## 10a. Data quality checks

A 7-day unattended run with no assertions can be silently wrong for 7 days, and two mechanisms in
this design have silent-failure modes: targeted extraction (§7) depends on observed key ordering,
and a fixed hash column list (§6) cannot see new fields.

The governing principle is that each check **compares the pipeline against itself, not against
business expectations.** Lead volume varies legitimately — a quiet day is not a defect — so no
check is keyed to a day-over-day count.

| Check | Fails the run when |
|---|---|
| **Flatten conservation** — Bronze array element count = Silver row count for the batch | `FLATTEN` dropped or duplicated rows |
| **`ACTIVITY_ID` null count = 0** | the flatten broke |
| **Unmatched `user_id` count = 0** — activities referencing a user absent from `CLOSE_CRM_USERS_PROCESSED` | users extraction broke, or a new user is missing from the feed |
| **Unresolved custom field ids = 0** — a field id in activity data with no dictionary entry | extraction broke; this is the check that catches the alphabetical-ordering assumption failing |
| **Report rows > 0 whenever its primary Gold view has rows** | a join or filter in the export broke. Zero rows is correct when Gold is empty; zero rows against 50 strategy calls is a bug |

Plus two **non-failing alerts**, which report rather than halt:

- The activity-type or field-id set changed from the previous load — this is the schema-evolution
  signal from §6, and where a legitimately new activity type arrives as news rather than an outage.
- Dictionary record count changed. A hard `= 29` and `= 235` would fight schema evolution; a *drop
  to zero or near-zero* is a hard failure, any other change is an alert.

---

## 11. Design decisions and rationale

| Decision | Alternative | Why |
|---|---|---|
| Normalise the envelope in Bronze, per-table `COPY` | Normalise during the Postgres export | Keeps every transformation inside Snowflake, in the DAG, replayable. Costs one path segment of difference. Revised at review — see note below |
| `INSERT_DATE` from the Postgres column, all three tables | Inner envelope value where present | The inner value is capture time, the column is load time; mixing them makes Bronze tables non-comparable |
| `REMOVE` after load confirms | `COPY INTO … PURGE = TRUE` | Same end state, no window where files are gone and the load didn't land |
| Transient staging on all three branches | Follow the model exactly (none for users) | Users is one-to-many at 190,835 rows/day; the model's omission does not survive measurement |
| Dedup inside the users transient | Dedup at merge time | 417:1 intra-day duplication — turns a 190,835-row merge into a 457-row merge |
| Hash 21 target columns | Payload minus an exclusion list | The hash is detection; Bronze is retention. A key-set alert names the new field, which a hash cannot |
| Python UDF for extraction | SQL `REGEXP_SUBSTR_ALL` | Hundreds of records per string; positional zipping misaligns silently on one bad record |
| Streams + Tasks | Timestamp watermark | Same data, dependency wiring handled natively; staleness recovery is a full idempotent re-merge |
| Gold as views | Materialised tables | Read once per day. A table with one daily reader is a cache with a refresh problem |
| One XS warehouse | Warehouse per layer | 380k rows/day. Production would split ingest from transform; here it buys nothing |
| `VARIANT` in Bronze | `STRING` | Native access for the one clean table; malformed strings nest fine |
| Match data model names exactly | Our own naming | Zero cost, trivial review |

**Note on the envelope decision.** The original design normalised at export to keep Bronze free of
per-table special cases. It was reversed at review on two grounds: transformation outside Snowflake
is outside the DAG and outside replay, and — decisively — the export-side version would have taken
`INSERT_DATE` from the inner envelope for two tables and from the column for the third, shipping
three Bronze tables whose timestamps meant different things.

---

## 12. Dependencies and known limitations

**Dependencies**

- AWS credentials and S3 bucket for the export stage (pending SME approval)
- Snowflake account with Python UDF support enabled
- Approval for `CLOSE_CRM_USERS_TRANSIENT`, the one addition to the prescribed model (§5.1)

**Known limitations, accepted deliberately**

| Limitation | Rationale |
|---|---|
| Source retains 30 days and the window rolls | Verified twice (§3). Bronze is the only durable history; a pipeline outage longer than 30 days loses data permanently. Raised for SME confirmation |
| Lead merges not resolved (`raw.lead_merges` exists) | Out of scope; `lead_id` instability recorded as a risk |
| Backend sales, deposits, refunds excluded from revenue | Expansion is CSM's motion, not the closer's — see funnel logic §6 |
| `leads_raw` not ingested | Verified: nothing in the four reports' columns requires it |
| Deleted activities are not removed from Silver | Deliberate — see §6. Every batch is full history, so a disappearance is detectable; keeping last-known state is the choice |
| Inbound Setter Report will be near-empty | 19 triage activities vs 1,261 prospecting — a property of the data, not a defect |

**Flag at review:** the inbound funnel is ~1.5% of outbound volume. Most likely the triage step was
retired and inbound leads now enter through `1) Prospecting Activity`, because the activity type
records who dialled rather than where the lead came from. The report is built as specified; its low
numbers should not be read as a pipeline fault.
