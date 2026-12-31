import gzip, os, pathlib, sys, datetime, psycopg

TABLES = [
    "lead_activites_raw",
    "custom_activites_raw",
    "close_crm_users_raw",
    "leads_raw",
]
ROOT = pathlib.Path("out")


def today_utc():
    """The day to export.

    The source publishes a snapshot by 12:30 UTC and stamps insert_date in
    UTC, so the day to ask for is the current UTC date, not the local one.
    At 6:30am Pacific the two agree; they would not if this ever ran in the
    evening, which it can when Task Scheduler catches up a missed run.
    """
    return datetime.datetime.now(datetime.timezone.utc).date().isoformat()


def load_env(path=".env"):
    p = pathlib.Path(path)
    if not p.exists():
        return
    for line in p.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        os.environ.setdefault(key.strip(), val.strip().strip('"').strip("'"))


def days_from_args():
    if len(sys.argv) == 1:
        return [today_utc()]
    if len(sys.argv) == 2:
        return [sys.argv[1]]
    start = datetime.date.fromisoformat(sys.argv[1])
    end = datetime.date.fromisoformat(sys.argv[2])
    out = []
    while start <= end:
        out.append(start.isoformat())
        start += datetime.timedelta(days=1)
    return out


def already_exported(path):
    """True only if the file holds at least one row.

    A size check alone is not enough: gzip of an empty result is a valid
    file of roughly twenty bytes, so a day that exported nothing would look
    finished and never be retried. Reading one line decompresses a single
    block, and an OSError here means the file is truncated or corrupt,
    which should also trigger a re-export.
    """
    if not path.exists() or path.stat().st_size == 0:
        return False
    try:
        with gzip.open(path, "rt", encoding="utf-8") as f:
            return f.readline() != ""
    except OSError:
        return False


load_env()
DAYS = days_from_args()
failures = []
exported = 0
skipped = 0

with psycopg.connect(
    host=os.environ["PG_HOST"],
    dbname="dea_analytics_dev",
    user=os.environ["PG_USER"],
    password=os.environ["PG_PASSWORD"],
) as conn:
    for day in DAYS:
        for table in TABLES:
            out = ROOT / table / f"dt={day}" / "part_000.json.gz"

            if already_exported(out):
                print(f"{day}  {table:24} already exported, skipping")
                skipped += 1
                continue

            out.parent.mkdir(parents=True, exist_ok=True)
            tmp = out.with_suffix(".tmp")

            sql = f"""
                SELECT json_build_object('raw_data', raw_data, 'insert_date', insert_date)::text
                FROM raw.{table}
                WHERE insert_date::date = %s
            """

            try:
                written = 0
                with conn.cursor(name=f"export_{table}_{day.replace('-', '')}") as cur:
                    cur.itersize = 1000
                    cur.execute(sql, (day,))
                    with gzip.open(tmp, "wt", encoding="utf-8", newline="\n") as f:
                        for (line,) in cur:
                            f.write(line + "\n")
                            written += 1

                if written == 0:
                    # Every day this source has ever served carries data, so
                    # zero rows means the snapshot is not published yet, not
                    # that the day was quiet. Keep nothing and fail loudly so
                    # the next run retries instead of skipping forever.
                    tmp.unlink(missing_ok=True)
                    print(f"{day}  {table:24} NO ROWS - snapshot not published")
                    failures.append((day, table, "0 rows returned"))
                    continue

                tmp.replace(out)
                exported += 1
                print(f"{day}  {table:24} {written:>7,} rows {out.stat().st_size:>12,} bytes")
            except Exception as exc:
                print(f"{day}  {table:24} FAILED: {exc}")
                failures.append((day, table, str(exc)))
                tmp.unlink(missing_ok=True)

print(f"\ncomplete: {len(DAYS)} day(s) x {len(TABLES)} tables"
      f" - {exported} exported, {skipped} skipped")

if failures:
    print(f"\n{len(failures)} export(s) failed:")
    for day, table, exc in failures:
        print(f"  {day}  {table}  {exc}")
    sys.exit(1)
