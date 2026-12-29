import gzip, os, pathlib, sys, datetime, psycopg

TABLES = [
    "lead_activites_raw",
    "custom_activites_raw",
    "close_crm_users_raw",
    "leads_raw",
]
DEFAULT_DAY = "2026-12-17"
ROOT = pathlib.Path("out")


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
        return [DEFAULT_DAY]
    if len(sys.argv) == 2:
        return [sys.argv[1]]
    start = datetime.date.fromisoformat(sys.argv[1])
    end = datetime.date.fromisoformat(sys.argv[2])
    out = []
    while start <= end:
        out.append(start.isoformat())
        start += datetime.timedelta(days=1)
    return out


load_env()
DAYS = days_from_args()
failures = []

with psycopg.connect(
    host=os.environ["PG_HOST"],
    dbname="dea_analytics_dev",
    user=os.environ["PG_USER"],
    password=os.environ["PG_PASSWORD"],
) as conn:
    for day in DAYS:
        for table in TABLES:
            out = ROOT / table / f"dt={day}" / "part_000.json.gz"

            if out.exists() and out.stat().st_size > 0:
                print(f"{day}  {table:24} already exported, skipping")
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
                tmp.replace(out)
                print(f"{day}  {table:24} {written:>7,} rows {out.stat().st_size:>12,} bytes")
            except Exception as exc:
                print(f"{day}  {table:24} FAILED: {exc}")
                failures.append((day, table, str(exc)))
                tmp.unlink(missing_ok=True)

if failures:
    print(f"\n{len(failures)} export(s) failed:")
    for day, table, exc in failures:
        print(f"  {day}  {table}  {exc}")
    sys.exit(1)

print(f"\ncomplete: {len(DAYS)} day(s) x {len(TABLES)} tables")