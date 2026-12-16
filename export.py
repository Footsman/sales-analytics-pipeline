import gzip, os, pathlib, psycopg

TABLES = ["lead_activites_raw", "custom_activites_raw", "close_crm_users_raw"]
DAY    = "2026-12-15"
ROOT   = pathlib.Path("out")

with psycopg.connect(
    host=os.environ["PG_HOST"],
    dbname="dea_analytics_dev",
    user=os.environ["PG_USER"],
    password=os.environ["PG_PASSWORD"],
) as conn:
    for table in TABLES:
        sql = f"""
            SELECT json_build_object('raw_data', raw_data, 'insert_date', insert_date)::text
            FROM raw.{table}
            WHERE insert_date::date = %s
        """
        out = ROOT / table / f"dt={DAY}" / "part_000.json.gz"
        out.parent.mkdir(parents=True, exist_ok=True)

        written = 0
        with conn.cursor(name=f"export_{table}") as cur:
            cur.itersize = 1000
            cur.execute(sql, (DAY,))
            with gzip.open(out, "wt", encoding="utf-8", newline="\n") as f:
                for (line,) in cur:
                    f.write(line + "\n")
                    written += 1

        print(f"{table:24} {written:>7,} rows {out.stat().st_size:>14,} bytes")