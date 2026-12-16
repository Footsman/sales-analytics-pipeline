import os, psycopg

with psycopg.connect(
    host=os.environ["PG_HOST"],
    dbname="dea_analytics_dev",
    user=os.environ["PG_USER"],
    password=os.environ["PG_PASSWORD"],
) as conn:
    with conn.cursor() as cur:
        cur.execute("""
            SELECT count(*) FROM raw.lead_activites_raw
            WHERE insert_date::date = (SELECT max(insert_date)::date
                                       FROM raw.lead_activites_raw)
        """)
        print(cur.fetchone()[0])