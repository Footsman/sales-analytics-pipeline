import pathlib, boto3

BUCKET = "dea-sales-analytics-nth"
REGION = "us-east-2"
PREFIX = "sales_analytics"
ROOT   = pathlib.Path("out")

s3 = boto3.client("s3", region_name=REGION)

resp     = s3.list_objects_v2(Bucket=BUCKET, Prefix=PREFIX)
existing = {o["Key"]: o["Size"] for o in resp.get("Contents", [])}
print(f"credentials OK — {len(existing)} objects already in s3://{BUCKET}/{PREFIX}/")

class Progress:
    def __init__(self, total):
        self.total, self.seen = total, 0
    def __call__(self, n):
        self.seen += n
        print(f"\r  {self.seen/1e6:,.0f} / {self.total/1e6:,.0f} MB", end="")

for path in sorted(ROOT.rglob("*.json.gz")):
    key  = f"{PREFIX}/{path.relative_to(ROOT).as_posix()}"
    size = path.stat().st_size

    if existing.get(key) == size:
        print(f"{key}  already uploaded, skipping")
        continue

    print(f"{path}  ->  s3://{BUCKET}/{key}")
    s3.upload_file(str(path), BUCKET, key, Callback=Progress(size))
    print("  done")