import csv
import io
import os
from urllib.parse import unquote_plus

import boto3

s3 = boto3.client("s3")

# set PROCESSED_BUCKET in the function's environment variables
PROCESSED_BUCKET = os.environ["PROCESSED_BUCKET"]


def lambda_handler(event, context):
    for record in event["Records"]:
        bucket = record["s3"]["bucket"]["name"]
        # keys come through url-encoded (spaces become +)
        key = unquote_plus(record["s3"]["object"]["key"])

        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
        reader = csv.reader(io.StringIO(body))
        header = next(reader)

        out = io.StringIO()
        writer = csv.writer(out)
        writer.writerow(header)

        kept = dropped = 0
        for row in reader:
            if len(row) == len(header) and all(v.strip() for v in row):
                writer.writerow(row)
                kept += 1
            else:
                dropped += 1

        out_key = key.replace("raw/", "processed/", 1)
        s3.put_object(Bucket=PROCESSED_BUCKET, Key=out_key, Body=out.getvalue())
        print(f"{key}: kept {kept}, dropped {dropped} -> s3://{PROCESSED_BUCKET}/{out_key}")
