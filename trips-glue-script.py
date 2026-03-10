import boto3
import json
import uuid
import logging
from decimal import Decimal

TABLE_NAME = "trip-details"
OUTPUT_BUCKET = "roy-learning-glue"
OUTPUT_PREFIX = "Uber-Trips/"
dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(TABLE_NAME)

s3 = boto3.client("s3")
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def scan_table():
    items = []
    response = table.scan()
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        response = table.scan(
            ExclusiveStartKey=response["LastEvaluatedKey"]
        )
        items.extend(response.get("Items", []))
    return items

def process_data(records):
    completed = []
    for r in records:
        # Only process completed trips
        if r.get("trip_status") != "COMPLETED":
            continue
        if "fare_amount" not in r:
            continue
        try:
            fare = float(r["fare_amount"])
        except:
            continue
        completed.append(fare)
    if not completed:
        return None
    result = {
        "total_trips": len(completed),
        "total_revenue": sum(completed),
        "average_fare": sum(completed) / len(completed),
        "max_fare": max(completed),
        "min_fare": min(completed)
    }
    return result

def save_results(data):
    file_name = f"aggregated_results_{uuid.uuid4()}.json"
    key = OUTPUT_PREFIX + file_name
    s3.put_object(
        Bucket=OUTPUT_BUCKET,
        Key=key,
        Body=json.dumps(data, indent=4),
        ContentType="application/json"
    )
    logger.info("Results written to s3://%s/%s", OUTPUT_BUCKET, key)

def main():
    logger.info("Starting Glue aggregation job")
    records = scan_table()
    logger.info("Fetched %s records from DynamoDB", len(records))
    metrics = process_data(records)
    if metrics:
        save_results(metrics)
        logger.info("Aggregation completed successfully")
    else:
        logger.info("No completed trips available for aggregation")
if __name__ == "__main__":
    main()