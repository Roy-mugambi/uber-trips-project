import json
import base64
import boto3
import logging
from datetime import datetime
from decimal import Decimal
TABLE_NAME = "trip-details"
dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(TABLE_NAME)
logger = logging.getLogger()
logger.setLevel(logging.INFO)

def validate_trip_start(row):
    if len(row) != 5:
        return False
    try:
        datetime.strptime(row[0], "%Y-%m-%d %H:%M:%S")
        int(row[1])
        int(row[2])
        int(row[3])
        if not row[4]:
            return False
        return True
    except:
        return False

def lambda_handler(event, context):
    processed = 0
    failed = 0
    for record in event["Records"]:
        try:
            payload = base64.b64decode(
                record["kinesis"]["data"]
            ).decode("utf-8")
            row = payload.strip().split(",")
            logger.info("Trip Start Row: %s", row)
            if not validate_trip_start(row):
                logger.warning("Invalid schema: %s", payload)
                failed += 1
                continue
            pickup_datetime = row[0]
            pickup_location = int(row[1])
            dropoff_location = int(row[2])
            passenger_count = int(row[3])
            trip_id = row[4]
            table.put_item(
                Item={
                    "trip-id": trip_id,
                    "pickup_datetime": pickup_datetime,
                    "pickup_location": Decimal(str(pickup_location)),
                    "dropoff_location": Decimal(str(dropoff_location)),
                    "passenger_count": Decimal(str(passenger_count)),
                    "trip_status": "STARTED"
                }
            )
            processed += 1
        except Exception as e:
            logger.error("Processing error: %s", str(e))
            failed += 1
    logger.info(
        "Batch complete. Success=%s Failed=%s",
        processed,
        failed
    )
    return {
        "statusCode": 200,
        "processed": processed,
        "failed": failed
    }