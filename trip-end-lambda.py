import json
import base64
import boto3
import logging
from datetime import datetime
from decimal import Decimal

TABLE_NAME = "trip-details"
GLUE_JOB_NAME = "process_completed_trips"
dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(TABLE_NAME)

glue = boto3.client("glue")
logger = logging.getLogger()
logger.setLevel(logging.INFO)

def validate_trip_end(row):
    if len(row) != 9:
        return False
    try:
        datetime.strptime(row[0], "%Y-%m-%d %H:%M:%S")
        float(row[1])
        float(row[2])
        float(row[3])
        float(row[4])
        float(row[5])
        float(row[6])
        float(row[7])
        if not row[8]:
            return False
        return True
    except:
        return False

def lambda_handler(event, context):
    processed = 0
    failed = 0
    glue_triggered = False
    for record in event["Records"]:
        try:
            payload = base64.b64decode(
                record["kinesis"]["data"]
            ).decode("utf-8")
            row = payload.strip().split(",")
            logger.info("Trip End Row: %s", row)
            if not validate_trip_end(row):
                logger.warning("Invalid schema: %s", payload)
                failed += 1
                continue
            trip_id = row[8]
            table.update_item(
                Key={
                    "trip-id": trip_id
                },
                UpdateExpression="""
                SET dropoff_datetime = :d,
                    rate_code = :r,
                    passenger_count = :p,
                    trip_distance = :td,
                    fare_amount = :f,
                    tip_amount = :tip,
                    payment_type = :pay,
                    trip_type = :tt,
                    trip_status = :s
                """,
                ExpressionAttributeValues={
                    ":d": row[0],
                    ":r": Decimal(str(row[1])),
                    ":p": Decimal(str(row[2])),
                    ":td": Decimal(str(row[3])),
                    ":f": Decimal(str(row[4])),
                    ":tip": Decimal(str(row[5])),
                    ":pay": Decimal(str(row[6])),
                    ":tt": Decimal(str(row[7])),
                    ":s": "COMPLETED"
                }
            )
            processed += 1
        except Exception as e:
            logger.error("Processing error: %s", str(e))
            failed += 1
    # Trigger Glue job
    try:
        if processed > 0:
            response = glue.start_job_run(
                JobName=GLUE_JOB_NAME
            )
            logger.info(
                "Glue job triggered: %s",
                response["JobRunId"]
            )
            glue_triggered = True
    except Exception as e:
        logger.error("Glue job trigger failed: %s", str(e))
    logger.info(
        "Batch complete. Success=%s Failed=%s GlueTriggered=%s",
        processed,
        failed,
        glue_triggered
    )
    return {
        "statusCode": 200,
        "processed": processed,
        "failed": failed,
        "glue_triggered": glue_triggered
    }