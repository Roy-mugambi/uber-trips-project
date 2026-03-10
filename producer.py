import boto3
import csv
import os
import json
import logging
import time
from datetime import datetime
REGION = "us-east-1"
START_STREAM = "trip-start-stream"
END_STREAM = "trip-end-stream"
DATA_FOLDER = "Datasets"
FAILED_RECORD_FILE = "failed_records.csv"
TIME_SCALE = 1200
BATCH_SIZE = 50
MAX_RETRIES = 5
kinesis = boto3.client("kinesis", region_name=REGION)
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger()

def parse_datetime(value):
    return datetime.strptime(value, "%Y-%m-%d %H:%M:%S")

def validate_trip_start(row):
    if len(row) != 7:
        return False
    try:
        int(row[1])
        int(row[2])
        int(row[3])
        float(row[6])
        parse_datetime(row[4])
        parse_datetime(row[5])
        return True
    except:
        return False
    
def validate_trip_end(row):
    if len(row) != 9:
        return False
    try:
        parse_datetime(row[0])
        float(row[1])
        float(row[2])
        float(row[3])
        float(row[4])
        float(row[5])
        float(row[6])
        float(row[7])
        return True
    except:
        return False
    
def load_csv(file_path):
    rows = []
    with open(file_path) as f:
        reader = csv.reader(f)
        next(reader)
        for row in reader:
            rows.append(row)
    return rows

def build_event_timeline(start_file, end_file):
    start_rows = load_csv(start_file)
    end_rows = load_csv(end_file)
    end_lookup = {r[8]: r for r in end_rows}
    events = []
    for row in start_rows:
        if not validate_trip_start(row):
            continue
        trip_id = row[0]
        pickup_time = parse_datetime(row[4])
        events.append({
            "time": pickup_time,
            "stream": START_STREAM,
            "row": row
        })
        if trip_id in end_lookup:
            end_row = end_lookup[trip_id]
            if validate_trip_end(end_row):
                drop_time = parse_datetime(end_row[0])
                events.append({
                    "time": drop_time,
                    "stream": END_STREAM,
                    "row": end_row
                })
    events.sort(key=lambda x: x["time"])
    return events

def write_failed(records):
    with open(FAILED_RECORD_FILE, "a", newline="") as f:
        writer = csv.writer(f)
        for r in records:
            writer.writerow([r["Data"].decode()])

def send_batch(records, stream):
    retry_records = records
    for attempt in range(MAX_RETRIES):
        response = kinesis.put_records(
            Records=retry_records,
            StreamName=stream
        )
        failed = response["FailedRecordCount"]
        if failed == 0:
            return []
        logger.warning(f"{failed} failed records retrying")
        temp = []
        for rec, res in zip(retry_records, response["Records"]):
            if "ErrorCode" in res:
                temp.append(rec)
        retry_records = temp
        time.sleep(2 ** attempt)
    return retry_records

def replay_events(events):
    previous_time = None
    batch_map = {
        START_STREAM: [],
        END_STREAM: []
    }
    for event in events:
        event_time = event["time"]
        if previous_time:
            delta = (event_time - previous_time).total_seconds()
            sleep_time = delta / TIME_SCALE
            if sleep_time > 0:
                time.sleep(sleep_time)
        previous_time = event_time
        row = event["row"]
        stream = event["stream"]
        partition_key = row[0] if stream == START_STREAM else row[-1]
        record = {
            "Data": ",".join(row).encode(),
            "PartitionKey": partition_key
        }
        batch_map[stream].append(record)
        if len(batch_map[stream]) >= BATCH_SIZE:
            failed = send_batch(batch_map[stream], stream)
            if failed:
                write_failed(failed)
            batch_map[stream] = []
    for stream in batch_map:
        if batch_map[stream]:
            failed = send_batch(batch_map[stream], stream)
            if failed:
                write_failed(failed)

def main():
    start_file = os.path.join(DATA_FOLDER, "trip_start.csv")
    end_file = os.path.join(DATA_FOLDER, "trip_end.csv")
    logger.info("Building event timeline")
    events = build_event_timeline(start_file, end_file)
    logger.info(f"{len(events)} events loaded")
    replay_events(events)
    logger.info("Streaming complete")
if __name__ == "__main__":
    main()