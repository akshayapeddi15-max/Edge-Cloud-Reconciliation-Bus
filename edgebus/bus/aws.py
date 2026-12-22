"""SQS and DynamoDB versions of Broker and Store."""
import json
import time
import uuid
from collections import Counter

import boto3


class AwsBroker:
    def __init__(self):
        self.sqs = boto3.client("sqs")
        url = lambda n: self.sqs.get_queue_url(QueueName=n)["QueueUrl"]
        self.url, self.dlq = url("bus-events"), url("bus-events-dlq")

    def send(self, body):
        self.sqs.send_message(QueueUrl=self.url, MessageBody=json.dumps(body))

    def receive(self, visibility=30):
        res = self.sqs.receive_message(
            QueueUrl=self.url, MaxNumberOfMessages=1, WaitTimeSeconds=1,
            VisibilityTimeout=int(visibility), AttributeNames=["ApproximateReceiveCount"])
        for m in res.get("Messages", []):
            return {"body": json.loads(m["Body"]), "receipt": m["ReceiptHandle"],
                    "receives": int(m["Attributes"]["ApproximateReceiveCount"])}

    def delete(self, msg):
        self.sqs.delete_message(QueueUrl=self.url, ReceiptHandle=msg["receipt"])

    def dead_letter(self, msg, error):
        self.sqs.send_message(QueueUrl=self.dlq, MessageBody=json.dumps(msg["body"]))
        self.delete(msg)

    def depth(self, url=None):
        names = ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"]
        attrs = self.sqs.get_queue_attributes(QueueUrl=url or self.url,
                                              AttributeNames=names)["Attributes"]
        return sum(int(attrs[n]) for n in names)


class AwsStore:
    def __init__(self, broker):
        self.broker = broker
        # the low-level client is thread safe and accepts plain Python values
        self.db = boto3.resource("dynamodb").meta.client

    def _get(self, table, key):
        return self.db.get_item(TableName=table, Key=key, ConsistentRead=True).get("Item")

    def _scan(self, table):
        pages = self.db.get_paginator("scan").paginate(TableName=table)
        return [item for page in pages for item in page["Items"]]

    def _outcome(self, e, status, delayed):
        return {"event_id": e["event_id"], "device_id": e["device_id"],
                "event_type": e["event_type"], "sequence": e["sequence"],
                "status": status, "delayed": int(delayed), "duplicates": 0,
                "body": json.dumps(e), "processed_at": str(time.time())}

    def reject(self, raw, errors):
        self.db.put_item(TableName="bus-rejected", Item={
            "id": str(uuid.uuid4()), "body": raw[:4000], "errors": json.dumps(errors)})

    def apply(self, event, handler, delayed):
        for _ in range(5):  # retry if another worker changed the same record
            seen = {"event_id": event["event_id"]}
            if self._get("bus-outcomes", seen):
                self.db.update_item(TableName="bus-outcomes", Key=seen,
                                    UpdateExpression="ADD duplicates :one",
                                    ExpressionAttributeValues={":one": 1})
                return "DUPLICATE"
            key = {"device_id": event["device_id"], "event_type": event["event_type"]}
            old = self._get("bus-state", key)
            last = int(old["last_seq"]) if old else -1
            status, data = handler(event, last, json.loads(old["data"]) if old else {})
            writes = [{"Put": {"TableName": "bus-outcomes",
                               "Item": self._outcome(event, status, delayed),
                               "ConditionExpression": "attribute_not_exists(event_id)"}}]
            if status == "APPLIED":
                put = {"TableName": "bus-state", "Item": {
                    **key, "last_seq": max(last, event["sequence"]),
                    "data": json.dumps(data), "ver": int(old["ver"]) + 1 if old else 1}}
                if old:
                    put["ConditionExpression"] = "ver = :v"
                    put["ExpressionAttributeValues"] = {":v": old["ver"]}
                else:
                    put["ConditionExpression"] = "attribute_not_exists(device_id)"
                writes.append({"Put": put})
            try:
                self.db.transact_write_items(TransactItems=writes)
                return status
            except self.db.exceptions.TransactionCanceledException:
                time.sleep(0.05)
        raise RuntimeError("write conflict")

    def fail(self, event):
        if not self._get("bus-outcomes", {"event_id": event["event_id"]}):
            self.db.put_item(TableName="bus-outcomes",
                             Item=self._outcome(event, "FAILED", False))

    def outcomes(self):
        rows = sorted(self._scan("bus-outcomes"),
                      key=lambda r: float(r["processed_at"]), reverse=True)
        return [{**r, "sequence": int(r["sequence"]), "delayed": int(r["delayed"]),
                 "duplicates": int(r["duplicates"])} for r in rows]

    def state(self):
        return [{"device_id": r["device_id"], "event_type": r["event_type"],
                 "last_seq": int(r["last_seq"]), "data": r["data"]}
                for r in self._scan("bus-state")]

    def stats(self):
        rows = self.outcomes()
        return {"outcomes": Counter(r["status"] for r in rows),
                "duplicates": sum(r["duplicates"] for r in rows),
                "delayed": sum(r["delayed"] for r in rows),
                "rejected": len(self._scan("bus-rejected")),
                "queued": self.broker.depth(),
                "dead_lettered": self.broker.depth(self.broker.dlq)}
