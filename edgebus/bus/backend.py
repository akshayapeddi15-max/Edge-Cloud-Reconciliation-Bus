"""Pick local (SQLite) or AWS (SQS + DynamoDB) storage from BUS_BACKEND."""
import os


def open_backend(db_path):
    if os.environ.get("BUS_BACKEND") == "aws":
        from bus.aws import AwsBroker, AwsStore
        broker = AwsBroker()
        return broker, AwsStore(broker)
    from bus.db import Broker, Store
    return Broker(db_path), Store(db_path)
