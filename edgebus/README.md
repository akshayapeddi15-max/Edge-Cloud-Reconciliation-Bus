# Edge-to-Cloud Event Ingestion & Reconciliation Bus

Simulated edge devices send events to an API on EC2. Events are validated, queued in SQS,
processed by a worker and recorded in DynamoDB. The same code also runs locally on SQLite.

    edge simulator -> API (validate) -> SQS -> worker (route, dedupe, reconcile) -> DynamoDB
                                         +--> dead-letter queue after 5 failed attempts

## Files
| File | Purpose |
|---|---|
| `api.py` | Ingestion API, dashboard and built-in worker |
| `worker.py` | Extra standalone worker, with optional crash injection |
| `simulator.py` | Edge devices: duplicates, reordering, delays, bad payloads, retries |
| `bus/schema.py` | Versioned event contract (1.0 and 2.0) |
| `bus/processor.py` | Routing and processing functions |
| `bus/aws.py`, `bus/db.py` | SQS/DynamoDB and local SQLite storage |
| `bus/backend.py` | Chooses storage from `BUS_BACKEND` |
| `template.yaml` | EC2, SQS, DynamoDB, IAM role and firewall |
| `test_bus.py`, `bench.py`, `aws_bench.py` | Tests and benchmarks |

## Run locally (Python 3.9+, no packages)
    python -m unittest        # tests
    python api.py             # dashboard at http://127.0.0.1:8000
    python simulator.py       # second terminal
    python bench.py           # benchmarks

## Deploy to AWS
You need the AWS CLI configured, and an EC2 key pair in your region.
Replace the values in capitals. Run these from the project folder.

1. Create the resources:

       aws cloudformation deploy --template-file template.yaml --stack-name edgebus --capabilities CAPABILITY_IAM --region REGION --parameter-overrides KeyName=KEY_NAME MyIp=YOUR_IP/32

2. Get the server address:

       aws cloudformation describe-stacks --stack-name edgebus --region REGION --query "Stacks[0].Outputs[0].OutputValue" --output text

3. Wait a few minutes for the server to install boto3, then copy the code from the folder above this one:

       scp -i KEY_NAME.pem -r edgebus ec2-user@EC2_IP:

4. Start the server:

       ssh -i KEY_NAME.pem ec2-user@EC2_IP
       cd edgebus
       export BUS_BACKEND=aws AWS_DEFAULT_REGION=REGION
       python3 api.py --host 0.0.0.0

5. From your own computer, act as the remote edge devices, then open the dashboard:

       python simulator.py --url http://EC2_IP:8000
       http://EC2_IP:8000

## Benchmark on AWS
In a second SSH session on EC2:

    cd edgebus
    export BUS_BACKEND=aws AWS_DEFAULT_REGION=REGION
    python3 aws_bench.py      # results are added to aws_results.txt

Crash recovery: run `python3 worker.py --fail-rate 0.2` in another session (same exports),
send traffic, and check the Failed and Dead-lettered counts. The built-in worker keeps
running, so only part of the traffic sees injected crashes. Stop it before `aws_bench.py`.

## Delete everything afterwards (avoids further charges)
    aws cloudformation delete-stack --stack-name edgebus --region REGION

## Behaviour
| Case | Behaviour |
|---|---|
| Malformed | HTTP 422, saved as rejected |
| Duplicate `event_id` | Counted, not reapplied |
| Out-of-order telemetry/heartbeat | Recorded `STALE`, newer state kept |
| Out-of-order alert | Still counted |
| Older than 60 s | Flagged `delayed` |
| Processing crash | Redelivered; after 5 attempts, dead-letter queue and `FAILED` |

## Limitations
- Each device's `sequence` must only increase; a device reset needs a new device ID.
- The API has no authentication or HTTPS; the firewall limits access to your IP.
- A redelivery after a crash that followed the save is also counted as a duplicate.
- Stats and benchmarks scan whole DynamoDB tables, which suits demo volumes only.
