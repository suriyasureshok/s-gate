Your Databricks Lakeflow Job worked—INR Volume: 750 is live! Here is the complete SOLID-modular AWS serverless migration blueprint first, followed immediately by why the right-hand dashboard widget says "No data."

Part 1: Complete AWS Serverless Migration Blueprint (SOLID-Modularized)

Because you are refactoring into clean modules following SOLID principles (Single Responsibility, Dependency Inversion via interfaces/protocols), migrating from Docker to AWS Free Tier (ap-south-1 Mumbai) becomes a clean adapter swap—your core business logic does not change at all.

1. What Moves to AWS (And What Stays Put)

• Moves to AWS (ap-south-1 Mumbai):
	1. AWS Lambda #1 (sgate-api): Runs your FastAPI app (POST /v1/settle, /ops/*, /dashboard) via the Mangum ASGI adapter, exposed publicly via a Lambda Function URL (zero API Gateway cost).
	2. Amazon SQS (sgate-settlement-queue + sgate-settlement-dlq): Replaces your 24/7 polling loop. Configure SQS's native Redrive Policy (maxReceiveCount = 3) so failed partner bank calls automatically retry with backoff and route to sgate-settlement-dlq.
	3. AWS Lambda #2 (sgate-worker): Triggered automatically by SQS event batches (batch_size = 5). Scales to zero when idle and wakes up in milliseconds when a settlement arrives.
	4. Amazon S3 (sgate-audit-archive): Stores immutable JSON audit logs of settled and failed events for compliance.
• Stays Put (Already Cloud-Hosted):
	• Neon PostgreSQL (ACID ledger + outbox audit)
	• Upstash Redis (idempotency fast-gate + circuit breaker)
	• Databricks Free Edition (OLAP Medallion Lakehouse)

2. SOLID Module Structure (Clean Separation)

Organize app/ so your Domain & Use-Case Services depend on abstract interfaces (Protocols), while Infrastructure Adapters handle Neon, Upstash, SQS, and S3:

```
app/
├── domain/
│   ├── models.py               # Pydantic schemas, Decimal money rules, TriageReport
│   └── interfaces.py           # Protocols: LedgerRepo, CacheStore, EventPublisher, BankClient
├── services/
│   ├── settlement_service.py   # Orchestrates idempotency check + ACID commit + event publish
│   ├── worker_service.py       # Processes settlement + circuit breaker + retry/DLQ logic
│   └── triage_service.py       # PII masking + Gemini structured root-cause analysis
├── adapters/
│   ├── neon_repo.py            # asyncpg implementation of LedgerRepo
│   ├── upstash_cache.py        # redis.asyncio implementation of CacheStore
│   ├── sqs_publisher.py        # boto3 SQS implementation of EventPublisher
│   ├── s3_archiver.py          # boto3 S3 audit log writer
│   └── partner_bank_http.py    # httpx implementation of BankClient
├── core_utils.py               # Pure CPU functions (mask_pii, JSON logger) -> Rust/PyO3 ready (Do not do now)
├── lambda_api.py               # FastAPI routes + Mangum(app) handler for API Lambda
└── lambda_worker.py            # SQS event batch handler for Worker Lambda
```

3. Exact Step-by-Step AWS Migration Checklist

1. Create AWS Resources (ap-south-1 Mumbai):
	• S3 Bucket: aws s3 mb s3://sgate-audit-archive-<your-unique-id> --region ap-south-1
	• SQS DLQ & Main Queue: Create sgate-settlement-dlq first, copy its ARN, then create sgate-settlement-queue with Redrive Policy (maxReceiveCount: 3, deadLetterTargetArn: <DLQ_ARN>).
2. Swap the Event Publisher (Dependency Inversion):
	• Inside SettlementService, right after the Neon PostgreSQL transaction commits (ACCEPTED + outbox_events row), call event_publisher.publish(event) (sqs_publisher.py sends the message to sgate-settlement-queue). (Keep the outbox_events table in Neon as your durable audit trail and fallback!)
3. Package & Deploy Both Lambdas:
	• Add mangum==0.18.0 and boto3==1.35.0 to requirements.txt.
	• Package your code (or build a lightweight Arm64/x86 Docker image pushed to Amazon ECR, which avoids Lambda .zip size limits cleanly).
	• Set Reserved Concurrency = 2 on both Lambdas as a hard safety cap against unexpected traffic spikes, and pass DATABASE_URL, REDIS_URL, GEMINI_API_KEY, SQS_QUEUE_URL, and S3_BUCKET_NAME in Lambda Environment Variables.
	• Enable Function URL (Auth: NONE) on sgate-api and attach the SQS Trigger (sgate-settlement-queue) to sgate-worker.


Here is your step-by-step AWS Serverless Migration & Zero-Cost Guardrail Guide (ap-south-1 Mumbai).
It is structured so you first lock down hard billing and concurrency limits (guaranteeing ₹0 spend), then refactor cleanly into SOLID modules, and finally deploy both Lambdas with SQS and S3.

Phase 1: Hard Zero-Cost & Safety Guardrails (Do This First!)

AWS Lambda (1M requests/month), Amazon SQS (1M requests/month), and Amazon S3 (5 GB storage) are in the AWS Always Free tier. However, an infinite retry loop or an accidental public URL spam could burn free limits if uncapped. Lock these three guardrails first:
1. AWS Budgets Zero-Spend Alert (AWS Console → Billing and Cost Management → Budgets):
	• Click Create budget → Zero spend budget (or Cost budget set to $0.01).
	• Enter your email so AWS alerts you immediately if any billable resource is ever triggered.
2. Lambda Reserved Concurrency Cap (= 2):
	• On both sgate-api and sgate-worker Lambdas, set Reserved Concurrency = 2.
	• Why this saves you: Even if someone spams your public Function URL or a bug loops infinitely, AWS physically caps execution at 2 parallel instances—preventing runaway bills and protecting Neon/Upstash connection limits.
3. SQS Visibility Timeout & Redrive Limit (maxReceiveCount = 3):
	• Set VisibilityTimeout = 30 seconds and maxReceiveCount = 3 on sgate-settlement-queue. Any message that fails 3 times is automatically evicted to sgate-settlement-dlq so it can never loop forever.
4. S3 Lifecycle Rule (Auto-Delete Old Test Logs After 7 Days):
	• Add a 1-rule lifecycle policy on your S3 bucket to expire objects after 7 days, keeping storage well under 1 MB (free tier is 5 GB).

Phase 2: Create AWS Infrastructure via AWS CLI (ap-south-1)

Run these exact commands in your local terminal (ensure aws configure is set to region ap-south-1):

1. Create the S3 Audit Bucket

bash
aws s3api create-bucket \
  --bucket sgate-audit-archive-2026 \
  --region ap-south-1 \
  --create-bucket-configuration LocationConstraint=ap-south-1
Use code with caution.

2. Create the SQS Dead Letter Queue & Main Queue

bash
# Step A: Create DLQ first and grab its URL & ARN
DLQ_URL=$(aws sqs create-queue --queue-name sgate-settlement-dlq --region ap-south-1 --query 'QueueUrl' --output text)
DLQ_ARN=$(aws sqs get-queue-attributes --queue-url $DLQ_URL --attribute-names QueueArn --query 'Attributes.QueueArn' --output text)

# Step B: Create Main Queue with Redrive Policy (max 3 attempts -> DLQ)
aws sqs create-queue \
  --queue-name sgate-settlement-queue \
  --region ap-south-1 \
  --attributes "{
    \"VisibilityTimeout\": \"30\",
    \"RedrivePolicy\": \"{\\\"deadLetterTargetArn\\\":\\\"$DLQ_ARN\\\",\\\"maxReceiveCount\\\":\\\"3\\\"}\"
  }"
Use code with caution.

3. Create the IAM Execution Role for Lambda

bash
# Trust policy allowing AWS Lambda to assume this role
cat << 'EOF' > trust-policy.json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": {"Service": "https://amazonaws.com"},
    "Action": "sts:AssumeRole"
  }]
}
EOF

aws iam create-role \
  --role-name sgate-lambda-role \
  --assume-role-policy-document file://trust-policy.json

# Attach basic logging, SQS, and S3 permissions
aws iam attach-role-policy --role-name sgate-lambda-role --policy-arn arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole
aws iam attach-role-policy --role-name sgate-lambda-role --policy-arn arn:aws:iam::aws:policy/AmazonSQSFullAccess
aws iam attach-role-policy --role-name sgate-lambda-role --policy-arn arn:aws:iam::aws:policy/AmazonS3FullAccess
Use code with caution.

Phase 3: SOLID Modular Refactoring (Before Packaging)

Refactor app/ into clean Domain, Services, and Adapters so your business logic depends only on abstract Python Protocol interfaces—never directly on asyncpg, redis, or boto3:
Show Code
Download diagram SVG

Two Crucial Serverless Details in Your Adapters

1. neon_repo.py (statement_cache_size=0): AWS Lambda creates short-lived connections across invocations; passing statement_cache_size=0 in asyncpg.create_pool(...) prevents Neon PgBouncer prepared-statement errors.
2. lambda_worker.py (Partial Batch Failure Reporting): Return {"batchItemFailures": [{"itemIdentifier": msg_id}, ...]} from your SQS Worker Lambda handler so if 1 out of 5 messages in a batch fails, SQS only retries that 1 failed message instead of re-running the 4 that already succeeded!

Phase 4: Package & Deploy Both Lambdas (Zero-Build-Hassle .zip Method)

Instead of paying for Amazon ECR container storage, package your Python dependencies cleanly into a lightweight .zip file (< 25 MB) for Python 3.12 (x86_64):
bash
# 1. Build clean Linux-compatible Lambda package folder
mkdir -p build_pkg
pip install \
  --platform manylinux2014_x86_64 \
  --target=build_pkg \
  --implementation cp \
  --python-version 3.12 \
  --only-binary=:all: \
  fastapi uvicorn asyncpg redis httpx pydantic google-genai mangum boto3

cp -r app build_pkg/
cd build_pkg && zip -r ../sgate_lambda.zip . && cd ..
Use code with caution.

Deploy Lambda #1 (sgate-api) + Public Function URL

bash
ROLE_ARN=$(aws iam get-role --role-name sgate-lambda-role --query 'Role.Arn' --output text)
QUEUE_URL=$(aws sqs get-queue-url --queue-name sgate-settlement-queue --region ap-south-1 --query 'QueueUrl' --output text)

aws lambda create-function \
  --function-name sgate-api \
  --runtime python3.12 \
  --role $ROLE_ARN \
  --handler app.lambda_api.handler \
  --zip-file fileb://sgate_lambda.zip \
  --timeout 15 \
  --memory-size 256 \
  --region ap-south-1 \
  --environment "Variables={DATABASE_URL=$DATABASE_URL,REDIS_URL=$REDIS_URL,GEMINI_API_KEY=$GEMINI_API_KEY,SQS_QUEUE_URL=$QUEUE_URL,S3_BUCKET_NAME=sgate-audit-archive-2026}"

# Cap concurrency to 2 (zero runaway cost)
aws lambda put-function-concurrency --function-name sgate-api --reserved-concurrent-executions 2 --region ap-south-1

# Create public HTTPS URL (no API Gateway fees!)
aws lambda create-function-url-config --function-name sgate-api --auth-type NONE --region ap-south-1
aws lambda add-permission --function-name sgate-api --statement-id FunctionURLAllowPublicAccess --action lambda:InvokeFunctionUrl --principal "*" --function-url-auth-type NONE --region ap-south-1
Use code with caution.

Deploy Lambda #2 (sgate-worker) + Attach SQS Trigger

bash
aws lambda create-function \
  --function-name sgate-worker \
  --runtime python3.12 \
  --role $ROLE_ARN \
  --handler app.lambda_worker.handler \
  --zip-file fileb://sgate_lambda.zip \
  --timeout 30 \
  --memory-size 256 \
  --region ap-south-1 \
  --environment "Variables={DATABASE_URL=$DATABASE_URL,REDIS_URL=$REDIS_URL,PARTNER_BANK_URL=<YOUR_API_FUNCTION_URL>/mock-partner-bank,S3_BUCKET_NAME=sgate-audit-archive-2026}"

# Cap concurrency to 2
aws lambda put-function-concurrency --function-name sgate-worker --reserved-concurrent-executions 2 --region ap-south-1

# Wire SQS Queue to automatically trigger Worker Lambda
QUEUE_ARN=$(aws sqs get-queue-attributes --queue-url $QUEUE_URL --attribute-names QueueArn --query 'Attributes.QueueArn' --output text)

aws lambda create-event-source-mapping \
  --function-name sgate-worker \
  --event-source-arn $QUEUE_ARN \
  --batch-size 5 \
  --function-response-types ReportBatchItemFailures \
  --region ap-south-1
Use code with caution.

How to Show Zero-Waste Cloud Engineering in Your Interview

• Scale-to-Zero Everywhere: Your API Lambda, Worker Lambda, Neon Postgres, Upstash Redis, and Databricks Serverless Warehouse all scale down to zero compute when idle—meaning the entire multi-cloud enterprise platform runs for ₹0/month.
• Hard Blast-Radius Caps: Setting Reserved Concurrency = 2 on Lambda and maxReceiveCount = 3 on SQS proves you protect both cloud budgets and downstream banking partners from runaway traffic loops.
Would you like me to write a one-shot Antigravity prompt to automatically refactor your current app/ folder into this SOLID modular structure (domain/, services/, adapters/, lambda_api.py, lambda_worker.py) so you can zip and deploy to AWS immediately?


```
{
  "Version": "2012-10-17",
  "Id": "__default_policy_ID",
  "Statement": [
    {
      "Sid": "__owner_statement",
      "Effect": "Allow",
      "Principal": {
        "AWS": "166889923403"
      },
      "Action": [
        "sqs:*"
      ],
      "Resource": "arn:aws:sqs:ap-south-1:166889923403:sgate-settlement-dlq"
    }
  ]
}
```
