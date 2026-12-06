#Requires -Version 7.0
param(
    [Parameter(Mandatory)][string] $Project,
    [Parameter(Mandatory)][string] $ComposeFile
)
$ErrorActionPreference = 'Stop'

$ddbPort = if ($env:DYNAMODB_PORT) { $env:DYNAMODB_PORT } else { '8000' }
$lsPort = if ($env:LOCALSTACK_PORT) { $env:LOCALSTACK_PORT } else { '4566' }

# 1. Verify all 6 bootstrapped DynamoDB tables exist on DynamoDB Local
$curlCmd = if ($IsWindows) { 'curl.exe' } else { 'curl' }
$ddbResp = & $curlCmd -fsS -X POST "http://127.0.0.1:$ddbPort/" `
    -H 'Content-Type: application/x-amz-json-1.0' `
    -H 'X-Amz-Target: DynamoDB_20120810.ListTables' `
    -H 'Authorization: AWS4-HMAC-SHA256 Credential=test/20261129/ap-southeast-1/dynamodb/aws4_request, SignedHeaders=host, Signature=local' `
    -d '{}'
if ($LASTEXITCODE -ne 0 -or $ddbResp -notmatch 'TableNames') {
    throw "DynamoDB Local ListTables probe failed: $ddbResp"
}
$ddbObj = $ddbResp | ConvertFrom-Json
$expectedTables = @(
    'inventory_lane_control',
    'inventory_lane_journal',
    'inventory_reservations',
    'inventory_operations',
    'inventory_outbox',
    'inventory_poison_staging'
)
foreach ($t in $expectedTables) {
    if ($ddbObj.TableNames -notcontains $t) {
        throw "Missing bootstrapped DynamoDB table: $t (found: $($ddbObj.TableNames -join ', '))"
    }
}

# 2. Verify all 15 SQS FIFO queues (inventory-persistence.fifo WITHOUT DLQ; 14 queues WITH DLQ),
#    both S3 buckets, and live SQS FIFO + S3 round-trip inside LocalStack container
$suffix = [guid]::NewGuid().ToString('N').Substring(0, 8)
$probeTemplate = @'
set -eu
export AWS_ACCESS_KEY_ID=local
export AWS_SECRET_ACCESS_KEY=local
export AWS_DEFAULT_REGION=ap-southeast-1

# Verify inventory-persistence.fifo exists and has NO RedrivePolicy (ADR-002)
PERSIST_URL=$(awslocal sqs get-queue-url --queue-name "inventory-persistence.fifo" --query QueueUrl --output text)
PERSIST_REDRIVE=$(awslocal sqs get-queue-attributes --queue-url "$PERSIST_URL" --attribute-names RedrivePolicy --query 'Attributes.RedrivePolicy' --output text || true)
if [ -n "$PERSIST_REDRIVE" ] && [ "$PERSIST_REDRIVE" != "None" ]; then
  echo "ADR-002 violation: inventory-persistence.fifo must not define RedrivePolicy: $PERSIST_REDRIVE" >&2
  exit 1
fi

for q in \
  inventory-commands.fifo inventory-recovery.fifo admission-commands.fifo \
  catalog-commands.fifo campaign-commands.fifo booking-commands.fifo \
  payment-commands.fifo payment-resolution.fifo refund-commands.fifo \
  ticketing-commands.fifo booking-replies.fifo catalog-replies.fifo \
  campaign-replies.fifo admission-replies.fifo
do
  Q=$(awslocal sqs get-queue-url --queue-name "$q" --query QueueUrl --output text)
  RP=$(awslocal sqs get-queue-attributes --queue-url "$Q" --attribute-names RedrivePolicy --query 'Attributes.RedrivePolicy' --output text)
  test -n "$RP" && test "$RP" != "None"
done

for b in ticketing-public-snapshots ticketing-catalog-media; do
  awslocal s3api head-bucket --bucket "$b" >/dev/null
done

# Live SQS FIFO + S3 protocol round-trip
QURL=$(awslocal sqs create-queue --queue-name "probe-__SUFFIX__.fifo" --attributes '{"FifoQueue":"true","ContentBasedDeduplication":"false"}' --query QueueUrl --output text)
awslocal sqs send-message --queue-url "$QURL" --message-body '{"probe":"ok"}' --message-group-id "grp-__SUFFIX__" --message-deduplication-id "dedup-__SUFFIX__" >/dev/null
RECEIPT=$(awslocal sqs receive-message --queue-url "$QURL" --max-number-of-messages 1 --wait-time-seconds 2 --query 'Messages[0].ReceiptHandle' --output text)
test -n "$RECEIPT" && test "$RECEIPT" != "None"
awslocal sqs delete-message --queue-url "$QURL" --receipt-handle "$RECEIPT"
awslocal sqs delete-queue --queue-url "$QURL"

awslocal s3api create-bucket --bucket "probe-bucket-__SUFFIX__" --create-bucket-configuration LocationConstraint=ap-southeast-1 >/dev/null
printf 'exact-probe-payload-%s' "__SUFFIX__" > /tmp/probe-in.txt
awslocal s3api put-object --bucket "probe-bucket-__SUFFIX__" --key "probe.txt" --body /tmp/probe-in.txt >/dev/null
awslocal s3api get-object --bucket "probe-bucket-__SUFFIX__" --key "probe.txt" /tmp/probe-out.txt >/dev/null
cmp /tmp/probe-in.txt /tmp/probe-out.txt
awslocal s3api delete-object --bucket "probe-bucket-__SUFFIX__" --key "probe.txt" >/dev/null
awslocal s3api delete-bucket --bucket "probe-bucket-__SUFFIX__" >/dev/null
rm -f /tmp/probe-in.txt /tmp/probe-out.txt
'@
$probeScript = $probeTemplate.Replace('__SUFFIX__', $suffix)
$lsOut = ($probeScript -replace "`r`n", "`n") | & docker compose -p $Project -f $ComposeFile exec -T localstack sh -s 2>&1
if ($LASTEXITCODE -ne 0) {
    throw "LocalStack SQS FIFO / S3 probe failed: $($lsOut -join [Environment]::NewLine)"
}

Write-Host "AWS local probe passed: 6 DynamoDB tables (:$ddbPort), 15 SQS FIFO queues (no-DLQ persistence + 14 DLQ queues), 2 S3 buckets, and live round-trip (:$lsPort) verified."
exit 0
