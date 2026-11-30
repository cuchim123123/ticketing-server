#Requires -Version 7.0
param(
    [Parameter(Mandatory)][string] $Project,
    [Parameter(Mandatory)][string] $ComposeFile
)
$ErrorActionPreference = 'Stop'

$ddbPort = if ($env:DYNAMODB_PORT) { $env:DYNAMODB_PORT } else { '8000' }
$lsPort = if ($env:LOCALSTACK_PORT) { $env:LOCALSTACK_PORT } else { '4566' }

# 1. DynamoDB Local ListTables protocol check (local loopback endpoint only)
$ddbResp = & curl.exe -fsS -X POST "http://127.0.0.1:$ddbPort/" `
    -H 'Content-Type: application/x-amz-json-1.0' `
    -H 'X-Amz-Target: DynamoDB_20120810.ListTables' `
    -H 'Authorization: AWS4-HMAC-SHA256 Credential=test/20261129/ap-southeast-1/dynamodb/aws4_request, SignedHeaders=host, Signature=local' `
    -d '{}'
if ($LASTEXITCODE -ne 0 -or $ddbResp -notmatch 'TableNames') {
    throw "DynamoDB Local ListTables probe failed: $ddbResp"
}

# 2. LocalStack SQS FIFO + S3 protocol round-trip inside container CLI (avoids host AWS CLI dependency)
$suffix = [guid]::NewGuid().ToString('N').Substring(0, 8)
$probeScript = @"
set -eu
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
export AWS_DEFAULT_REGION=ap-southeast-1
QURL=\$(awslocal sqs create-queue --queue-name "probe-${suffix}.fifo" --attributes FifoQueue=true,ContentBasedDeduplication=false --query QueueUrl --output text)
awslocal sqs send-message --queue-url "\$QURL" --message-body '{"probe":"ok"}' --message-group-id "grp-${suffix}" --message-deduplication-id "dedup-${suffix}" >/dev/null
RECEIPT=\$(awslocal sqs receive-message --queue-url "\$QURL" --max-number-of-messages 1 --wait-time-seconds 2 --query 'Messages[0].ReceiptHandle' --output text)
test -n "\$RECEIPT" && test "\$RECEIPT" != "None"
awslocal sqs delete-message --queue-url "\$QURL" --receipt-handle "\$RECEIPT"
awslocal sqs delete-queue --queue-url "\$QURL"

awslocal s3api create-bucket --bucket "probe-bucket-${suffix}" --create-bucket-configuration LocationConstraint=ap-southeast-1 >/dev/null
printf 'exact-probe-payload-%s' "${suffix}" > /tmp/probe-in.txt
awslocal s3api put-object --bucket "probe-bucket-${suffix}" --key "probe.txt" --body /tmp/probe-in.txt >/dev/null
awslocal s3api get-object --bucket "probe-bucket-${suffix}" --key "probe.txt" /tmp/probe-out.txt >/dev/null
cmp /tmp/probe-in.txt /tmp/probe-out.txt
awslocal s3api delete-object --bucket "probe-bucket-${suffix}" --key "probe.txt" >/dev/null
awslocal s3api delete-bucket --bucket "probe-bucket-${suffix}" >/dev/null
rm -f /tmp/probe-in.txt /tmp/probe-out.txt
"@
$lsOut = ($probeScript -replace "`r`n", "`n") | & docker compose -p $Project -f $ComposeFile exec -T localstack sh -s 2>&1
if ($LASTEXITCODE -ne 0) {
    throw "LocalStack SQS FIFO / S3 probe failed: $($lsOut -join [Environment]::NewLine)"
}

Write-Host "AWS local probe passed: DynamoDB Local (:$ddbPort), SQS FIFO and S3 round-trip (:$lsPort) verified."
exit 0
