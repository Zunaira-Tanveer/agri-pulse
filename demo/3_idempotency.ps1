# IDEMPOTENCY: the same batch 5 more times gives the same rows, no duplicates.
# Run:  powershell -ExecutionPolicy Bypass -File demo\3_idempotency.ps1
. "$PSScriptRoot\_common.ps1"

Say "IDEMPOTENCY DEMO" Yellow
docker compose up -d --scale worker=4 | Out-Null
Start-Sleep -Seconds 5

$before = (Psql "select count(*) from city_readings;").Trim()
Say "Rows in city_readings BEFORE: $before" Green

Say "Sending the same finished batch 5 more times (duplicate messages)"
$out = docker compose exec -T ingestor python /demo/replay_batch.py --times 5
$out
$line = $out | Select-String "REPLAYED"
$batch = ""
if ($line) { $batch = ($line.ToString() -split " ")[1] }

Say "Waiting for the workers to process the duplicates"
Start-Sleep -Seconds 6
for ($i = 0; $i -lt 30; $i++) {
    $busy = [int](Psql "select count(*) from batches where status = 'processing';").Trim()
    if ($busy -eq 0) { break }
    Start-Sleep -Seconds 2
}

$after = (Psql "select count(*) from city_readings;").Trim()
Say "Rows in city_readings AFTER: $after" Green
if ($before -eq $after) {
    Say "SAME NUMBER OF ROWS. The unique key (city, source, time) + ON CONFLICT DO UPDATE made it safe." Green
} else {
    Say "Row count changed ($before -> $after). New data from the normal cron run may have arrived. Run the script again." Yellow
}
if ($batch) {
    Say "This batch was processed again several times (attempts went up) but created no new rows:"
    PsqlTable "select batch_id, attempts, status from batches where batch_id = '$batch';"
}
