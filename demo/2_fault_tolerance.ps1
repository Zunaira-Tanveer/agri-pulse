# FAULT TOLERANCE: kill a worker in the middle of a batch. No data is lost.
# Run:  powershell -ExecutionPolicy Bypass -File demo\2_fault_tolerance.ps1
. "$PSScriptRoot\_common.ps1"

Say "FAULT TOLERANCE DEMO. Keep the worker logs in view if you can: docker compose logs -f worker" Yellow
Wait-Enter "Press Enter to start"

Say "1) Use ONE worker and give it 16 batches (about 30 seconds of work)"
docker compose up -d --scale worker=1 | Out-Null
Start-Sleep -Seconds 8
$since = DbNow
1..2 | ForEach-Object { Ingest }
Start-Sleep -Seconds 6

$id = (docker compose ps -q worker | Out-String).Trim()
Say "2) KILL the worker NOW. It is in the middle of a batch (docker kill = crash)" Red
docker kill $id | Out-Null
Start-Sleep -Seconds 12

$running = (docker inspect -f "{{.State.Running}}" $id | Out-String).Trim()
if ($running -eq "true") {
    Say "3) Docker restarted the worker by itself (restart: unless-stopped)" Green
} else {
    Say "3) The worker did not come back by itself. Starting it manually." Yellow
    docker compose up -d --scale worker=1 | Out-Null
}
docker compose ps worker

Say "4) Wait until all 16 batches are finished"
$ok = WaitDrained $since 240

Say "5) The batch that was interrupted has attempts = 2 (the message went back to the queue):" Green
PsqlTable "select batch_id, attempts, status from batches where created_at >= '$since' and attempts > 1;"
Say "6) Final status of all batches from this demo (no batch lost, none failed):" Green
PsqlTable "select status, count(*) from batches where created_at >= '$since' group by status;"

Say "Back to 4 workers"
docker compose up -d --scale worker=4 | Out-Null
