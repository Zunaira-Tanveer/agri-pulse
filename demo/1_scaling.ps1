# SCALING: the same 32 waiting batches, first with 1 worker, then with 4 workers.
# Run:  powershell -ExecutionPolicy Bypass -File demo\1_scaling.ps1
. "$PSScriptRoot\_common.ps1"

Say "SCALING DEMO. Open Grafana (http://localhost:3000) and watch 'Queue depth' and 'Batches / min'." Yellow
Say "Note: each batch takes about 2 seconds because of PROCESSING_DELAY_SECONDS (demo setting)." Yellow
Say "The WorkerDown alert may flash while workers are stopped. That is expected." Yellow
Wait-Enter "Press Enter to start"

# ---- round 1: one worker ----
Say "1) Stop all workers and fill the queue with 32 batches"
docker compose up -d --scale worker=0 | Out-Null
Start-Sleep -Seconds 5
$since = DbNow
1..4 | ForEach-Object { Ingest }

Say "2) Start ONE worker and time how long the queue needs to empty" Green
docker compose up -d --scale worker=1 | Out-Null
$t = Get-Date
WaitDrained $since | Out-Null
$one = [int]((Get-Date) - $t).TotalSeconds
Say "1 worker needed about $one seconds for 32 batches" Yellow

# ---- round 2: four workers ----
Say "3) Stop workers again and fill the queue with 32 more batches"
docker compose up -d --scale worker=0 | Out-Null
Start-Sleep -Seconds 5
$since = DbNow
1..4 | ForEach-Object { Ingest }

Say "4) Start FOUR workers and time it again" Green
docker compose up -d --scale worker=4 | Out-Null
$t = Get-Date
WaitDrained $since | Out-Null
$four = [int]((Get-Date) - $t).TotalSeconds
Say "4 workers needed about $four seconds for the same 32 batches" Yellow

Say "RESULT: 1 worker = $one s, 4 workers = $four s. More workers = more batches per minute." Green
Say "Look at the Grafana panel 'Batches processed per worker': all 4 workers shared the work." Green
