# DECOUPLING: stop all workers. The ingestor keeps working, raw files and queue keep the data.
# If you wait 2+ minutes the QueueBacklog alert turns FIRING. Then start the workers and the queue drains.
# Run:  powershell -ExecutionPolicy Bypass -File demo\4_decoupling_and_backlog.ps1
. "$PSScriptRoot\_common.ps1"

Say "DECOUPLING DEMO. Keep Grafana open: http://localhost:3000" Yellow
Wait-Enter "Press Enter to start"

Say "1) Stop ALL workers (the transform stage is now completely down)" Red
docker compose up -d --scale worker=0 | Out-Null
Start-Sleep -Seconds 5

Say "2) The ingestor still works: it collects, stores raw files and queues 32 batches"
$since = DbNow
1..4 | ForEach-Object { Ingest }

Say "3) The queue is holding the batches (RabbitMQ):" Green
Show-Queues
Say "4) The raw files are safe in the staging volume:" Green
docker compose exec -T ingestor sh -c "find /staging/raw -type f | wc -l"
Say "5) The database knows they are waiting:" Green
PsqlTable "select status, count(*) from batches where created_at >= '$since' group by status;"

Say "Now look at Grafana: Queue depth is above 20. After 2 minutes the alert QueueBacklog turns FIRING." Yellow
Wait-Enter "Wait 2+ minutes to see the alert, then press Enter to start the workers again"

Say "6) Start the 4 workers. They pick up the waiting batches and nothing is lost" Green
docker compose up -d --scale worker=4 | Out-Null
WaitDrained $since | Out-Null
Say "7) Final status (all done):" Green
PsqlTable "select status, count(*) from batches where created_at >= '$since' group by status;"
