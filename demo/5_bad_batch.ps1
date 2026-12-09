# DEAD-LETTER QUEUE: a corrupt batch fails 3 times and is moved to batches.dead.
# Run:  powershell -ExecutionPolicy Bypass -File demo\5_bad_batch.ps1
. "$PSScriptRoot\_common.ps1"

Say "BAD BATCH DEMO. Keep Grafana open: Dead-letter panel and DeadLetterGrowing alert." Yellow
docker compose up -d --scale worker=4 | Out-Null
Start-Sleep -Seconds 5
Wait-Enter "Press Enter to start"

$since = DbNow
Say "1) Sending a corrupt file as a batch"
docker compose exec -T ingestor python /demo/send_bad_batch.py

Say "2) The workers try 3 times (see: docker compose logs worker --tail 20)"
WaitDrained $since 120 | Out-Null

Say "3) Result: the batch is marked failed after 3 attempts" Green
PsqlTable "select batch_id, attempts, status from batches where created_at >= '$since';"
Say "4) The message now sits in the dead-letter queue for inspection:" Green
Show-Queues
Say "Grafana: 'Dead-letter' shows 1 and the alert DeadLetterGrowing turns FIRING." Green
Say "The normal data kept flowing: one bad batch did not stop the pipeline." Green
Say "To empty the dead-letter queue afterwards run:  docker compose exec rabbitmq rabbitmqctl purge_queue batches.dead" Yellow
