# Helper functions shared by all demo scripts (you do not run this file directly)
Set-Location (Split-Path $PSScriptRoot -Parent)

function Say($text, $color = "Cyan") {
    Write-Host ""
    Write-Host ">>> $text" -ForegroundColor $color
}

# Run an SQL query, plain output (no table borders)
function Psql($sql) {
    docker compose exec -T postgres psql -U agri -d agripulse -t -A -c $sql | Out-String
}

# Run an SQL query, pretty table
function PsqlTable($sql) {
    docker compose exec -T postgres psql -U agri -d agripulse -c $sql
}

# Run the ingestor once (it collects, stages and queues one round of batches)
function Ingest {
    docker compose exec -T ingestor python /app/ingest.py 2>&1 | Select-String "run finished"
}

# Current database time, used to look only at batches created after this moment
function DbNow {
    (Psql "select now();").Trim()
}

# Wait until every batch created since $since is finished (done or failed)
function WaitDrained($since, $timeoutSec = 240) {
    $start = Get-Date
    while ($true) {
        $n = [int](Psql "select count(*) from batches where created_at >= '$since' and status in ('pending','processing');").Trim()
        Write-Host ("   batches still waiting or running: {0}" -f $n)
        if ($n -eq 0) { return $true }
        if (((Get-Date) - $start).TotalSeconds -gt $timeoutSec) { return $false }
        Start-Sleep -Seconds 3
    }
}

function Wait-Enter($message) {
    Read-Host $message | Out-Null
}

function Show-Queues {
    docker compose exec -T rabbitmq rabbitmqctl list_queues name messages
}
