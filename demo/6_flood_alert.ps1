# OPTIONAL: show a HIGH flood alert on the dashboard.
# At our coordinates the river values are tiny (below 1.1 m3/s), so with the normal threshold (1500)
# the flood alert never fires. This script lowers the threshold to 0.5 as a demo calibration.
# Run:  powershell -ExecutionPolicy Bypass -File demo\6_flood_alert.ps1
. "$PSScriptRoot\_common.ps1"

Say "FLOOD ALERT DEMO (threshold lowered to 0.5 m3/s for the demo only)" Yellow
$env:FLOOD_THRESHOLD_M3S = "0.5"
docker compose up -d | Out-Null
Start-Sleep -Seconds 15

$since = DbNow
Ingest
WaitDrained $since | Out-Null

Say "Flood risk per city:" Green
PsqlTable "select city, river_discharge, flood_risk from latest_city_status order by city;"
Say "Open the dashboard: http://localhost:8080 (a city shows HIGH and an alert appears)" Green

Wait-Enter "Press Enter to restore the normal threshold (1500)"
Remove-Item Env:FLOOD_THRESHOLD_M3S
docker compose up -d | Out-Null
Say "Normal threshold restored." Green
