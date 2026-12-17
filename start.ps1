param([ValidateRange(0,10000)][int]$Rate=0, [ValidateRange(0,2147483647)][int]$MaxRows=0, [switch]$Full, [ValidateRange(1,48)][int]$PipelineTimeoutHours=6)
if ($Full) { $MaxRows=0 }
$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
function D { & docker @args; if ($LASTEXITCODE -ne 0) { throw "Docker failed: $args" } }
D info | Out-Null
D compose version
if (!(Test-Path 'data-storage/.env')) { Copy-Item 'data-storage/.env.example' 'data-storage/.env' }
$env:METEO_DATASET_RUN_ID='intel-'+(Get-Date -Format 'yyyyMMdd-HHmmss')
# Compose interpolation must use the same credentials as the containers.
$env:COMPOSE_ENV_FILES=(Join-Path $PSScriptRoot 'data-storage/.env')
# Reuse official local images; pull only if missing.
& docker image inspect cgr.dev/chainguard/minio:latest 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) { D pull cgr.dev/chainguard/minio:latest }
D tag cgr.dev/chainguard/minio:latest atmosiq6.0-minio:latest
& docker image inspect apache/kafka:3.8.0 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) { D pull apache/kafka:3.8.0 }
D tag apache/kafka:3.8.0 atmosiq6.0-kafka:3.8.0
& docker image inspect eclipse-mosquitto:2 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) { D pull eclipse-mosquitto:2 }
D tag eclipse-mosquitto:2 atmosiq6.0-mqtt:2
& docker image inspect postgres:16 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) { D pull postgres:16 }
D tag postgres:16 atmosiq6.0-postgres:16
& docker image inspect grafana/grafana:11.2.0 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) { D pull grafana/grafana:11.2.0 }
D tag grafana/grafana:11.2.0 atmosiq6.0-grafana:11.2.0
& docker image inspect provectuslabs/kafka-ui:v0.7.2 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) { D pull provectuslabs/kafka-ui:v0.7.2 }
D tag provectuslabs/kafka-ui:v0.7.2 atmosiq6.0-kafka-ui:v0.7.2
D compose config --quiet
D compose --profile tools build storage-init consumer replay bridge spark airflow
D compose up -d minio storage-init spark kafka kafka-init kafka-ui mosquitto bridge consumer
D compose run --rm replay --run-id $env:METEO_DATASET_RUN_ID --max-rows $MaxRows --rate $Rate --timeout 7200
D compose up -d postgres airflow grafana
# Keep scheduled runs paused until the explicit first run is registered.
# The CLI list parses files; wait for the scheduler to register the DAG in its database.
$ready=$false
for ($i=0; $i -lt 120; $i++) {
    $registered = & docker exec atmosiq6.0-postgres psql -U atmos -d airflow -tAc "SELECT count(*) FROM dag WHERE dag_id='meteo_daily' AND is_active" 2>$null
    if ($LASTEXITCODE -eq 0 -and "$registered".Trim() -eq '1') { $ready=$true; break }
    Start-Sleep -Seconds 5
}
if (!$ready) { throw 'Airflow DAG not registered. Inspect docker logs atmosiq6.0-airflow and airflow dags list-import-errors.' }
D exec atmosiq6.0-airflow airflow dags pause meteo_daily
D exec atmosiq6.0-airflow airflow dags trigger meteo_daily --run-id $env:METEO_DATASET_RUN_ID
D exec atmosiq6.0-airflow airflow dags unpause meteo_daily
Write-Host 'Airflow: http://localhost:8081 | Grafana: http://localhost:3000 | Kafka UI: http://localhost:8085 | admin/admin'

# Wait for the actual pipeline outcome, not just the trigger.
$deadline=(Get-Date).AddHours($PipelineTimeoutHours)
$runId=$env:METEO_DATASET_RUN_ID
while ((Get-Date) -lt $deadline) {
    $state = & docker exec atmosiq6.0-postgres psql -U atmos -d airflow -tAc "SELECT state FROM dag_run WHERE dag_id='meteo_daily' AND run_id='$runId'"
    if ($LASTEXITCODE -ne 0) { throw 'Cannot query Airflow run state' }
    $state="$state".Trim()
    Write-Host "Pipeline $runId : $state"
    if ($state -eq 'failed') { throw "Pipeline failed: inspect Airflow http://localhost:8081 (run $runId). Bronze is preserved." }
    if ($state -eq 'success') {
        D exec atmosiq6.0-spark cat /tmp/atmosiq6.0-kafka-results/processing_report.json
        Write-Host 'SUCCESS: pipeline completed. Grafana http://localhost:3000 | Kafka UI http://localhost:8085 | MinIO http://localhost:9001'
        exit 0
    }
    Start-Sleep -Seconds 15
}
throw "Pipeline still not confirmed after $PipelineTimeoutHours hours. Check Airflow; do not replay automatically."
