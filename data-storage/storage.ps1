param(
    [ValidateSet('start', 'build', 'prepare', 'import', 'process', 'results', 'kafka', 'kafka-results', 'test', 'stop')]
    [string]$Action = 'results',
    [ValidateRange(0, 2147483647)]
    [int]$MaxRows = 1000,
    [ValidateRange(0, 10000)]
    [int]$Rate = 100,
    [ValidatePattern('^[a-zA-Z0-9_-]{1,80}$')]
    [string]$RunId = 'intel-complete-v1'
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$composeFile = Join-Path $projectRoot 'compose.yaml'
$resultsDirectory = Join-Path $PSScriptRoot 'results'
$env:COMPOSE_ENV_FILES = Join-Path $PSScriptRoot '.env'

function Invoke-Docker {
    & docker @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker command failed (exit code $LASTEXITCODE)."
    }
}

switch ($Action) {
    'start' {
        Invoke-Docker compose -f $composeFile up -d minio storage-init spark
    }
    'build' {
        Invoke-Docker compose -f $composeFile build
    }
    'prepare' {
        & python (Join-Path $PSScriptRoot 'jobs/prepare_dataset.py')
        if ($LASTEXITCODE -ne 0) { throw 'Dataset decompression failed.' }
    }
    'import' {
        Invoke-Docker exec atmosiq6.0-spark python3 /opt/atmosiq/data-storage/jobs/import_dataset.py
    }
    'process' {
        Invoke-Docker exec atmosiq6.0-spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 3g /opt/atmosiq/data-storage/jobs/process_dataset.py
        New-Item -ItemType Directory -Force -Path $resultsDirectory | Out-Null
        foreach ($fileName in @('station_statistics.csv', 'processing_report.json')) {
            Invoke-Docker cp "atmosiq6.0-spark:/tmp/atmosiq-intel-results/$fileName" (Join-Path $resultsDirectory $fileName)
        }
    }
    { $_ -in 'results', 'kafka-results' } {
        if ($Action -eq 'kafka-results') { $resultsDirectory = Join-Path $resultsDirectory 'kafka' }
        $report = Get-Content -LiteralPath (Join-Path $resultsDirectory 'processing_report.json') -Raw | ConvertFrom-Json
        $executionTime = ([DateTimeOffset]$report.executed_at).ToUniversalTime().ToString("yyyy-MM-dd HH:mm:ss 'UTC'")
        Write-Host "Intel Berkeley - last verified run: $executionTime"
        if ($report.replay_id) { Write-Host "MQTT -> Kafka -> Bronze | replay: $($report.replay_id)" }
        Write-Host "Bronze: $($report.bronze_read_measurements) | Silver: $($report.silver_stored_measurements) | Gold: $($report.gold_stations) identifiers"
        Import-Csv -LiteralPath (Join-Path $resultsDirectory 'station_statistics.csv') | Format-Table -AutoSize
    }
    'kafka' {
        $composeArguments = @('compose', '-f', $composeFile, '--profile', 'tools')
        Invoke-Docker @composeArguments build storage-init consumer replay bridge
        Invoke-Docker @composeArguments up -d minio storage-init spark kafka kafka-init mosquitto bridge consumer
        Invoke-Docker @composeArguments run --rm replay --run-id $RunId --max-rows $MaxRows --rate $Rate
        Write-Host "Verified MQTT/Kafka replay: $RunId"
    }
    'test' {
        Invoke-Docker compose -f $composeFile --profile tools run --rm --no-deps -v "${projectRoot}:/opt/atmosiq:ro" storage-init python -m unittest discover -s /opt/atmosiq/data-storage/tests -p 'test_*.py' -v
    }
    'stop' {
        Invoke-Docker compose -f $composeFile --profile tools stop
    }
}
