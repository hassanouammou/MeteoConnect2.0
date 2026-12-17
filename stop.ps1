param([switch]$DeleteData)
$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
$env:COMPOSE_ENV_FILES=Join-Path $PSScriptRoot 'data-storage/.env'
$flags=@('down','--remove-orphans')
if ($DeleteData) { $flags += '--volumes' }
docker compose --profile tools @flags
if ($LASTEXITCODE -ne 0) { throw 'Shutdown failed' }
