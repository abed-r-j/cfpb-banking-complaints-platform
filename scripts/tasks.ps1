<#
.SYNOPSIS
    Task runner for the CFPB complaints platform (wraps docker compose).

.DESCRIPTION
    Usage:  .\scripts\tasks.ps1 <task> [extra arguments passed to the task]

    Stack
      up            start MinIO, create the buckets, start MongoDB (waits until healthy)
      down          stop every container (volumes and data are kept)
      build         build the two images (cfpb-platform-spark, cfpb-platform-base)
      status        container status and the pipeline status summary
      logs          follow the logs (optionally: logs <service>)
      reset         stop everything AND DELETE the data volumes (asks for confirmation)

    Pipeline
      historical    full historical load:  raw archive, staging, curation, MongoDB
                    (reuses data/cache/complaints.csv.zip when present; add --sample for the sample)
      incremental   incremental API collection, curation, MongoDB  (optional: --from D --to D)
      curate        rebuild the curated dataset and aggregates from the raw layer
      load          load the curated dataset into MongoDB
      scheduler     start the 12-hourly incremental scheduler in the background
      dashboard     start the Streamlit dashboard on http://localhost:8501
      analysis      answer the five analytical questions into analytics/outputs (tables, figures, report)

    Quality
      test          run the test suite against the test bucket and database (extra args go to pytest)
      lint          ruff check, and refuse files above 1 MB in analytics/outputs

    Data
      sample        rebuild data/sample and docs/evidence/full_archive_profile.json from the cached archive

.EXAMPLE
    .\scripts\tasks.ps1 up
    .\scripts\tasks.ps1 historical --sample
    .\scripts\tasks.ps1 test -m unit
#>
param(
    [ValidateSet('help', 'up', 'down', 'build', 'status', 'logs', 'reset', 'historical', 'incremental',
        'curate', 'load', 'scheduler', 'dashboard', 'analysis', 'test', 'lint', 'sample')]
    [string]$Task = 'help'
)

$ErrorActionPreference = 'Stop'
# Extra arguments such as "-m unit" or "--sample" are passed to the task untouched.
$TaskArgs = @($args)
$RepoRoot = Split-Path -Parent $PSScriptRoot
$AllProfiles = @('--profile', 'jobs', '--profile', 'scheduler', '--profile', 'dashboard')
$MaxOutputBytes = 1MB

function Invoke-Compose {
    <# Runs "docker compose" from the repository root and fails the task on a non-zero exit code. #>
    $ComposeArgs = @($args)
    Push-Location $RepoRoot
    try {
        & docker compose @ComposeArgs
        if ($LASTEXITCODE -ne 0) {
            throw "docker compose $($ComposeArgs -join ' ') failed with exit code $LASTEXITCODE"
        }
    }
    finally {
        Pop-Location
    }
}

function Invoke-Pipeline {
    <# Runs one command of the orchestrator inside the app container. #>
    param([string]$Command, [string[]]$Arguments = @())
    Invoke-Compose run --rm app python -m scripts.pipeline $Command @Arguments
}

function Assert-EnvFile {
    if (-not (Test-Path (Join-Path $RepoRoot '.env'))) {
        throw 'No .env file. Copy .env.example to .env and set the credentials first.'
    }
}

function Test-OutputSizes {
    <# Fails when analytics/outputs holds a file above 1 MB (such files must not be committed). #>
    $outputs = Join-Path $RepoRoot 'analytics\outputs'
    if (-not (Test-Path $outputs)) { return }
    $large = @(Get-ChildItem $outputs -Recurse -File | Where-Object { $_.Length -gt $MaxOutputBytes })
    if ($large.Count -gt 0) {
        $large | ForEach-Object { Write-Host ("too large: {0} ({1:N0} bytes)" -f $_.FullName, $_.Length) }
        throw 'analytics/outputs contains files above 1 MB; remove them or add them to .gitignore.'
    }
}

switch ($Task) {
    'help' { Get-Help $PSCommandPath -Detailed }
    'up' {
        Assert-EnvFile
        Invoke-Compose up -d --wait minio mongo
        Invoke-Compose up minio-init
    }
    'down' { Invoke-Compose @AllProfiles down }
    'build' { Invoke-Compose @AllProfiles build app dashboard }
    'status' {
        Invoke-Compose @AllProfiles ps --all
        if (Test-Path (Join-Path $RepoRoot 'scripts\pipeline.py')) { Invoke-Pipeline status $TaskArgs }
    }
    'logs' { Invoke-Compose @AllProfiles logs --follow --tail 100 @TaskArgs }
    'reset' {
        Write-Host 'This stops the stack and DELETES the volumes minio-data, mongo-data and spark-tmp' -ForegroundColor Yellow
        Write-Host '(the raw archive copies, the curated dataset and the MongoDB database).' -ForegroundColor Yellow
        $answer = Read-Host 'Type "reset" to confirm'
        if ($answer -cne 'reset') {
            Write-Host 'Aborted; nothing was deleted.'
            return
        }
        Invoke-Compose @AllProfiles down --volumes
    }
    'historical' {
        $arguments = @($TaskArgs)
        $cache = Join-Path $RepoRoot 'data\cache\complaints.csv.zip'
        if (($arguments -notcontains '--sample') -and ($arguments -notcontains '--cache-file') -and (Test-Path $cache)) {
            $arguments = @('--cache-file', 'data/cache/complaints.csv.zip') + $arguments
        }
        Invoke-Pipeline historical $arguments
    }
    'incremental' { Invoke-Pipeline incremental $TaskArgs }
    'curate' { Invoke-Pipeline curate $TaskArgs }
    'load' { Invoke-Pipeline load $TaskArgs }
    'scheduler' { Invoke-Compose --profile scheduler up -d scheduler }
    'dashboard' {
        Invoke-Compose --profile dashboard up -d --wait dashboard
        Write-Host 'Dashboard: http://localhost:8501'
    }
    'analysis' { Invoke-Compose run --rm app python -m analytics.analysis @TaskArgs }
    'test' { Invoke-Compose run --rm tests python -m pytest -o cache_dir=/tmp/pytest_cache @TaskArgs }
    'lint' {
        Invoke-Compose run --rm --no-deps app ruff check .
        Test-OutputSizes
    }
    'sample' {
        Invoke-Compose run --rm --no-deps -v "${RepoRoot}/data/sample:/app/data/sample" app python -m scripts.make_sample @TaskArgs
    }
}
