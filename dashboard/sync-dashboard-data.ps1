$ErrorActionPreference = "Stop"

chcp 65001 | Out-Null
[Console]::InputEncoding = [System.Text.UTF8Encoding]::new($false)
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
$OutputEncoding = [Console]::OutputEncoding

$projectRoot = Split-Path -Parent $PSScriptRoot
$outputDir = Join-Path $PSScriptRoot "data\raw"
$dashboardJsonFile = Join-Path $PSScriptRoot "data\dashboard.json"
$indexFile = Join-Path $PSScriptRoot "index.html"
New-Item -ItemType Directory -Force -Path $outputDir | Out-Null

$hostIp = "192.168.153.129"
$remoteBase = "/movie/ads"

$targets = @(
  "sql_hot_movie_top10",
  "sql_high_score_movie_top10",
  "sql_genre_avg_rating",
  "sql_year_trend",
  "sql_daily_rating_trend",
  "sql_genre_top3",
  "rdd_rating_bucket",
  "rdd_movie_count",
  "rdd_rating_count"
)

foreach ($target in $targets) {
  $localPath = Join-Path $outputDir "$target.csv"
  $remoteTmp = "/tmp/$target.csv"
  $remoteCommand = "bash -lc 'source ~/.bashrc >/dev/null 2>&1; hdfs dfs -cat $remoteBase/$target/part-* > $remoteTmp'"
  ssh "hadoop@$hostIp" $remoteCommand | Out-Null
  scp "hadoop@${hostIp}:$remoteTmp" $localPath | Out-Null
  ssh "hadoop@$hostIp" "rm -f $remoteTmp" | Out-Null
  Write-Host "Synced: $target"
}

& (Join-Path $PSScriptRoot "generate-dashboard-json.ps1")

$dashboardJson = Get-Content -Path $dashboardJsonFile -Raw -Encoding UTF8
$indexContent = Get-Content -Path $indexFile -Raw -Encoding UTF8
$updatedIndexContent = [regex]::Replace(
  $indexContent,
  '(?s)(<script id="dashboard-data" type="application/json">\s*)(.*?)(\s*</script>)',
  "`$1$dashboardJson`$3"
)
$updatedIndexContent | Set-Content -Path $indexFile -Encoding UTF8

Write-Host "CSV files synced to $outputDir"
Write-Host "dashboard.json has been refreshed from the latest ADS CSV files."
Write-Host "Embedded dashboard fallback in index.html has been refreshed."
