$ErrorActionPreference = "Stop"

$dataDir = Join-Path $PSScriptRoot "data\raw"
$outputFile = Join-Path $PSScriptRoot "data\dashboard.json"

function To-Number($value) {
  if ($null -eq $value -or $value -eq "") {
    return 0
  }
  return [double]$value
}

$movieCountCsv = Import-Csv (Join-Path $dataDir "rdd_movie_count.csv")
$ratingCountCsv = Import-Csv (Join-Path $dataDir "rdd_rating_count.csv")
$hotMoviesCsv = Import-Csv (Join-Path $dataDir "sql_hot_movie_top10.csv")
$highScoreCsv = Import-Csv (Join-Path $dataDir "sql_high_score_movie_top10.csv")
$genreAvgCsv = Import-Csv (Join-Path $dataDir "sql_genre_avg_rating.csv")
$yearTrendCsv = Import-Csv (Join-Path $dataDir "sql_year_trend.csv")
$dailyTrendCsv = Import-Csv (Join-Path $dataDir "sql_daily_rating_trend.csv")
$genreTop3Csv = Import-Csv (Join-Path $dataDir "sql_genre_top3.csv")
$ratingBucketCsv = Import-Csv (Join-Path $dataDir "rdd_rating_bucket.csv")

$movieCount = [int]$movieCountCsv[0].value
$ratingCount = [int]$ratingCountCsv[0].value

$topMovie = $hotMoviesCsv | Select-Object -First 1
$bestMovie = $highScoreCsv | Select-Object -First 1
$dominantGenre = $genreAvgCsv | Sort-Object {[double]$_.ratingCount} -Descending | Select-Object -First 1

$bucketLabels = @("2-3", "3-4", "4-5")
$ratingBucket = @()
for ($i = 0; $i -lt $ratingBucketCsv.Count; $i++) {
  $label = if ($i -lt $bucketLabels.Count) { $bucketLabels[$i] } else { "other" }
  $ratingBucket += [ordered]@{
    bucket = $label
    count = [int]$ratingBucketCsv[$i].count
  }
}

$dailyTrend = $dailyTrendCsv |
  ForEach-Object {
    [pscustomobject]@{
      month = $_.ratingDate.Substring(0, 7)
      count = [int]$_.ratingCount
    }
  } |
  Group-Object month |
  ForEach-Object {
    [ordered]@{
      date = $_.Name
      count = ($_.Group | Measure-Object -Property count -Sum).Sum
    }
  } |
  Sort-Object date

$dashboard = [ordered]@{
  summary = [ordered]@{
    studentName = "Li Jiaquan"
    studentId = "231177010077"
    movieCount = $movieCount
    ratingCount = $ratingCount
    topMovie = $topMovie.title
    topMovieRatingCount = [int]$topMovie.ratingCount
    bestMovie = $bestMovie.title
    bestMovieAvgRating = [math]::Round((To-Number $bestMovie.avgRating), 2)
    dominantGenre = $dominantGenre.genre
    dominantGenreAvgRating = [math]::Round((To-Number $dominantGenre.avgRating), 2)
  }
  hotMovies = @(
    $hotMoviesCsv | ForEach-Object {
      [ordered]@{
        title = $_.title
        ratingCount = [int]$_.ratingCount
        avgRating = [math]::Round((To-Number $_.avgRating), 2)
      }
    }
  )
  highScoreMovies = @(
    $highScoreCsv | ForEach-Object {
      [ordered]@{
        title = $_.title
        avgRating = [math]::Round((To-Number $_.avgRating), 2)
        ratingCount = [int]$_.ratingCount
      }
    }
  )
  genreAvgRating = @(
    $genreAvgCsv | ForEach-Object {
      [ordered]@{
        genre = $_.genre
        avgRating = [math]::Round((To-Number $_.avgRating), 2)
        ratingCount = [int]$_.ratingCount
      }
    }
  )
  ratingBucket = $ratingBucket
  yearTrend = @(
    $yearTrendCsv | ForEach-Object {
      [ordered]@{
        year = $_.year
        count = [int]$_.movieCount
      }
    }
  )
  dailyRatingTrend = @($dailyTrend)
  genreTop3 = @(
    $genreTop3Csv | ForEach-Object {
      [ordered]@{
        genre = $_.genre
        title = $_.title
        avgRating = [math]::Round((To-Number $_.avgRating), 2)
        ratingCount = [int]$_.ratingCount
        rankNo = [int]$_.rankNo
      }
    }
  )
}

$dashboard | ConvertTo-Json -Depth 6 | Set-Content -Path $outputFile -Encoding UTF8
Write-Host "Generated: $outputFile"
