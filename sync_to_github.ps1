param(
    [string]$Message = "chore: sync Vanta updates",
    [string]$Tag = "",
    [string]$Apk = "",
    [string]$Notes = ""
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

if (-not (Test-Path ".git")) {
    Write-Error "Git repository not initialized in current folder. Run 'git init' first."
}

Write-Host "==> Checking workspace changes..." -ForegroundColor Cyan
git status --short

$hasLocalChanges = [bool](git status --porcelain)
if ($hasLocalChanges) {
    Write-Host "==> Staging and committing local changes: $Message" -ForegroundColor Cyan
    git add .
    git commit -m $Message
} else {
    Write-Host "No new local changes to commit." -ForegroundColor Yellow
}

Write-Host "==> Syncing remote changes (git pull --rebase)..." -ForegroundColor Cyan
git pull --rebase origin main

if ($Tag) {
    $tagExists = git tag -l $Tag
    if (-not $tagExists) {
        Write-Host "==> Creating tag: $Tag" -ForegroundColor Cyan
        git tag -a $Tag -m $Message
    } else {
        Write-Host "Tag $Tag already exists locally, skipping tag creation." -ForegroundColor Yellow
    }
}

Write-Host "==> Pushing branch main to GitHub..." -ForegroundColor Cyan
git push -u origin main

if ($Tag) {
    Write-Host "==> Pushing tag $Tag to GitHub..." -ForegroundColor Cyan
    git push origin $Tag
}

if ($Tag -and $Apk) {
    if (-not (Test-Path $Apk)) {
        Write-Error "APK file not found: $Apk"
    }
    $ghCmd = Get-Command gh -ErrorAction SilentlyContinue
    if (-not $ghCmd) {
        Write-Warning "GitHub CLI (gh) is not installed. Run: winget install --id GitHub.cli && gh auth login"
        exit 0
    }
    $releaseNotes = if ($Notes) { $Notes } else { $Message }
    $releaseTitle = if ($Tag.StartsWith("v")) { "Vanta-$($Tag.Substring(1))" } else { "Vanta-$Tag" }

    Write-Host "==> Publishing GitHub Release $releaseTitle..." -ForegroundColor Cyan
    gh release view $Tag *> $null
    if ($LASTEXITCODE -eq 0) {
        Write-Host "Release $Tag already exists; uploading APK (--clobber)..." -ForegroundColor Yellow
        gh release upload $Tag $Apk --clobber
    } else {
        gh release create $Tag $Apk --title $releaseTitle --notes $releaseNotes --latest
    }
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Failed to publish GitHub Release. Make sure you ran 'gh auth login'."
    }
    Write-Host "==> Release $releaseTitle published with APK!" -ForegroundColor Green
}

Write-Host "==> Sync completed!" -ForegroundColor Green
