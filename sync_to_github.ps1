param(
    [string]$Message = "chore: sync Vanta updates",
    [string]$Tag = ""
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

if (-not (Test-Path ".git")) {
    Write-Error "Git repository not initialized in current folder. Run 'git init' first."
}

Write-Host "==> Checking workspace changes..." -ForegroundColor Cyan
git status --short

Write-Host "==> Staging changes..." -ForegroundColor Cyan
git add .

$pending = git status --porcelain
if (-not $pending) {
    Write-Host "No new changes to commit." -ForegroundColor Yellow
} else {
    Write-Host "==> Committing: $Message" -ForegroundColor Cyan
    git commit -m $Message
}

if ($Tag) {
    $exists = git tag -l $Tag
    if (-not $exists) {
        Write-Host "==> Creating tag: $Tag" -ForegroundColor Cyan
        git tag -a $Tag -m $Message
    } else {
        Write-Host "Tag $Tag already exists, skipping." -ForegroundColor Yellow
    }
}

Write-Host "==> Pushing to GitHub (main)..." -ForegroundColor Cyan
git push -u origin main

if ($Tag) {
    Write-Host "==> Pushing tag $Tag..." -ForegroundColor Cyan
    git push origin $Tag
}

Write-Host "==> Sync completed!" -ForegroundColor Green
