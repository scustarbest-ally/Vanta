param(
    [string]$Message = "chore: sync Vanta updates",
    [string]$Tag = ""
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

if (-not (Test-Path ".git")) {
    Write-Error "当前目录尚未初始化 Git 仓库，请先运行 git init。"
}

Write-Host "==> 检查工作区变更..." -ForegroundColor Cyan
git status --short

Write-Host "==> 暂存变更文件..." -ForegroundColor Cyan
git add .

$pending = git status --porcelain
if (-not $pending) {
    Write-Host "没有检测到新变更，无需提交。" -ForegroundColor Yellow
} else {
    Write-Host "==> 提交变更: $Message" -ForegroundColor Cyan
    git commit -m $Message
}

if ($Tag) {
    $exists = git tag -l $Tag
    if (-not $exists) {
        Write-Host "==> 创建版本标签: $Tag" -ForegroundColor Cyan
        git tag -a $Tag -m $Message
    } else {
        Write-Host "标签 $Tag 已存在，跳过创建。" -ForegroundColor Yellow
    }
}

Write-Host "==> 推送到 GitHub (main)..." -ForegroundColor Cyan
git push -u origin main

if ($Tag) {
    Write-Host "==> 推送版本标签 $Tag..." -ForegroundColor Cyan
    git push origin $Tag
}

Write-Host "==> 同步完成！" -ForegroundColor Green
