$ErrorActionPreference = "Stop"

if (-not (Test-Path ".env")) {
    Copy-Item ".env.example" ".env"
    Write-Host "Created .env from .env.example. Add your Finnhub API key and verify AWS_REGION." -ForegroundColor Yellow
}

Write-Host "Checking Docker..." -ForegroundColor Cyan
docker version
Write-Host "Checking AWS profile..." -ForegroundColor Cyan
aws sts get-caller-identity --profile real-ecommerce
Write-Host "Checking S3 bucket location..." -ForegroundColor Cyan
aws s3api get-bucket-location --bucket dani-stock-pipeline-data --profile real-ecommerce
Write-Host "Checks completed. Review .env, then run: docker compose build" -ForegroundColor Green
