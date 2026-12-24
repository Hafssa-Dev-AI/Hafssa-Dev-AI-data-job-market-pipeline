# Data Job Market Pipeline (Morocco)

Automated pipeline that scrapes data job offers and analyzes the skills employers ask for.

## Tech stack
MinIO (data lake) · PySpark (cleaning) · Apache Airflow (orchestration) · Docker Compose

## Architecture
Scraper → MinIO bronze (raw) → PySpark → silver (clean) → gold (analysis-ready)

## Quick start
    git clone git@github.com:Hafssa-Dev-AI/Hafssa-Dev-AI-data-job-market-pipeline.git
    cd Hafssa-Dev-AI-data-job-market-pipeline
    cp .env.example .env        # then fill in your MinIO credentials
    docker compose up -d        # starts MinIO (console: http://localhost:9001)

## Status
Work in progress: Airflow in Docker and the dashboard are coming next.
