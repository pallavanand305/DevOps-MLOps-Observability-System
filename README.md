# DevOps/MLOps Observability System

A Python codebase for an MLOps observability/control-plane style system, with local infrastructure configuration for Postgres, Redis, and Prometheus.

## What it does

- Implements source modules under `src/` (configuration, logging, models, etc.) for an observability/control-plane application.
- Includes local development infrastructure via `docker-compose.yml` (PostgreSQL, Redis, Prometheus).
- Includes project dependencies for API services, monitoring/drift tooling, data quality, AWS/Kubernetes integrations, and testing.

The repository contains the foundation and supporting infrastructure/config for the system; see `src/` for the currently implemented runtime behavior.

## Tech stack

- Python 3.11+ (per README in repo)
- FastAPI / Uvicorn (dependencies)
- PostgreSQL + SQLAlchemy
- Redis
- Prometheus
- Evidently / Great Expectations (dependencies)
- Docker / Docker Compose

## Project layout

- `src/` – application/source modules
- `config.yaml` – system configuration
- `docker-compose.yml` – local infra services
- `prometheus.yml` – Prometheus config
- `requirements.txt`, `environment.yml` – dependencies

## Setup

### Prerequisites

- Python 3.11+
- Docker and Docker Compose

### Install

```bash
python -m venv .venv
# Windows PowerShell
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### Start local infrastructure

```bash
docker compose up -d
```

## Run / Usage

Use the source modules and configuration in `src/` as the entry point for the service/workflows you are developing. The repository currently includes infra and core modules, but no single top-level `main.py` was found at the root.

Example: inspect available modules

```bash
ls src
```

## Tests

```bash
pytest
```
