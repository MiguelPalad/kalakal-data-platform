# Kalakal Retail Data Platform

Containerized local data platform running **Apache Airflow 3.4.0** (`LocalExecutor`), **PostgreSQL 16.4** (separate metadata and warehouse instances), and **Metabase v0.50.25**.

## Prerequisites
* Docker Engine & Docker Compose v2+
* At least 8 GB RAM allocated to Docker

## Quick Start
1. Copy the environment template:
   ```bash
   cp .env.example .env
