# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is an observability stack project focused on building a complete log ingestion and monitoring pipeline for microservice monitoring. The project implements a Kafka-based event streaming architecture with Grafana dashboards and alerting.

## Key Architecture Components

- **Producer**: Python script (`producer.py`) that reads JSON logs and publishes to Kafka topic `ingestion-logs`
- **Kafka**: Event streaming platform for handling log ingestion events
- **Processing Layer**: Consumes Kafka events, parses JSON, and forwards to monitoring solution
- **Grafana**: Dashboard and alerting system for real-time monitoring
- **Docker**: All components run in containerized environment using Docker Compose

## Core Requirements from Project Documentation

Based on `Prompt.md` and `exercice_grafana_pipeline.md`:

1. **File Structure Integrity**: Never rename, modify, or alter any existing file or folder names
2. **Production Standards**: Follow clean code principles, scalability, maintainability, security, and performance optimization
3. **Technology Stack**: Use Python for all Kafka producers/consumers, Docker/Docker Compose for deployment
4. **Cross-Platform**: Solution must work on Windows or Linux Docker hosts

## Log Data Structure

Logs contain these fields: `Etat`, `Source`, `Objet`, `Entreprise`, `Zone`, `Debut`, `Fin`, `Duree secondes`, `cpu_time (sec)`, `memory_used (bytes)`, `Description`

## Grafana Dashboard Specifications

From `dashboard_grafana_ingestion.md`, implement these views:
- **Health Overview**: Success/failure stats, timeline, top sources by duration, recent errors
- **Reliability**: Error rates by source, MTTR, freshness SLO
- **Performance**: Latency percentiles (p50/p95/p99), throughput, CPU/memory metrics
- **Details**: Filterable grid of execution details

## Required Alerting Rules

Implement at least 4 alerts:
1. Critical failure detection (>0 FAILED in 5min)
2. High failure rate (>2% for 15min)
3. Silent source detection (no activity for 75min)
4. Degraded latency (p95 > 2× baseline)

## Email Configuration

Configure alerts to send notifications to `alaaa.mansouriii@gmail.com` for testing purposes.

## Expected Deliverables

When implementing this solution, always create:
- `README.md` with architecture, execution instructions, and proof of functionality
- `Roadmap` file explaining step-by-step solution approach
- Docker configuration files
- Grafana dashboard export (JSON)
- Screenshots of dashboards and alerts

## Development Approach

Always provide production-ready solutions with proper CI/CD pipeline recommendations, orchestrator diagrams, and Kafka event simulation for microservice ingestion, standardization, and application layers.