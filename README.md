# Observability Stack v2 - Log Ingestion and Monitoring Pipeline

## Introduction

This project implements a production-ready observability stack for monitoring microservice log ingestion pipelines. The solution provides real-time monitoring, alerting, and visualization of log ingestion processes using a modern event-driven architecture.

## Architecture

The solution follows a modern observability architecture:

### Implementation Approach

**Dual Pipeline Implementation:**
```
JSON Logs → Kafka Producer → Kafka Topic → Python Consumer → Loki → Grafana (Primary)
JSON Logs → Promtail → Loki → Grafana (Secondary/Demonstration)
```

The project now includes **both approaches** running simultaneously:

**Primary: Python Consumer Pipeline (Recommended)**
- **Better Performance**: Direct API calls to Loki with custom processing
- **Enhanced Control**: Custom JSON parsing and label extraction in Python
- **Real-time Processing**: Immediate event processing from Kafka streams
- **Error Handling**: Robust retry logic and error management
- **Metrics Integration**: Built-in processing metrics and monitoring
- **Service Label**: `service="ingestion-microservice"`

**Secondary: Promtail Pipeline (For Demonstration)**
- **File-based Monitoring**: Reads logs.json directly for demonstration
- **Standard Log Shipping**: Uses Grafana's native log shipping solution
- **Simplified Configuration**: JSON parsing with basic label extraction
- **Service Label**: `service="ingestion-microservice-promtail"`

Both pipelines feed into the same Loki instance, allowing comparison of approaches.

```
Logs.json → Python Producer → Kafka → Python Consumer → Loki → Grafana (Dashboard + Alerts) → Email Notifications
```

### Key Components

- **Kafka**: Event streaming platform for reliable message delivery
- **Python Producer**: Reads log files and publishes enhanced events to Kafka
- **Python Consumer**: Processes Kafka events and forwards to Loki
- **Loki**: Log aggregation system optimized for Grafana
- **Grafana**: Visualization and alerting platform
- **Docker Compose**: Container orchestration for all services

### Enhanced Event Structure

Original log events are enhanced with:
- Unique event IDs and timestamps
- Structured execution details
- Performance metrics (duration, CPU, memory)
- Labels for efficient querying and alerting
- Metadata for monitoring and troubleshooting

## Prerequisites

- Docker and Docker Compose installed
- At least 4GB RAM available for containers
- Ports 3000 (Grafana), 3100 (Loki), 9092 (Kafka), 9080 (Promtail) available
- Email configuration for SMTP notifications (optional)

## Setup Instructions

### 1. Clone and Prepare

```bash
# Navigate to project directory
cd observability-stack-v2

# Ensure logs.json file exists (sample data or your own)
ls logs.json
```

### 2. Configure Email Notifications (Optional)

Edit `docker-compose.yml` to configure SMTP settings:

```yaml
environment:
  - GF_SMTP_ENABLED=true
  - GF_SMTP_HOST=smtp.gmail.com:587
  - GF_SMTP_USER=your-email@gmail.com
  - GF_SMTP_PASSWORD=your-app-password
  - GF_SMTP_FROM_ADDRESS=your-email@gmail.com
```

### 3. Start the Stack

```bash
# Start all services
docker-compose up -d

# Monitor startup logs
docker-compose logs -f
```

### 4. Verify Services

Check that all services are running:

```bash
docker-compose ps
```

Expected services:
- zookeeper (port 2181)
- kafka (port 9092)
- loki (port 3100)
- grafana (port 3000)
- log-producer
- log-consumer

## Execution

### Manual Producer Execution

```bash
# Run producer manually
python producer.py

# Or inside Docker
docker-compose exec producer python producer.py
```

### Access Grafana Dashboard

1. Open http://localhost:3000
2. Login with admin/admin
3. Navigate to "Microservice Ingestion Monitoring" dashboard

### View Kafka Topics

```bash
# List topics
docker-compose exec kafka kafka-topics --list --bootstrap-server kafka:29092

# View messages
docker-compose exec kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic ingestion-logs --from-beginning
```

### Check Loki Logs

```bash
# Query Loki directly
curl -G -s "http://localhost:3100/loki/api/v1/query" --data-urlencode 'query={service="ingestion-microservice"}'
```

## Dashboard Features

### Health Overview
- Execution status timeline (Success/Failed)
- Real-time failure rate percentage
- P95 duration metrics
- Recent error details
- Maximum memory usage tracking

### Performance Metrics
- Duration percentiles (P50, P95, P99)
- Memory usage by source
- CPU utilization trends
- Throughput measurements

### Source Details
- Filterable execution details table
- Source-specific performance metrics
- Company and zone breakdowns
- Full event history and context

## Alerting Rules

The system includes 7 pre-configured alerts:

1. **Critical Failure Detection**: Triggers on any failed ingestion (>0 failures in 5min)
2. **High Failure Rate**: Alerts when failure rate >2% over 15min
3. **Silent Source**: Detects sources with no activity for 75min
4. **Degraded Latency**: P95 duration >2x baseline over 15min
5. **High Memory Usage**: P95 memory >150MB over 15min
6. **High CPU Usage**: P95 CPU >60s over 15min
7. **Object Error Burst**: >3 errors for same object in 10min

All alerts automatically send notifications to `alaaa.mansouriii@gmail.com`.

## Monitoring and Troubleshooting

### Service Health Checks

```bash
# Check all container status
docker-compose ps

# View service logs
docker-compose logs grafana
docker-compose logs loki
docker-compose logs kafka
docker-compose logs producer
docker-compose logs consumer
docker-compose logs promtail
```

### Data Source Verification

```bash
# Query Python consumer data (primary pipeline)
curl -G "http://localhost:3100/loki/api/v1/query" \
  --data-urlencode 'query={service="ingestion-microservice"}' \
  --data-urlencode 'limit=5'

# Query Promtail data (secondary pipeline)
curl -G "http://localhost:3100/loki/api/v1/query" \
  --data-urlencode 'query={service="ingestion-microservice-promtail"}' \
  --data-urlencode 'limit=5'

# Check Promtail metrics
curl "http://localhost:9080/metrics"
```

### Common Issues

**Kafka Connection Issues**:
```bash
# Verify Kafka is accessible
docker-compose exec kafka kafka-broker-api-versions --bootstrap-server kafka:29092
```

**Loki Not Receiving Data**:
```bash
# Check consumer logs
docker-compose logs consumer

# Verify Loki endpoint
curl http://localhost:3100/ready
```

**Grafana Dashboard Not Loading**:
```bash
# Check Grafana logs
docker-compose logs grafana

# Verify data source connection in Grafana UI
```

### Performance Tuning

For production environments:
- Increase Kafka partitions for higher throughput
- Configure Loki retention policies
- Set up Grafana high availability
- Implement proper backup strategies
- Configure persistent volumes for data

## Scaling Considerations

### Horizontal Scaling
- Multiple producer instances for different log sources
- Consumer group scaling for parallel processing
- Kafka partition increase for better distribution
- Load balancing for Grafana instances

### Vertical Scaling
- Increase memory allocation for Loki
- CPU optimization for Kafka brokers
- SSD storage for better I/O performance
- Network bandwidth optimization

## Security

- All services communicate within Docker network
- Grafana admin credentials should be changed
- SMTP credentials stored as environment variables
- Consider TLS/SSL for production deployments
- Implement proper firewall rules

## Maintenance

### Regular Tasks
- Monitor disk space for log retention
- Update Docker images for security patches
- Review and tune alerting thresholds
- Backup Grafana dashboards and configurations
- Monitor resource utilization trends

### Log Rotation
- Configure Loki retention policies
- Implement log archiving strategies
- Monitor storage growth patterns
- Set up automated cleanup procedures

## Proof of Functionality

After deployment, verify functionality:

1. **Data Flow**: Check Kafka messages → Loki logs → Grafana panels
2. **Alerting**: Trigger test alerts by stopping services
3. **Dashboard**: Verify all panels display data correctly
4. **Email Notifications**: Test alert delivery to configured email
5. **Performance**: Validate metrics accuracy against source data

## Support

For issues or questions:
- Check service logs: `docker-compose logs [service-name]`
- Verify network connectivity between services
- Review Grafana data source configuration
- Validate Kafka topic creation and message flow
- Confirm Loki ingestion endpoint accessibility

## Deliverables & Project Files

### Core Implementation Files
- **`producer.py`** - Python Kafka producer that reads logs.json and publishes events
- **`consumer.py`** - Python Kafka consumer that processes events and sends to Loki
- **`docker-compose.yml`** - Complete infrastructure deployment configuration
- **`logs.json`** - Sample log data for testing the pipeline

### Configuration Files
- **`loki-config.yaml`** - Loki configuration for log storage and querying
- **`promtail-config.yml`** - Promtail configuration (active secondary pipeline)
- **`grafana/provisioning/`** - Grafana provisioning configs (datasources, dashboards, alerts)

### Monitoring & Dashboards
- **`grafana/dashboards/ingestion-monitoring.json`** - Complete Grafana dashboard export
- **`dashboard_grafana_ingestion.md`** - Dashboard specifications and KPIs
- **Screenshots** - Dashboard and alert visualization proofs

### Documentation
- **`README.md`** - Complete setup instructions and architecture documentation
- **`CICD.md`** - Comprehensive CI/CD pipeline recommendations
- **`CLAUDE.md`** - Project context and development guidelines
- **`Roadmap`** - Step-by-step implementation approach

### Development Support
- **`Dockerfile.producer`** & **`Dockerfile.consumer`** - Container build configurations
- **`exercice_grafana_pipeline.md`** - Original exercise requirements
- **`Prompt.md`** - Project context and specifications

## Production Readiness

This solution includes:
- ✅ Containerized deployment with Docker Compose
- ✅ Service health checks and monitoring
- ✅ Persistent data storage volumes
- ✅ Real-time Grafana dashboards
- ✅ Automated alerting with email notifications
- ✅ Error handling and retry logic
- ✅ Performance optimization
- ✅ Security best practices
- ✅ Complete documentation and runbooks
- ✅ CI/CD pipeline recommendations