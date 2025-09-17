# CI/CD Pipeline for Observability Stack

## Project Overview

This document outlines a comprehensive CI/CD strategy for the **Observability Stack v2** project - a Kafka-based log ingestion and monitoring pipeline with Grafana dashboards and alerting.

## Current Architecture

- **Producer**: Python service that reads JSON logs and publishes to Kafka
- **Consumer**: Python service that processes Kafka events and forwards to Loki
- **Infrastructure**: Kafka, Loki, Grafana stack deployed via Docker Compose
- **Monitoring**: Grafana dashboards with real-time metrics and alerting

## Recommended CI/CD Solution: GitHub Actions

### Why GitHub Actions?

1. **Native Integration**: Seamless GitHub repository integration
2. **Docker Support**: Excellent container building and registry integration
3. **Matrix Builds**: Test across multiple environments
4. **Security**: Built-in secrets management and OIDC
5. **Cost Effective**: 2000 free minutes/month for private repos
6. **Ecosystem**: Rich marketplace of pre-built actions

## Pipeline Architecture

```mermaid
graph TD
    A[Git Push] --> B[Trigger CI Pipeline]
    B --> C[Code Quality Gates]
    C --> D[Build & Test]
    D --> E[Security Scanning]
    E --> F[Build Docker Images]
    F --> G[Integration Tests]
    G --> H{Branch?}
    H -->|main| I[Deploy to Staging]
    H -->|feature| J[Deploy to Dev]
    I --> K[Run E2E Tests]
    K --> L[Deploy to Production]
    L --> M[Post-Deploy Monitoring]
```

## Implementation Strategy

### Phase 1: Foundation (Week 1-2)

#### 1.1 Repository Structure
```
observability-stack-v2/
├── .github/
│   ├── workflows/
│   │   ├── ci.yml
│   │   ├── cd-staging.yml
│   │   └── cd-production.yml
│   └── dependabot.yml
├── src/
│   ├── producer/
│   │   ├── producer.py
│   │   ├── requirements.txt
│   │   ├── Dockerfile
│   │   └── tests/
│   └── consumer/
│       ├── consumer.py
│       ├── requirements.txt
│       ├── Dockerfile
│       └── tests/
├── infrastructure/
│   ├── docker-compose.dev.yml
│   ├── docker-compose.staging.yml
│   ├── docker-compose.prod.yml
│   └── k8s/ (for future Kubernetes deployment)
├── monitoring/
│   ├── grafana/
│   ├── loki/
│   └── prometheus/ (future addition)
├── tests/
│   ├── integration/
│   ├── e2e/
│   └── load/
└── scripts/
    ├── deploy.sh
    ├── health-check.sh
    └── rollback.sh
```

#### 1.2 Environment Configuration
```yaml
# .github/workflows/ci.yml
name: Continuous Integration

on:
  push:
    branches: [ main, develop ]
  pull_request:
    branches: [ main ]

env:
  REGISTRY: ghcr.io
  IMAGE_PREFIX: ${{ github.repository }}

jobs:
  code-quality:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - name: Set up Python
        uses: actions/setup-python@v4
        with:
          python-version: '3.11'

      - name: Install dependencies
        run: |
          python -m pip install --upgrade pip
          pip install black flake8 pytest pytest-cov bandit safety

      - name: Code formatting check
        run: black --check --diff src/

      - name: Linting
        run: flake8 src/ --max-line-length=88 --extend-ignore=E203

      - name: Security scan
        run: |
          bandit -r src/
          safety check -r src/producer/requirements.txt
          safety check -r src/consumer/requirements.txt

  test:
    runs-on: ubuntu-latest
    needs: code-quality
    strategy:
      matrix:
        python-version: ['3.11', '3.12']

    steps:
      - uses: actions/checkout@v4

      - name: Set up Python ${{ matrix.python-version }}
        uses: actions/setup-python@v4
        with:
          python-version: ${{ matrix.python-version }}

      - name: Install dependencies
        run: |
          pip install -r src/producer/requirements.txt
          pip install -r src/consumer/requirements.txt
          pip install pytest pytest-cov pytest-mock

      - name: Run unit tests
        run: |
          pytest src/producer/tests/ --cov=src/producer --cov-report=xml
          pytest src/consumer/tests/ --cov=src/consumer --cov-report=xml

      - name: Upload coverage to Codecov
        uses: codecov/codecov-action@v3

  build:
    runs-on: ubuntu-latest
    needs: test
    outputs:
      producer-image: ${{ steps.meta-producer.outputs.tags }}
      consumer-image: ${{ steps.meta-consumer.outputs.tags }}

    steps:
      - uses: actions/checkout@v4

      - name: Set up Docker Buildx
        uses: docker/setup-buildx-action@v3

      - name: Log in to Container Registry
        uses: docker/login-action@v3
        with:
          registry: ${{ env.REGISTRY }}
          username: ${{ github.actor }}
          password: ${{ secrets.GITHUB_TOKEN }}

      - name: Extract metadata (Producer)
        id: meta-producer
        uses: docker/metadata-action@v5
        with:
          images: ${{ env.REGISTRY }}/${{ env.IMAGE_PREFIX }}/producer
          tags: |
            type=ref,event=branch
            type=ref,event=pr
            type=sha,prefix={{branch}}-

      - name: Build and push Producer image
        uses: docker/build-push-action@v5
        with:
          context: ./src/producer
          push: true
          tags: ${{ steps.meta-producer.outputs.tags }}
          labels: ${{ steps.meta-producer.outputs.labels }}
          cache-from: type=gha
          cache-to: type=gha,mode=max

      - name: Extract metadata (Consumer)
        id: meta-consumer
        uses: docker/metadata-action@v5
        with:
          images: ${{ env.REGISTRY }}/${{ env.IMAGE_PREFIX }}/consumer

      - name: Build and push Consumer image
        uses: docker/build-push-action@v5
        with:
          context: ./src/consumer
          push: true
          tags: ${{ steps.meta-consumer.outputs.tags }}
          labels: ${{ steps.meta-consumer.outputs.labels }}

  integration-test:
    runs-on: ubuntu-latest
    needs: build

    steps:
      - uses: actions/checkout@v4

      - name: Start test environment
        run: |
          docker-compose -f infrastructure/docker-compose.test.yml up -d
          sleep 30

      - name: Run integration tests
        run: |
          pytest tests/integration/ -v

      - name: Run health checks
        run: |
          ./scripts/health-check.sh

      - name: Collect logs on failure
        if: failure()
        run: |
          docker-compose -f infrastructure/docker-compose.test.yml logs

      - name: Cleanup
        if: always()
        run: |
          docker-compose -f infrastructure/docker-compose.test.yml down -v
```

### Phase 2: Deployment Automation (Week 3-4)

#### 2.1 Staging Deployment
```yaml
# .github/workflows/cd-staging.yml
name: Deploy to Staging

on:
  push:
    branches: [ main ]
  workflow_run:
    workflows: ["Continuous Integration"]
    types:
      - completed
    branches: [ main ]

jobs:
  deploy-staging:
    runs-on: ubuntu-latest
    if: ${{ github.event.workflow_run.conclusion == 'success' }}
    environment: staging

    steps:
      - uses: actions/checkout@v4

      - name: Deploy to staging
        run: |
          echo "${{ secrets.STAGING_SSH_KEY }}" > staging_key
          chmod 600 staging_key

          ssh -i staging_key -o StrictHostKeyChecking=no \
            ${{ secrets.STAGING_USER }}@${{ secrets.STAGING_HOST }} \
            "cd /opt/observability-stack && \
             git pull origin main && \
             ./scripts/deploy.sh staging"

      - name: Run E2E tests
        run: |
          sleep 60  # Wait for services to be ready
          pytest tests/e2e/ --base-url=https://staging.observability.company.com

      - name: Notify on failure
        if: failure()
        uses: 8398a7/action-slack@v3
        with:
          status: failure
          channel: '#devops-alerts'
        env:
          SLACK_WEBHOOK_URL: ${{ secrets.SLACK_WEBHOOK }}
```

#### 2.2 Production Deployment
```yaml
# .github/workflows/cd-production.yml
name: Deploy to Production

on:
  workflow_run:
    workflows: ["Deploy to Staging"]
    types:
      - completed
    branches: [ main ]

jobs:
  deploy-production:
    runs-on: ubuntu-latest
    if: ${{ github.event.workflow_run.conclusion == 'success' }}
    environment: production

    steps:
      - uses: actions/checkout@v4

      - name: Create deployment
        id: deployment
        uses: actions/github-script@v6
        with:
          script: |
            const deployment = await github.rest.repos.createDeployment({
              owner: context.repo.owner,
              repo: context.repo.repo,
              ref: context.sha,
              environment: 'production',
              description: 'Production deployment'
            });
            return deployment.data.id;

      - name: Blue-Green deployment
        run: |
          ./scripts/deploy.sh production blue-green

      - name: Health check
        run: |
          ./scripts/health-check.sh production

      - name: Update deployment status
        if: always()
        uses: actions/github-script@v6
        with:
          script: |
            await github.rest.repos.createDeploymentStatus({
              owner: context.repo.owner,
              repo: context.repo.repo,
              deployment_id: ${{ steps.deployment.outputs.result }},
              state: '${{ job.status }}' === 'success' ? 'success' : 'failure',
              environment_url: 'https://observability.company.com'
            });
```

### Phase 3: Advanced Features (Week 5-6)

#### 3.1 Security and Compliance
```yaml
# .github/workflows/security.yml
name: Security Scan

on:
  schedule:
    - cron: '0 2 * * *'  # Daily at 2 AM
  push:
    branches: [ main ]

jobs:
  container-security:
    runs-on: ubuntu-latest

    steps:
      - uses: actions/checkout@v4

      - name: Run Trivy vulnerability scanner
        uses: aquasecurity/trivy-action@master
        with:
          image-ref: '${{ env.REGISTRY }}/${{ env.IMAGE_PREFIX }}/producer:latest'
          format: 'sarif'
          output: 'trivy-results.sarif'

      - name: Upload Trivy scan results to GitHub Security tab
        uses: github/codeql-action/upload-sarif@v2
        with:
          sarif_file: 'trivy-results.sarif'

  dependency-review:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/dependency-review-action@v3
```

#### 3.2 Performance Testing
```yaml
# .github/workflows/performance.yml
name: Performance Testing

on:
  schedule:
    - cron: '0 1 * * 1'  # Weekly on Monday at 1 AM

jobs:
  load-test:
    runs-on: ubuntu-latest

    steps:
      - uses: actions/checkout@v4

      - name: Setup K6
        run: |
          sudo apt-key adv --keyserver hkp://keyserver.ubuntu.com:80 --recv-keys C5AD17C747E3415A3642D57D77C6C491D6AC1D69
          echo "deb https://dl.k6.io/deb stable main" | sudo tee /etc/apt/sources.list.d/k6.list
          sudo apt-get update
          sudo apt-get install k6

      - name: Run load tests
        run: |
          k6 run tests/load/producer-load-test.js
          k6 run tests/load/consumer-load-test.js

      - name: Upload performance results
        uses: actions/upload-artifact@v3
        with:
          name: performance-results
          path: results/
```

### Phase 4: Monitoring and Observability (Week 7-8)

#### 4.1 Deployment Monitoring
```bash
#!/bin/bash
# scripts/deploy.sh

set -euo pipefail

ENVIRONMENT=${1:-staging}
DEPLOYMENT_TYPE=${2:-rolling}

echo "Starting $DEPLOYMENT_TYPE deployment to $ENVIRONMENT"

# Pre-deployment health check
echo "Running pre-deployment health checks..."
./scripts/health-check.sh $ENVIRONMENT

# Create backup of current state
echo "Creating backup..."
docker-compose -f infrastructure/docker-compose.$ENVIRONMENT.yml \
  exec grafana grafana-cli admin export-dashboard

# Deploy based on type
case $DEPLOYMENT_TYPE in
  "blue-green")
    echo "Performing blue-green deployment..."
    # Switch traffic to green environment
    # Health check green environment
    # Remove blue environment
    ;;
  "rolling")
    echo "Performing rolling deployment..."
    docker-compose -f infrastructure/docker-compose.$ENVIRONMENT.yml \
      up -d --no-deps --scale producer=2 producer
    sleep 30
    docker-compose -f infrastructure/docker-compose.$ENVIRONMENT.yml \
      up -d --no-deps --scale producer=1 producer
    ;;
esac

# Post-deployment verification
echo "Running post-deployment health checks..."
./scripts/health-check.sh $ENVIRONMENT

# Update monitoring alerts
echo "Updating monitoring configuration..."
curl -X POST $GRAFANA_URL/api/admin/provisioning/dashboards/reload \
  -H "Authorization: Bearer $GRAFANA_API_KEY"

echo "Deployment completed successfully!"
```

#### 4.2 Health Check Script
```bash
#!/bin/bash
# scripts/health-check.sh

ENVIRONMENT=${1:-staging}
MAX_RETRIES=30
RETRY_INTERVAL=10

check_service_health() {
  local service=$1
  local url=$2
  local expected_status=${3:-200}

  echo "Checking $service health..."
  for i in $(seq 1 $MAX_RETRIES); do
    if response=$(curl -s -o /dev/null -w "%{http_code}" "$url"); then
      if [ "$response" -eq "$expected_status" ]; then
        echo "✅ $service is healthy"
        return 0
      fi
    fi
    echo "⏳ Waiting for $service to be ready ($i/$MAX_RETRIES)..."
    sleep $RETRY_INTERVAL
  done

  echo "❌ $service health check failed"
  return 1
}

# Health check configuration
case $ENVIRONMENT in
  "staging")
    GRAFANA_URL="https://staging-grafana.company.com"
    LOKI_URL="https://staging-loki.company.com"
    ;;
  "production")
    GRAFANA_URL="https://grafana.company.com"
    LOKI_URL="https://loki.company.com"
    ;;
esac

# Run health checks
check_service_health "Grafana" "$GRAFANA_URL/api/health"
check_service_health "Loki" "$LOKI_URL/ready"

# Check data flow
echo "Verifying data flow..."
RECENT_LOGS=$(curl -s "$LOKI_URL/loki/api/v1/query?query={service=\"ingestion-microservice\"}&limit=1" | jq '.data.result | length')

if [ "$RECENT_LOGS" -gt 0 ]; then
  echo "✅ Data flow verified"
else
  echo "❌ No recent data found"
  exit 1
fi

echo "🎉 All health checks passed!"
```

## Best Practices Implementation

### 1. Code Quality Standards
```yaml
# .pre-commit-config.yaml
repos:
  - repo: https://github.com/psf/black
    rev: 23.3.0
    hooks:
      - id: black
        language_version: python3.11

  - repo: https://github.com/pycqa/flake8
    rev: 6.0.0
    hooks:
      - id: flake8
        args: [--max-line-length=88, --extend-ignore=E203]

  - repo: https://github.com/pycqa/bandit
    rev: 1.7.5
    hooks:
      - id: bandit
        args: [-r, src/]

  - repo: https://github.com/hadolint/hadolint
    rev: v2.12.0
    hooks:
      - id: hadolint-docker
```

### 2. Environment Management
```yaml
# infrastructure/docker-compose.prod.yml
version: '3.8'

services:
  producer:
    image: ghcr.io/company/observability-stack/producer:${VERSION}
    environment:
      - KAFKA_BOOTSTRAP_SERVERS=${KAFKA_SERVERS}
      - LOG_LEVEL=INFO
      - METRICS_ENABLED=true
    deploy:
      replicas: 2
      resources:
        limits:
          memory: 512M
          cpus: '0.5'
        reservations:
          memory: 256M
          cpus: '0.25'
    healthcheck:
      test: ["CMD", "python", "-c", "import requests; requests.get('http://localhost:8080/health')"]
      interval: 30s
      timeout: 10s
      retries: 3
      start_period: 60s

  consumer:
    image: ghcr.io/company/observability-stack/consumer:${VERSION}
    environment:
      - KAFKA_BOOTSTRAP_SERVERS=${KAFKA_SERVERS}
      - LOKI_URL=${LOKI_URL}
      - LOG_LEVEL=INFO
    deploy:
      replicas: 3
    depends_on:
      - kafka
      - loki
```

### 3. Security Configuration
```yaml
# .github/workflows/security-policy.yml
permissions:
  contents: read
  security-events: write
  actions: read

env:
  # Use GitHub's OIDC for cloud authentication
  ACTIONS_ALLOW_UNSECURE_COMMANDS: false
  ACTIONS_RUNNER_DEBUG: false

jobs:
  security-scan:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
        with:
          token: ${{ secrets.GITHUB_TOKEN }}
          persist-credentials: false

      - name: Configure AWS credentials
        uses: aws-actions/configure-aws-credentials@v4
        with:
          role-to-assume: ${{ secrets.AWS_ROLE_ARN }}
          aws-region: us-west-2
          role-session-name: GitHubActions
```

## Rollout Timeline

### Week 1-2: Foundation
- [ ] Set up GitHub Actions workflows
- [ ] Implement code quality gates
- [ ] Create Docker build pipeline
- [ ] Set up container registry

### Week 3-4: Deployment
- [ ] Configure staging environment
- [ ] Implement blue-green deployment
- [ ] Set up production deployment
- [ ] Create rollback procedures

### Week 5-6: Advanced Features
- [ ] Implement security scanning
- [ ] Set up performance testing
- [ ] Configure dependency updates
- [ ] Add compliance reporting

### Week 7-8: Monitoring & Optimization
- [ ] Set up deployment monitoring
- [ ] Implement alerting
- [ ] Optimize build times
- [ ] Documentation and training

## Success Metrics

### Pipeline Performance
- **Build Time**: < 10 minutes
- **Deployment Time**: < 5 minutes
- **Test Coverage**: > 80%
- **Security Scan**: 0 critical vulnerabilities

### Reliability
- **Deployment Success Rate**: > 99%
- **Rollback Time**: < 2 minutes
- **Mean Time to Recovery**: < 15 minutes
- **Change Failure Rate**: < 5%

### Developer Experience
- **Feedback Time**: < 5 minutes for failed builds
- **Documentation Coverage**: 100% of procedures documented
- **Onboarding Time**: < 1 day for new developers

## Tools & Technologies Summary

| Category | Tool | Purpose |
|----------|------|---------|
| **CI/CD Platform** | GitHub Actions | Pipeline orchestration |
| **Container Registry** | GitHub Container Registry | Image storage |
| **Code Quality** | Black, Flake8, Bandit | Formatting, linting, security |
| **Testing** | Pytest, K6 | Unit, integration, load testing |
| **Security** | Trivy, Dependabot | Vulnerability scanning |
| **Monitoring** | Grafana, Loki | Pipeline observability |
| **Communication** | Slack | Team notifications |

## Getting Started

1. **Create the repository structure** as outlined above
2. **Copy the workflow files** to `.github/workflows/`
3. **Configure repository secrets** for deployment
4. **Set up environments** in GitHub repository settings
5. **Create your first pull request** to test the pipeline

This CI/CD strategy provides a robust, scalable foundation for your observability stack project, ensuring high-quality deployments with comprehensive monitoring and rapid feedback loops.