# Credit Bureau OLTP POC - Quick Start Guide

## 🚀 Getting Started in 5 Minutes

### Prerequisites
- Docker and Docker Compose installed
- Python 3.11+
- 8GB RAM minimum
- 10GB disk space

### Step 1: Clone and Setup

```bash
# Clone the repository
git clone https://github.com/yourusername/credit-bureau-oltp-poc.git
cd credit-bureau-oltp-poc

# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

### Step 2: Start Infrastructure

```bash
# Start all services
cd docker
docker-compose up -d

# Wait for services to be healthy (30-60 seconds)
docker-compose ps
```

Services will be available at:
- PostgreSQL: `localhost:5432`
- PgBouncer: `localhost:6432`
- Redis: `localhost:6379`
- Airflow: `http://localhost:8080`
- Grafana: `http://localhost:3000`
- Prometheus: `http://localhost:9090`
- MinIO: `http://localhost:9001`

### Step 3: Initialize Database

```bash
# Database is auto-initialized via Docker
# Verify connection
docker exec -it credit_bureau_postgres psql -U creditbureau -d credit_oltp -c "\dt core.*"
```

### Step 4: Run Example Workflow

```bash
# Run the end-to-end demonstration
python examples/end_to_end_flow.py
```

This will:
1. Create database schema
2. Register a data furnisher (ABC Bank)
3. Create a consumer profile (John Doe)
4. Ingest account data
5. Add payment history
6. Calculate credit score
7. Generate credit report
8. Demonstrate CDC

Expected output:
```
Credit Score: 742 (Good)
Total Accounts: 2
Report Generated: Yes
```

### Step 5: Explore Airflow DAGs

```bash
# Access Airflow UI
open http://localhost:8080

# Default credentials
# Username: admin
# Password: admin
```

Available DAGs:
- `daily_credit_update` - Daily data ingestion from furnishers
- `ondemand_credit_report` - Real-time credit report generation
- `monthly_score_calculation` - Monthly score recalculation
- `quarterly_analytics` - Quarterly portfolio analysis

### Step 6: Monitor with Grafana

```bash
# Access Grafana
open http://localhost:3000

# Default credentials
# Username: admin
# Password: admin
```

## 📊 Key Features to Explore

### 1. Metro 2 Format Parsing
```python
from src.ingestion.metro2_parser import Metro2Parser

parser = Metro2Parser()
records = parser.parse_file('data/metro2_sample.txt')
```

### 2. Credit Score Calculation
```python
from src.scoring.credit_score_engine import CreditScoreEngine

engine = CreditScoreEngine()
score = engine.calculate_score(accounts, inquiries, public_records)
print(f"Credit Score: {score.score}")
```

### 3. OLTP Transactions
```python
from src.database.repositories import AccountRepository

repo = AccountRepository(session)
account = repo.upsert_account(consumer_id, account_data)
```

## 🔧 Configuration

### Database Connection
Edit `config/database.yaml`:
```yaml
postgres:
  host: localhost
  port: 5432
  database: credit_oltp
  user: creditbureau
  password: secure_password
  pool_size: 25
```

### Airflow Settings
Edit `config/airflow.cfg` or set environment variables:
```bash
AIRFLOW__CORE__EXECUTOR=LocalExecutor
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://...
```

## 🧪 Running Tests

```bash
# Unit tests
pytest tests/unit -v

# Integration tests
pytest tests/integration -v

# Performance tests
python tests/performance/load_test.py

# Coverage report
pytest --cov=src tests/
```

## 📈 Performance Benchmarks

Run benchmarks to verify system performance:

```bash
python scripts/benchmark.py
```

Expected results:
- Single account insert: < 5ms
- Batch load (100K): < 60 seconds
- Credit score calculation: < 30ms
- On-demand report: < 200ms

## 🐛 Troubleshooting

### PostgreSQL won't start
```bash
docker-compose logs postgres
# Check port 5432 is available
lsof -i :5432
```

### Airflow webserver not accessible
```bash
docker-compose logs airflow-webserver
# Wait for health check to pass
docker-compose ps
```

### Database connection errors
```bash
# Test connection
psql postgresql://creditbureau:secure_password@localhost:5432/credit_oltp
```

### Reset everything
```bash
# Stop and remove all containers
docker-compose down -v

# Restart fresh
docker-compose up -d
python scripts/init_database.py
```

## 📚 Next Steps

1. **Load Sample Data**
   ```bash
   python scripts/load_sample_data.py --consumers 10000
   ```

2. **Run Daily Update DAG**
   - Go to Airflow UI
   - Enable `daily_credit_update` DAG
   - Trigger manually or wait for schedule

3. **Generate Reports**
   ```bash
   python examples/generate_reports.py --consumer-id <uuid>
   ```

4. **Monitor Performance**
   - Check Grafana dashboards
   - Review Prometheus metrics
   - Analyze query performance

## 🔐 Security Notes

**Important**: This is a POC for demonstration purposes.

For production use:
- Change all default passwords
- Enable SSL/TLS for all connections
- Implement proper authentication
- Use secrets management (Vault, AWS Secrets Manager)
- Enable audit logging
- Implement rate limiting
- Add IP whitelisting
- Enable encryption at rest

## 📞 Support

For questions or issues:
- Check documentation in `docs/`
- Review examples in `examples/`
- Open an issue on GitHub

## 🎓 Learning Resources

- [Architecture Deep Dive](docs/architecture.md)
- [Data Model Guide](docs/data_model.md)
- [API Reference](docs/api_reference.md)
- [Operations Manual](docs/operations.md)

---

**Built with ❤️ to demonstrate enterprise-grade data engineering**
