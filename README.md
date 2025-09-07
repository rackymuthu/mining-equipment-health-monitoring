# Real-Time Predictive Maintenance for Mining Equipment

A comprehensive IoT-based predictive maintenance system for mining equipment that uses real-time sensor data, machine learning, and streaming analytics to prevent equipment failures and optimize maintenance schedules.

## 🎯 Business Impact

- **Reduced Downtime**: Early anomaly detection prevents unexpected machine breakdowns
- **Cost Savings**: Optimized maintenance schedules cut unnecessary servicing costs  
- **Improved Safety**: Real-time detection of hazardous conditions reduces accident risk
- **Data-Driven Decisions**: Historical trend analysis helps in equipment lifecycle planning

## 🏗️ System Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   IoT Sensors   │───▶│  Kafka Stream   │───▶│  Data Quality   │
│  (Equipment)    │    │   Processing    │    │   Validation    │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                                                        │
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Dashboard     │◀───│   REST API      │◀───│   InfluxDB      │
│  Monitoring     │    │   (FastAPI)     │    │ Time-Series DB  │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                                │                       │
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│  ETL Pipeline   │◀───│  ML Anomaly     │◀───│  Spark/Flink    │
│ (Data Warehouse)│    │   Detection     │    │   Processing    │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

## 🚀 Quick Start

### Prerequisites

- Docker & Docker Compose
- Python 3.8+
- Git

### 1. Clone and Setup

```bash
git clone <repository-url>
cd "Real-Time Predictive Maintenance for Mining Equipment"

# Install Python dependencies
pip install -r requirements.txt
```

### 2. Start Infrastructure Services

```bash
# Start Kafka, InfluxDB, MongoDB, Redis, Grafana
docker-compose up -d

# Wait for services to be ready (30-60 seconds)
docker-compose ps
```

### 3. Start the Complete System

```bash
# Start all system components
python scripts/start_system.py --monitor

# Or start individual components:
python scripts/start_system.py        # Start once
python scripts/start_system.py --stop # Stop all services
```

### 4. Access the System

- **Dashboard**: http://localhost:8080/dashboard.html
- **REST API**: http://localhost:8000
- **API Documentation**: http://localhost:8000/docs
- **InfluxDB UI**: http://localhost:8086 (admin/password123)
- **Grafana**: http://localhost:3000 (admin/admin123)

## 📊 Key Features

### Real-Time Data Processing
- **IoT Sensor Simulation**: Generates realistic sensor data for 100+ pieces of equipment
- **Kafka Streaming**: High-throughput data ingestion (10-second intervals)
- **Data Quality Validation**: Schema validation, outlier detection, completeness checks

### Machine Learning & Analytics
- **Ensemble Anomaly Detection**: Isolation Forest, DBSCAN, Random Forest
- **Feature Engineering**: 50+ engineered features from raw sensor data
- **Predictive Models**: Equipment failure prediction and maintenance scheduling

### Monitoring & Alerting
- **Real-Time Dashboard**: Equipment status, alerts, system health
- **WebSocket Updates**: Live data streaming to dashboard
- **Multi-Level Alerts**: Info, Warning, Critical with automated notifications

### Data Pipeline & ETL
- **Time-Series Storage**: InfluxDB for high-performance sensor data storage
- **ETL Framework**: Automated data transformation and warehouse integration
- **Data Quality Monitoring**: Continuous validation with quality scoring

## 🔧 System Components

### Data Ingestion
- `src/data_ingestion/sensor_simulator.py` - IoT sensor data simulation
- `src/data_ingestion/kafka_producer.py` - Kafka producer for streaming

### Data Processing  
- `src/data_processing/kafka_consumer.py` - Real-time stream processing
- `src/data_quality/schema_validator.py` - Data quality validation

### Storage & Analytics
- `src/storage/influxdb_client.py` - Time-series database client
- `src/ml_models/anomaly_detection.py` - ML models for anomaly detection

### API & Monitoring
- `src/api/main.py` - FastAPI REST service
- `src/monitoring/dashboard.html` - Real-time monitoring dashboard

### ETL & Pipeline
- `src/etl/data_pipeline.py` - ETL framework for data warehouse integration

## 📈 Equipment Types & Sensors

The system monitors 4 types of mining equipment with comprehensive sensor coverage:

### Excavators (25 units)
- Temperature, Vibration, Hydraulic Pressure
- Engine RPM, Oil Pressure, Fuel Level
- GPS Location, Operating Hours, Load Weight

### Drilling Rigs (15 units)  
- High-vibration monitoring, Hydraulic systems
- Engine performance, Drilling load analysis

### Trucks (40 units)
- Fleet tracking, Fuel optimization
- Engine diagnostics, Load monitoring

### Conveyor Belts (20 units)
- Continuous operation monitoring
- Belt tension, Motor performance

## 🤖 Machine Learning Models

### Anomaly Detection Ensemble
1. **Isolation Forest**: Unsupervised outlier detection
2. **DBSCAN Clustering**: Density-based anomaly identification  
3. **Random Forest**: Supervised classification using equipment status

### Feature Engineering
- **Time-based features**: Hour, day of week, shift patterns
- **Rolling statistics**: Moving averages, standard deviations (5, 10, 20 windows)
- **Derived features**: Temperature/pressure ratios, rate of change
- **Lag features**: Historical values for trend analysis

## 📊 API Endpoints

### Equipment Management
- `GET /api/v1/equipment` - List all equipment
- `GET /api/v1/equipment/{id}` - Equipment details
- `GET /api/v1/equipment/{id}/sensor-data` - Historical sensor data
- `GET /api/v1/equipment/{id}/statistics` - Statistical summaries

### Anomaly Detection
- `POST /api/v1/anomaly-detection/predict` - Predict anomalies
- `GET /api/v1/alerts` - Active alerts and warnings

### Data Quality
- `POST /api/v1/data-quality/validate` - Validate sensor data
- `GET /api/v1/data-quality/stats` - Quality statistics

### System Monitoring
- `GET /api/v1/system/health` - System health status
- `GET /api/v1/dashboard/summary` - Dashboard summary data
- `WebSocket /ws/realtime` - Real-time data streaming

## 🔍 Data Quality Framework

### Validation Rules
- **Schema Validation**: Pydantic models with type checking
- **Business Rules**: Equipment-specific sensor ranges
- **Completeness**: Missing value detection and handling
- **Consistency**: Cross-field validation and logical checks

### Quality Metrics
- **Validation Rate**: Percentage of valid records
- **Error Classification**: Warning vs Critical errors
- **Field-Level Tracking**: Error patterns by sensor type
- **Trend Analysis**: Quality degradation over time

## 🛠️ Configuration

### Environment Variables (config.env)
```bash
# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_SENSOR_TOPIC=mining-sensor-data

# InfluxDB Configuration  
INFLUXDB_URL=http://localhost:8086
INFLUXDB_TOKEN=mining-token-123

# ML Model Configuration
ANOMALY_THRESHOLD=0.8
MODEL_UPDATE_INTERVAL=3600

# Data Quality Configuration
MAX_MISSING_VALUES_PERCENT=5.0
DATA_QUALITY_CHECK_INTERVAL=60
```

## 📋 Deployment

### Production Deployment
1. **Infrastructure**: Use managed Kafka (Confluent Cloud), InfluxDB Cloud
2. **Scaling**: Horizontal scaling of Kafka consumers and API instances
3. **Security**: TLS encryption, API authentication, network security
4. **Monitoring**: Prometheus/Grafana for system metrics

### Docker Production Build
```bash
# Build production images
docker build -t mining-maintenance-api -f Dockerfile.api .
docker build -t mining-maintenance-worker -f Dockerfile.worker .

# Deploy with production compose
docker-compose -f docker-compose.prod.yml up -d
```

## 📊 Performance Metrics

### System Capacity
- **Data Ingestion**: 10,000+ sensor readings per minute
- **Processing Latency**: <5 seconds end-to-end
- **Storage**: 1M+ data points per day
- **API Response**: <200ms average response time

### Reliability
- **Uptime**: 99.9% availability target
- **Data Quality**: 95%+ validation rate
- **Fault Tolerance**: Automatic failover and recovery

## 🔧 Development

### Project Structure
```
├── src/
│   ├── data_ingestion/     # Kafka producers, sensor simulation
│   ├── data_processing/    # Stream processing, consumers
│   ├── data_quality/       # Validation, quality checks
│   ├── ml_models/          # Anomaly detection, ML pipeline
│   ├── storage/            # Database clients, data access
│   ├── api/                # REST API, WebSocket endpoints
│   ├── etl/                # ETL pipeline, data transformation
│   └── monitoring/         # Dashboard, visualization
├── scripts/                # Deployment, management scripts
├── tests/                  # Unit and integration tests
├── config/                 # Configuration files
└── docker-compose.yml      # Infrastructure services
```

### Running Tests
```bash
# Unit tests
pytest tests/unit/

# Integration tests  
pytest tests/integration/

# Load tests
pytest tests/load/
```

### Code Quality
```bash
# Linting
flake8 src/
black src/

# Type checking
mypy src/
```

## 📚 Documentation

- [API Documentation](http://localhost:8000/docs) - Interactive API docs
- [System Architecture](docs/architecture.md) - Detailed system design
- [ML Models Guide](docs/ml_models.md) - Machine learning implementation
- [Deployment Guide](docs/deployment.md) - Production deployment

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit changes (`git commit -m 'Add amazing feature'`)
4. Push to branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🆘 Support

- **Issues**: GitHub Issues for bug reports and feature requests
- **Documentation**: Comprehensive docs in `/docs` directory
- **Community**: Discussions and Q&A in GitHub Discussions

## 🎯 Roadmap

### Phase 1 (Current)
- ✅ Real-time data ingestion and processing
- ✅ Anomaly detection and alerting
- ✅ Basic dashboard and monitoring

### Phase 2 (Upcoming)
- 🔄 Advanced ML models (LSTM, Transformers)
- 🔄 Mobile app for field technicians
- 🔄 Integration with CMMS systems

### Phase 3 (Future)
- 📋 Computer vision for equipment inspection
- 📋 Digital twin modeling
- 📋 Autonomous maintenance scheduling

---

**Built with ❤️ for the mining industry to create safer, more efficient operations through predictive maintenance.**
