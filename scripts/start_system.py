#!/usr/bin/env python3
"""
System Startup Script for Mining Equipment Predictive Maintenance
Orchestrates the startup of all system components in the correct order
"""

import os
import sys
import subprocess
import time
import logging
import signal
import argparse
from typing import List, Dict, Optional
from pathlib import Path
import requests
import json

# Add src to path
sys.path.append(str(Path(__file__).parent.parent / 'src'))

from src.storage.influxdb_client import InfluxDBClient
from src.data_ingestion.kafka_producer import StreamingDataPipeline
from src.data_processing.kafka_consumer import SensorDataConsumer

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class SystemOrchestrator:
    """Orchestrates the startup and management of all system components"""
    
    def __init__(self, config_file: str = None):
        self.config_file = config_file or "config.env"
        self.processes = {}
        self.services_status = {}
        self.shutdown_requested = False
        
        # Component startup order
        self.startup_order = [
            'infrastructure',  # Docker services
            'storage',        # InfluxDB setup
            'api',           # REST API
            'data_producer', # Kafka producer
            'data_consumer', # Kafka consumer
            'ml_models',     # ML model training/loading
            'etl',           # ETL jobs
            'monitoring'     # Dashboard
        ]
        
        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        logger.info(f"Received signal {signum}, initiating graceful shutdown...")
        self.shutdown_requested = True
        self.stop_all_services()
        sys.exit(0)
    
    def load_config(self) -> Dict:
        """Load configuration from environment file"""
        config = {}
        if os.path.exists(self.config_file):
            with open(self.config_file, 'r') as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith('#'):
                        key, value = line.split('=', 1)
                        config[key] = value
                        os.environ[key] = value
        return config
    
    def check_docker_services(self) -> bool:
        """Check if Docker services are running"""
        try:
            result = subprocess.run(
                ['docker', 'compose', 'ps', '--services', '--filter', 'status=running'],
                capture_output=True,
                text=True,
                check=True
            )
            
            running_services = result.stdout.strip().split('\n')
            required_services = ['kafka', 'zookeeper', 'influxdb', 'mongodb', 'redis']
            
            for service in required_services:
                if service not in running_services:
                    logger.warning(f"Docker service {service} is not running")
                    return False
            
            logger.info("All Docker services are running")
            return True
            
        except subprocess.CalledProcessError:
            logger.error("Failed to check Docker services")
            return False
    
    def start_docker_services(self) -> bool:
        """Start Docker infrastructure services"""
        logger.info("Starting Docker infrastructure services...")
        
        try:
            # Start services
            subprocess.run(['docker', 'compose', 'up', '-d'], check=True)
            
            # Wait for services to be ready
            logger.info("Waiting for services to be ready...")
            time.sleep(30)
            
            # Check if services are running
            if self.check_docker_services():
                self.services_status['infrastructure'] = 'running'
                return True
            else:
                self.services_status['infrastructure'] = 'failed'
                return False
                
        except subprocess.CalledProcessError as e:
            logger.error(f"Failed to start Docker services: {e}")
            self.services_status['infrastructure'] = 'failed'
            return False
    
    def setup_storage(self) -> bool:
        """Setup and verify storage systems"""
        logger.info("Setting up storage systems...")
        
        try:
            # Setup InfluxDB
            influx_client = InfluxDBClient()
            if influx_client.connect():
                influx_client.create_bucket_if_not_exists()
                influx_client.disconnect()
                logger.info("InfluxDB setup completed")
            else:
                logger.error("Failed to connect to InfluxDB")
                self.services_status['storage'] = 'failed'
                return False
            
            self.services_status['storage'] = 'running'
            return True
            
        except Exception as e:
            logger.error(f"Storage setup failed: {e}")
            self.services_status['storage'] = 'failed'
            return False
    
    def start_api_server(self) -> bool:
        """Start the FastAPI server"""
        logger.info("Starting API server...")
        
        try:
            # Start API server as subprocess
            api_process = subprocess.Popen([
                sys.executable, '-m', 'uvicorn',
                'src.api.main:app',
                '--host', '0.0.0.0',
                '--port', '8000',
                '--reload'
            ])
            
            self.processes['api'] = api_process
            
            # Wait for API to be ready
            time.sleep(10)
            
            # Check if API is responding
            try:
                response = requests.get('http://localhost:8000/api/v1/system/health', timeout=5)
                if response.status_code == 200:
                    logger.info("API server is running and responding")
                    self.services_status['api'] = 'running'
                    return True
                else:
                    logger.error(f"API server returned status {response.status_code}")
                    self.services_status['api'] = 'failed'
                    return False
            except requests.RequestException as e:
                logger.error(f"API server is not responding: {e}")
                self.services_status['api'] = 'failed'
                return False
                
        except Exception as e:
            logger.error(f"Failed to start API server: {e}")
            self.services_status['api'] = 'failed'
            return False
    
    def start_data_producer(self) -> bool:
        """Start the data producer (sensor simulator + Kafka producer)"""
        logger.info("Starting data producer...")
        
        try:
            # Start data producer as subprocess
            producer_process = subprocess.Popen([
                sys.executable, '-c',
                '''
import sys
from pathlib import Path
sys.path.append(str(Path.cwd() / "src"))
from src.data_ingestion.kafka_producer import StreamingDataPipeline

pipeline = StreamingDataPipeline()
pipeline.start(interval=10.0)
                '''
            ])
            
            self.processes['data_producer'] = producer_process
            
            # Give it time to start
            time.sleep(5)
            
            if producer_process.poll() is None:
                logger.info("Data producer started successfully")
                self.services_status['data_producer'] = 'running'
                return True
            else:
                logger.error("Data producer failed to start")
                self.services_status['data_producer'] = 'failed'
                return False
                
        except Exception as e:
            logger.error(f"Failed to start data producer: {e}")
            self.services_status['data_producer'] = 'failed'
            return False
    
    def start_data_consumer(self) -> bool:
        """Start the data consumer"""
        logger.info("Starting data consumer...")
        
        try:
            # Start data consumer as subprocess
            consumer_process = subprocess.Popen([
                sys.executable, '-c',
                '''
import sys
from pathlib import Path
sys.path.append(str(Path.cwd() / "src"))
from src.data_processing.kafka_consumer import SensorDataConsumer

consumer = SensorDataConsumer()
consumer.start_consuming()
                '''
            ])
            
            self.processes['data_consumer'] = consumer_process
            
            # Give it time to start
            time.sleep(5)
            
            if consumer_process.poll() is None:
                logger.info("Data consumer started successfully")
                self.services_status['data_consumer'] = 'running'
                return True
            else:
                logger.error("Data consumer failed to start")
                self.services_status['data_consumer'] = 'failed'
                return False
                
        except Exception as e:
            logger.error(f"Failed to start data consumer: {e}")
            self.services_status['data_consumer'] = 'failed'
            return False
    
    def setup_ml_models(self) -> bool:
        """Setup and train ML models"""
        logger.info("Setting up ML models...")
        
        try:
            # Check if models exist
            models_dir = Path("models")
            if not models_dir.exists():
                logger.info("Training new ML models...")
                
                # Train models (simplified - in production you'd have proper training data)
                train_process = subprocess.Popen([
                    sys.executable, '-c',
                    '''
import sys
from pathlib import Path
sys.path.append(str(Path.cwd() / "src"))
from src.ml_models.anomaly_detection import main

main()
                    '''
                ])
                
                train_process.wait()
                
                if train_process.returncode == 0:
                    logger.info("ML models trained successfully")
                else:
                    logger.warning("ML model training completed with warnings")
            else:
                logger.info("Using existing ML models")
            
            self.services_status['ml_models'] = 'running'
            return True
            
        except Exception as e:
            logger.error(f"ML model setup failed: {e}")
            self.services_status['ml_models'] = 'failed'
            return False
    
    def start_etl_jobs(self) -> bool:
        """Start ETL jobs"""
        logger.info("Starting ETL jobs...")
        
        try:
            # Start ETL scheduler as subprocess
            etl_process = subprocess.Popen([
                sys.executable, '-c',
                '''
import sys
from pathlib import Path
sys.path.append(str(Path.cwd() / "src"))
from src.etl.data_pipeline import create_sample_pipeline
import time

pipeline = create_sample_pipeline()
while True:
    pipeline.run_all_jobs()
    time.sleep(3600)  # Run every hour
                '''
            ])
            
            self.processes['etl'] = etl_process
            
            # Give it time to start
            time.sleep(3)
            
            if etl_process.poll() is None:
                logger.info("ETL jobs started successfully")
                self.services_status['etl'] = 'running'
                return True
            else:
                logger.error("ETL jobs failed to start")
                self.services_status['etl'] = 'failed'
                return False
                
        except Exception as e:
            logger.error(f"Failed to start ETL jobs: {e}")
            self.services_status['etl'] = 'failed'
            return False
    
    def start_monitoring(self) -> bool:
        """Start monitoring dashboard"""
        logger.info("Starting monitoring dashboard...")
        
        try:
            # Copy dashboard to web server location or start simple HTTP server
            dashboard_path = Path("src/monitoring/dashboard.html")
            
            if dashboard_path.exists():
                # Start simple HTTP server for dashboard
                monitoring_process = subprocess.Popen([
                    sys.executable, '-m', 'http.server', '8080',
                    '--directory', 'src/monitoring'
                ])
                
                self.processes['monitoring'] = monitoring_process
                
                time.sleep(3)
                
                if monitoring_process.poll() is None:
                    logger.info("Monitoring dashboard available at http://localhost:8080/dashboard.html")
                    self.services_status['monitoring'] = 'running'
                    return True
                else:
                    logger.error("Failed to start monitoring dashboard")
                    self.services_status['monitoring'] = 'failed'
                    return False
            else:
                logger.error("Dashboard file not found")
                self.services_status['monitoring'] = 'failed'
                return False
                
        except Exception as e:
            logger.error(f"Failed to start monitoring: {e}")
            self.services_status['monitoring'] = 'failed'
            return False
    
    def start_all_services(self) -> bool:
        """Start all system services in the correct order"""
        logger.info("Starting Mining Equipment Predictive Maintenance System...")
        
        # Load configuration
        config = self.load_config()
        logger.info(f"Loaded configuration from {self.config_file}")
        
        success_count = 0
        total_services = len(self.startup_order)
        
        for service in self.startup_order:
            if self.shutdown_requested:
                break
                
            logger.info(f"Starting {service}...")
            
            try:
                if service == 'infrastructure':
                    success = self.start_docker_services()
                elif service == 'storage':
                    success = self.setup_storage()
                elif service == 'api':
                    success = self.start_api_server()
                elif service == 'data_producer':
                    success = self.start_data_producer()
                elif service == 'data_consumer':
                    success = self.start_data_consumer()
                elif service == 'ml_models':
                    success = self.setup_ml_models()
                elif service == 'etl':
                    success = self.start_etl_jobs()
                elif service == 'monitoring':
                    success = self.start_monitoring()
                else:
                    logger.warning(f"Unknown service: {service}")
                    continue
                
                if success:
                    success_count += 1
                    logger.info(f"✓ {service} started successfully")
                else:
                    logger.error(f"✗ {service} failed to start")
                    
            except Exception as e:
                logger.error(f"Error starting {service}: {e}")
                self.services_status[service] = 'failed'
        
        # Print startup summary
        logger.info(f"\n{'='*60}")
        logger.info("SYSTEM STARTUP SUMMARY")
        logger.info(f"{'='*60}")
        
        for service in self.startup_order:
            status = self.services_status.get(service, 'not_started')
            status_icon = "✓" if status == 'running' else "✗"
            logger.info(f"{status_icon} {service:<20} {status}")
        
        logger.info(f"{'='*60}")
        logger.info(f"Services started: {success_count}/{total_services}")
        
        if success_count == total_services:
            logger.info("🎉 All services started successfully!")
            logger.info("\nSystem Access Points:")
            logger.info("  - API: http://localhost:8000")
            logger.info("  - Dashboard: http://localhost:8080/dashboard.html")
            logger.info("  - InfluxDB: http://localhost:8086")
            logger.info("  - Grafana: http://localhost:3000 (admin/admin123)")
            return True
        else:
            logger.error("❌ Some services failed to start")
            return False
    
    def stop_all_services(self):
        """Stop all running services"""
        logger.info("Stopping all services...")
        
        # Stop application processes
        for service_name, process in self.processes.items():
            try:
                logger.info(f"Stopping {service_name}...")
                process.terminate()
                process.wait(timeout=10)
                logger.info(f"✓ {service_name} stopped")
            except subprocess.TimeoutExpired:
                logger.warning(f"Force killing {service_name}...")
                process.kill()
            except Exception as e:
                logger.error(f"Error stopping {service_name}: {e}")
        
        # Stop Docker services
        try:
            logger.info("Stopping Docker services...")
            subprocess.run(['docker', 'compose', 'down'], check=True)
            logger.info("✓ Docker services stopped")
        except subprocess.CalledProcessError as e:
            logger.error(f"Error stopping Docker services: {e}")
        
        logger.info("All services stopped")
    
    def get_system_status(self) -> Dict:
        """Get current system status"""
        status = {
            'overall_status': 'healthy' if all(
                status == 'running' for status in self.services_status.values()
            ) else 'degraded',
            'services': self.services_status.copy(),
            'processes': {
                name: 'running' if process.poll() is None else 'stopped'
                for name, process in self.processes.items()
            }
        }
        return status
    
    def monitor_system(self):
        """Monitor system health and restart failed services"""
        logger.info("Starting system monitoring...")
        
        while not self.shutdown_requested:
            try:
                # Check process health
                for service_name, process in list(self.processes.items()):
                    if process.poll() is not None:
                        logger.warning(f"Service {service_name} has stopped unexpectedly")
                        self.services_status[service_name] = 'failed'
                        # Could implement restart logic here
                
                # Sleep for monitoring interval
                time.sleep(30)
                
            except KeyboardInterrupt:
                break
            except Exception as e:
                logger.error(f"Error in system monitoring: {e}")
                time.sleep(60)


def main():
    """Main entry point"""
    parser = argparse.ArgumentParser(description='Mining Equipment Predictive Maintenance System Orchestrator')
    parser.add_argument('--config', '-c', default='config.env', help='Configuration file path')
    parser.add_argument('--monitor', '-m', action='store_true', help='Monitor system after startup')
    parser.add_argument('--stop', '-s', action='store_true', help='Stop all services')
    parser.add_argument('--status', action='store_true', help='Show system status')
    
    args = parser.parse_args()
    
    orchestrator = SystemOrchestrator(config_file=args.config)
    
    try:
        if args.stop:
            orchestrator.stop_all_services()
        elif args.status:
            status = orchestrator.get_system_status()
            print(json.dumps(status, indent=2))
        else:
            # Start all services
            success = orchestrator.start_all_services()
            
            if success and args.monitor:
                # Monitor system
                orchestrator.monitor_system()
            elif not success:
                sys.exit(1)
                
    except KeyboardInterrupt:
        logger.info("Shutdown requested by user")
        orchestrator.stop_all_services()
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        orchestrator.stop_all_services()
        sys.exit(1)


if __name__ == "__main__":
    main()
