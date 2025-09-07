"""
Kafka Consumer for Mining Equipment Sensor Data Processing
Consumes sensor data from Kafka, applies data quality checks, and processes for anomaly detection
"""

import json
import logging
import time
from typing import Dict, List, Optional, Callable
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
import threading

from kafka import KafkaConsumer
from kafka.errors import KafkaError
import os
from dotenv import load_dotenv

from ..data_quality.schema_validator import DataQualityChecker, ValidationSeverity
from ..storage.influxdb_client import InfluxDBClient

# Load environment variables
load_dotenv()

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SensorDataProcessor:
    """Processes sensor data with quality checks and anomaly detection"""
    
    def __init__(self, 
                 influxdb_client: Optional[InfluxDBClient] = None,
                 quality_checker: Optional[DataQualityChecker] = None):
        """
        Initialize sensor data processor
        
        Args:
            influxdb_client: InfluxDB client for data storage
            quality_checker: Data quality checker instance
        """
        self.influxdb_client = influxdb_client or InfluxDBClient()
        self.quality_checker = quality_checker or DataQualityChecker()
        
        # Processing statistics
        self.stats = {
            'messages_processed': 0,
            'valid_messages': 0,
            'invalid_messages': 0,
            'storage_errors': 0,
            'processing_errors': 0,
            'start_time': time.time()
        }
        
        # Data buffers for batch processing
        self.data_buffer = []
        self.buffer_size = 100
        self.buffer_lock = threading.Lock()
    
    def process_message(self, message: Dict) -> bool:
        """
        Process a single sensor data message
        
        Args:
            message: Sensor data message
            
        Returns:
            bool: True if processed successfully
        """
        try:
            self.stats['messages_processed'] += 1
            
            # Validate data quality
            is_valid, validation_results = self.quality_checker.validate_record(message)
            
            if is_valid:
                self.stats['valid_messages'] += 1
                
                # Add to buffer for batch storage
                with self.buffer_lock:
                    self.data_buffer.append(message)
                    
                    # Process buffer if full
                    if len(self.data_buffer) >= self.buffer_size:
                        self._flush_buffer()
                
                return True
            else:
                self.stats['invalid_messages'] += 1
                
                # Log validation errors
                critical_errors = [r for r in validation_results 
                                 if r.severity == ValidationSeverity.CRITICAL]
                if critical_errors:
                    logger.error(f"Critical validation errors for {message.get('equipment_id', 'unknown')}: "
                               f"{[r.message for r in critical_errors]}")
                
                # Store invalid data for analysis (optional)
                self._handle_invalid_data(message, validation_results)
                
                return False
                
        except Exception as e:
            self.stats['processing_errors'] += 1
            logger.error(f"Error processing message: {e}")
            return False
    
    def _flush_buffer(self):
        """Flush data buffer to storage"""
        if not self.data_buffer:
            return
        
        try:
            # Store batch to InfluxDB
            success_count = self.influxdb_client.write_sensor_batch(self.data_buffer)
            
            if success_count != len(self.data_buffer):
                self.stats['storage_errors'] += len(self.data_buffer) - success_count
                logger.warning(f"Only {success_count}/{len(self.data_buffer)} records stored successfully")
            
            # Clear buffer
            self.data_buffer.clear()
            
        except Exception as e:
            self.stats['storage_errors'] += len(self.data_buffer)
            logger.error(f"Error flushing buffer to storage: {e}")
            self.data_buffer.clear()
    
    def _handle_invalid_data(self, message: Dict, validation_results: List):
        """Handle invalid data - could store for analysis or send alerts"""
        # For now, just log the issues
        equipment_id = message.get('equipment_id', 'unknown')
        errors = [r.message for r in validation_results if not r.is_valid]
        logger.warning(f"Invalid data from {equipment_id}: {errors}")
        
        # Could implement:
        # - Store invalid data in separate table for analysis
        # - Send alerts to operations team
        # - Attempt data correction/imputation
    
    def flush_remaining_data(self):
        """Flush any remaining data in buffer"""
        with self.buffer_lock:
            if self.data_buffer:
                self._flush_buffer()
    
    def get_processing_stats(self) -> Dict:
        """Get processing statistics"""
        runtime = time.time() - self.stats['start_time']
        stats = self.stats.copy()
        stats['runtime_seconds'] = round(runtime, 2)
        stats['messages_per_second'] = round(self.stats['messages_processed'] / runtime, 2) if runtime > 0 else 0
        stats['validation_rate'] = round(self.stats['valid_messages'] / max(1, self.stats['messages_processed']) * 100, 2)
        return stats


class SensorDataConsumer:
    """Kafka consumer for mining equipment sensor data"""
    
    def __init__(self,
                 bootstrap_servers: str = None,
                 sensor_topic: str = None,
                 alert_topic: str = None,
                 consumer_group: str = "mining-data-processors"):
        """
        Initialize Kafka consumer
        
        Args:
            bootstrap_servers: Kafka bootstrap servers
            sensor_topic: Topic for sensor data
            alert_topic: Topic for alerts
            consumer_group: Consumer group ID
        """
        self.bootstrap_servers = bootstrap_servers or os.getenv(
            'KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'
        )
        self.sensor_topic = sensor_topic or os.getenv(
            'KAFKA_SENSOR_TOPIC', 'mining-sensor-data'
        )
        self.alert_topic = alert_topic or os.getenv(
            'KAFKA_ALERT_TOPIC', 'mining-alerts'
        )
        self.consumer_group = consumer_group
        
        # Consumer configuration
        self.consumer_config = {
            'bootstrap_servers': self.bootstrap_servers.split(','),
            'group_id': self.consumer_group,
            'value_deserializer': lambda x: json.loads(x.decode('utf-8')),
            'key_deserializer': lambda x: x.decode('utf-8') if x else None,
            'auto_offset_reset': 'latest',  # Start from latest messages
            'enable_auto_commit': True,
            'auto_commit_interval_ms': 5000,
            'session_timeout_ms': 30000,
            'heartbeat_interval_ms': 10000,
            'max_poll_records': 500,
            'max_poll_interval_ms': 300000
        }
        
        self.consumer = None
        self.processor = SensorDataProcessor()
        self.is_running = False
        self.message_handlers = {
            'sensor_data': self._handle_sensor_data,
            'alert': self._handle_alert_data
        }
    
    def connect(self) -> bool:
        """
        Connect to Kafka and subscribe to topics
        
        Returns:
            bool: True if connected successfully
        """
        try:
            self.consumer = KafkaConsumer(**self.consumer_config)
            self.consumer.subscribe([self.sensor_topic, self.alert_topic])
            logger.info(f"Connected to Kafka topics: {[self.sensor_topic, self.alert_topic]}")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            return False
    
    def disconnect(self):
        """Disconnect from Kafka"""
        if self.consumer:
            self.processor.flush_remaining_data()
            self.consumer.close()
            logger.info("Kafka consumer disconnected")
    
    def _handle_sensor_data(self, message: Dict) -> bool:
        """Handle sensor data message"""
        return self.processor.process_message(message)
    
    def _handle_alert_data(self, message: Dict) -> bool:
        """Handle alert message - could trigger immediate actions"""
        logger.info(f"Alert received from {message.get('equipment_id', 'unknown')}: "
                   f"{message.get('alerts', [])}")
        
        # Could implement:
        # - Send notifications to operations team
        # - Trigger automated responses
        # - Update equipment status in database
        
        return True
    
    def start_consuming(self, 
                       max_messages: Optional[int] = None,
                       timeout_ms: int = 1000) -> bool:
        """
        Start consuming messages from Kafka
        
        Args:
            max_messages: Maximum number of messages to process (None for unlimited)
            timeout_ms: Timeout for polling messages
            
        Returns:
            bool: True if started successfully
        """
        if not self.consumer:
            if not self.connect():
                return False
        
        self.is_running = True
        messages_processed = 0
        
        logger.info("Starting Kafka consumer...")
        logger.info(f"Subscribed to topics: {self.consumer.subscription()}")
        
        try:
            while self.is_running:
                # Poll for messages
                message_batch = self.consumer.poll(timeout_ms=timeout_ms)
                
                if not message_batch:
                    continue
                
                # Process messages from all partitions
                for topic_partition, messages in message_batch.items():
                    topic_name = topic_partition.topic
                    
                    for message in messages:
                        try:
                            # Determine message type and handle accordingly
                            if topic_name == self.sensor_topic:
                                success = self._handle_sensor_data(message.value)
                            elif topic_name == self.alert_topic:
                                success = self._handle_alert_data(message.value)
                            else:
                                logger.warning(f"Unknown topic: {topic_name}")
                                continue
                            
                            messages_processed += 1
                            
                            # Log progress periodically
                            if messages_processed % 1000 == 0:
                                stats = self.processor.get_processing_stats()
                                logger.info(f"Processing stats: {stats}")
                            
                            # Check if we've reached the message limit
                            if max_messages and messages_processed >= max_messages:
                                logger.info(f"Reached maximum message limit: {max_messages}")
                                self.is_running = False
                                break
                                
                        except Exception as e:
                            logger.error(f"Error processing message: {e}")
                            continue
                    
                    if not self.is_running:
                        break
                
        except KeyboardInterrupt:
            logger.info("Consumer stopped by user")
        except Exception as e:
            logger.error(f"Consumer error: {e}")
        finally:
            self.stop()
        
        return True
    
    def stop(self):
        """Stop the consumer"""
        self.is_running = False
        if self.processor:
            final_stats = self.processor.get_processing_stats()
            logger.info(f"Final processing stats: {final_stats}")
        self.disconnect()
        logger.info("Consumer stopped")


class ParallelSensorConsumer:
    """Multi-threaded Kafka consumer for high-throughput processing"""
    
    def __init__(self, 
                 num_workers: int = 4,
                 **consumer_kwargs):
        """
        Initialize parallel consumer
        
        Args:
            num_workers: Number of worker threads
            **consumer_kwargs: Arguments for SensorDataConsumer
        """
        self.num_workers = num_workers
        self.consumer_kwargs = consumer_kwargs
        self.workers = []
        self.is_running = False
    
    def start(self, max_messages_per_worker: Optional[int] = None):
        """Start parallel consumers"""
        self.is_running = True
        
        # Create worker consumers with different group IDs
        with ThreadPoolExecutor(max_workers=self.num_workers) as executor:
            futures = []
            
            for i in range(self.num_workers):
                # Each worker gets a unique consumer group
                worker_kwargs = self.consumer_kwargs.copy()
                worker_kwargs['consumer_group'] = f"{worker_kwargs.get('consumer_group', 'mining-data-processors')}-worker-{i}"
                
                consumer = SensorDataConsumer(**worker_kwargs)
                future = executor.submit(
                    consumer.start_consuming, 
                    max_messages=max_messages_per_worker
                )
                futures.append(future)
                self.workers.append(consumer)
            
            # Wait for all workers to complete
            try:
                for future in futures:
                    future.result()
            except KeyboardInterrupt:
                logger.info("Stopping all workers...")
                for consumer in self.workers:
                    consumer.stop()
    
    def stop(self):
        """Stop all workers"""
        self.is_running = False
        for consumer in self.workers:
            consumer.stop()


def main():
    """Example usage of the Kafka consumer"""
    
    # Single consumer example
    print("=== Starting Single Kafka Consumer ===")
    consumer = SensorDataConsumer()
    
    try:
        consumer.start_consuming(max_messages=100)
    except KeyboardInterrupt:
        print("Consumer stopped by user")
    
    # Parallel consumer example
    print("\n=== Starting Parallel Kafka Consumers ===")
    parallel_consumer = ParallelSensorConsumer(
        num_workers=2,
        consumer_group="mining-parallel-processors"
    )
    
    try:
        parallel_consumer.start(max_messages_per_worker=50)
    except KeyboardInterrupt:
        print("Parallel consumers stopped by user")


if __name__ == "__main__":
    main()
