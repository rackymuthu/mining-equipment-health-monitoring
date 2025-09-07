"""
Kafka Producer for Mining Equipment Sensor Data
Handles streaming sensor data to Kafka topics with proper error handling and monitoring
"""

import json
import time
import logging
from typing import Dict, List, Optional, Callable
from dataclasses import asdict
from datetime import datetime

from kafka import KafkaProducer
from kafka.errors import KafkaError, KafkaTimeoutError
import os
from dotenv import load_dotenv

from .sensor_simulator import MiningEquipmentSimulator, SensorReading

# Load environment variables
load_dotenv()

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SensorDataProducer:
    """Kafka producer for streaming mining equipment sensor data"""
    
    def __init__(self, 
                 bootstrap_servers: str = None,
                 sensor_topic: str = None,
                 alert_topic: str = None):
        """
        Initialize Kafka producer
        
        Args:
            bootstrap_servers: Kafka bootstrap servers
            sensor_topic: Topic for sensor data
            alert_topic: Topic for alerts and anomalies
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
        
        # Producer configuration for reliability and performance
        self.producer_config = {
            'bootstrap_servers': self.bootstrap_servers.split(','),
            'value_serializer': lambda x: json.dumps(x).encode('utf-8'),
            'key_serializer': lambda x: x.encode('utf-8') if x else None,
            'acks': 'all',  # Wait for all replicas to acknowledge
            'retries': 3,   # Retry failed sends
            'max_in_flight_requests_per_connection': 1,  # Ensure ordering
            'enable_idempotence': True,  # Prevent duplicates
            'compression_type': 'gzip',  # Compress messages
            'batch_size': 16384,  # Batch size in bytes
            'linger_ms': 10,  # Wait time for batching
            'buffer_memory': 33554432,  # Total memory for buffering
        }
        
        self.producer = None
        self.message_count = 0
        self.error_count = 0
        self.start_time = None
        
    def connect(self) -> bool:
        """
        Establish connection to Kafka
        
        Returns:
            bool: True if connection successful, False otherwise
        """
        try:
            self.producer = KafkaProducer(**self.producer_config)
            self.start_time = time.time()
            logger.info(f"Connected to Kafka at {self.bootstrap_servers}")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            return False
    
    def disconnect(self):
        """Close Kafka producer connection"""
        if self.producer:
            self.producer.flush()  # Ensure all messages are sent
            self.producer.close()
            logger.info("Kafka producer disconnected")
    
    def _delivery_callback(self, record_metadata, exception):
        """Callback for message delivery confirmation"""
        if exception:
            self.error_count += 1
            logger.error(f"Message delivery failed: {exception}")
        else:
            self.message_count += 1
            if self.message_count % 100 == 0:
                logger.info(f"Successfully sent {self.message_count} messages")
    
    def send_sensor_data(self, sensor_reading: SensorReading) -> bool:
        """
        Send sensor reading to Kafka
        
        Args:
            sensor_reading: SensorReading object to send
            
        Returns:
            bool: True if sent successfully, False otherwise
        """
        if not self.producer:
            logger.error("Producer not connected. Call connect() first.")
            return False
        
        try:
            # Convert sensor reading to dictionary
            reading_dict = asdict(sensor_reading)
            
            # Use equipment_id as message key for partitioning
            key = sensor_reading.equipment_id
            
            # Send to sensor data topic
            future = self.producer.send(
                topic=self.sensor_topic,
                key=key,
                value=reading_dict
            )
            
            # Add callback for delivery confirmation
            future.add_callback(self._delivery_callback)
            future.add_errback(lambda e: self._delivery_callback(None, e))
            
            # If there are alerts, also send to alert topic
            if sensor_reading.alerts:
                alert_data = {
                    'equipment_id': sensor_reading.equipment_id,
                    'equipment_type': sensor_reading.equipment_type,
                    'site_location': sensor_reading.site_location,
                    'timestamp': sensor_reading.timestamp,
                    'status': sensor_reading.status,
                    'alerts': sensor_reading.alerts,
                    'temperature': sensor_reading.temperature,
                    'vibration': sensor_reading.vibration,
                    'oil_pressure': sensor_reading.oil_pressure,
                    'hydraulic_pressure': sensor_reading.hydraulic_pressure
                }
                
                alert_future = self.producer.send(
                    topic=self.alert_topic,
                    key=key,
                    value=alert_data
                )
                alert_future.add_callback(self._delivery_callback)
                alert_future.add_errback(lambda e: self._delivery_callback(None, e))
            
            return True
            
        except KafkaTimeoutError:
            logger.error("Kafka timeout while sending message")
            return False
        except KafkaError as e:
            logger.error(f"Kafka error while sending message: {e}")
            return False
        except Exception as e:
            logger.error(f"Unexpected error while sending message: {e}")
            return False
    
    def send_batch(self, sensor_readings: List[SensorReading]) -> int:
        """
        Send batch of sensor readings to Kafka
        
        Args:
            sensor_readings: List of SensorReading objects
            
        Returns:
            int: Number of successfully sent messages
        """
        if not self.producer:
            logger.error("Producer not connected. Call connect() first.")
            return 0
        
        success_count = 0
        for reading in sensor_readings:
            if self.send_sensor_data(reading):
                success_count += 1
        
        # Flush to ensure all messages are sent
        self.producer.flush(timeout=10)
        
        return success_count
    
    def get_stats(self) -> Dict:
        """Get producer statistics"""
        runtime = time.time() - self.start_time if self.start_time else 0
        return {
            'messages_sent': self.message_count,
            'errors': self.error_count,
            'runtime_seconds': round(runtime, 2),
            'messages_per_second': round(self.message_count / runtime, 2) if runtime > 0 else 0,
            'error_rate': round(self.error_count / max(1, self.message_count + self.error_count), 4)
        }


class StreamingDataPipeline:
    """Complete streaming pipeline combining simulator and Kafka producer"""
    
    def __init__(self, 
                 bootstrap_servers: str = None,
                 sensor_topic: str = None,
                 alert_topic: str = None):
        """Initialize the streaming pipeline"""
        self.simulator = MiningEquipmentSimulator()
        self.producer = SensorDataProducer(
            bootstrap_servers=bootstrap_servers,
            sensor_topic=sensor_topic,
            alert_topic=alert_topic
        )
        self.is_running = False
        
    def start(self, interval: float = 10.0) -> bool:
        """
        Start the streaming pipeline
        
        Args:
            interval: Seconds between data generation cycles
            
        Returns:
            bool: True if started successfully
        """
        if not self.producer.connect():
            logger.error("Failed to start pipeline: Kafka connection failed")
            return False
        
        self.is_running = True
        logger.info(f"Starting streaming pipeline with {interval}s interval")
        
        try:
            while self.is_running:
                # Generate sensor readings
                readings = self.simulator.generate_batch_readings()
                
                # Convert to SensorReading objects
                sensor_objects = []
                for reading_dict in readings:
                    sensor_reading = SensorReading(**reading_dict)
                    sensor_objects.append(sensor_reading)
                
                # Send to Kafka
                success_count = self.producer.send_batch(sensor_objects)
                
                # Log statistics periodically
                if self.producer.message_count % 500 == 0:
                    stats = self.producer.get_stats()
                    logger.info(f"Pipeline stats: {stats}")
                
                logger.info(f"Sent {success_count}/{len(readings)} sensor readings")
                
                # Wait for next cycle
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info("Pipeline stopped by user")
        except Exception as e:
            logger.error(f"Pipeline error: {e}")
        finally:
            self.stop()
        
        return True
    
    def stop(self):
        """Stop the streaming pipeline"""
        self.is_running = False
        if self.producer:
            final_stats = self.producer.get_stats()
            logger.info(f"Final pipeline stats: {final_stats}")
            self.producer.disconnect()
        logger.info("Streaming pipeline stopped")


def main():
    """Example usage of the streaming pipeline"""
    pipeline = StreamingDataPipeline()
    
    print("Starting Mining Equipment Data Streaming Pipeline")
    print("Press Ctrl+C to stop...")
    
    try:
        pipeline.start(interval=5.0)  # Generate data every 5 seconds
    except KeyboardInterrupt:
        print("\nShutting down pipeline...")
        pipeline.stop()


if __name__ == "__main__":
    main()
