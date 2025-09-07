"""
InfluxDB Client for Mining Equipment Time-Series Data Storage
Handles storage and retrieval of sensor data in InfluxDB
"""

import logging
from typing import Dict, List, Optional, Union
from datetime import datetime, timezone
import os
from dataclasses import asdict

from influxdb_client import InfluxDBClient as InfluxClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS, ASYNCHRONOUS
from influxdb_client.client.exceptions import InfluxDBError
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class InfluxDBClient:
    """InfluxDB client for mining equipment sensor data"""
    
    def __init__(self,
                 url: str = None,
                 token: str = None,
                 org: str = None,
                 bucket: str = None):
        """
        Initialize InfluxDB client
        
        Args:
            url: InfluxDB URL
            token: Authentication token
            org: Organization name
            bucket: Bucket name for sensor data
        """
        self.url = url or os.getenv('INFLUXDB_URL', 'http://localhost:8086')
        self.token = token or os.getenv('INFLUXDB_TOKEN', 'mining-token-123')
        self.org = org or os.getenv('INFLUXDB_ORG', 'mining-company')
        self.bucket = bucket or os.getenv('INFLUXDB_BUCKET', 'sensor-data')
        
        self.client = None
        self.write_api = None
        self.query_api = None
        
        # Storage statistics
        self.stats = {
            'points_written': 0,
            'write_errors': 0,
            'queries_executed': 0,
            'query_errors': 0
        }
    
    def connect(self) -> bool:
        """
        Connect to InfluxDB
        
        Returns:
            bool: True if connected successfully
        """
        try:
            self.client = InfluxClient(
                url=self.url,
                token=self.token,
                org=self.org
            )
            
            # Test connection
            health = self.client.health()
            if health.status == "pass":
                self.write_api = self.client.write_api(write_options=SYNCHRONOUS)
                self.query_api = self.client.query_api()
                logger.info(f"Connected to InfluxDB at {self.url}")
                return True
            else:
                logger.error(f"InfluxDB health check failed: {health.message}")
                return False
                
        except Exception as e:
            logger.error(f"Failed to connect to InfluxDB: {e}")
            return False
    
    def disconnect(self):
        """Disconnect from InfluxDB"""
        if self.client:
            self.client.close()
            logger.info("Disconnected from InfluxDB")
    
    def _create_point_from_sensor_data(self, sensor_data: Dict) -> Point:
        """
        Create InfluxDB Point from sensor data
        
        Args:
            sensor_data: Dictionary containing sensor data
            
        Returns:
            Point: InfluxDB Point object
        """
        # Parse timestamp
        timestamp = datetime.fromisoformat(
            sensor_data['timestamp'].replace('Z', '+00:00')
        )
        
        # Create point with measurement name
        point = Point("sensor_data")
        
        # Add tags (indexed fields for filtering)
        point.tag("equipment_id", sensor_data['equipment_id'])
        point.tag("equipment_type", sensor_data['equipment_type'])
        point.tag("site_location", sensor_data['site_location'])
        point.tag("status", sensor_data['status'])
        
        # Add fields (actual measurements)
        point.field("temperature", float(sensor_data['temperature']))
        point.field("vibration", float(sensor_data['vibration']))
        point.field("fuel_level", float(sensor_data['fuel_level']))
        point.field("hydraulic_pressure", float(sensor_data['hydraulic_pressure']))
        point.field("engine_rpm", float(sensor_data['engine_rpm']))
        point.field("oil_pressure", float(sensor_data['oil_pressure']))
        point.field("coolant_temperature", float(sensor_data['coolant_temperature']))
        point.field("battery_voltage", float(sensor_data['battery_voltage']))
        point.field("gps_latitude", float(sensor_data['gps_latitude']))
        point.field("gps_longitude", float(sensor_data['gps_longitude']))
        point.field("operating_hours", float(sensor_data['operating_hours']))
        point.field("load_weight", float(sensor_data['load_weight']))
        
        # Add alerts as a field (JSON string)
        if sensor_data.get('alerts'):
            point.field("alerts", str(sensor_data['alerts']))
            point.field("alert_count", len(sensor_data['alerts']))
        else:
            point.field("alert_count", 0)
        
        # Set timestamp
        point.time(timestamp)
        
        return point
    
    def write_sensor_data(self, sensor_data: Dict) -> bool:
        """
        Write single sensor data point to InfluxDB
        
        Args:
            sensor_data: Dictionary containing sensor data
            
        Returns:
            bool: True if written successfully
        """
        if not self.write_api:
            logger.error("Not connected to InfluxDB. Call connect() first.")
            return False
        
        try:
            point = self._create_point_from_sensor_data(sensor_data)
            self.write_api.write(bucket=self.bucket, record=point)
            self.stats['points_written'] += 1
            return True
            
        except InfluxDBError as e:
            self.stats['write_errors'] += 1
            logger.error(f"InfluxDB write error: {e}")
            return False
        except Exception as e:
            self.stats['write_errors'] += 1
            logger.error(f"Unexpected error writing to InfluxDB: {e}")
            return False
    
    def write_sensor_batch(self, sensor_data_list: List[Dict]) -> int:
        """
        Write batch of sensor data to InfluxDB
        
        Args:
            sensor_data_list: List of sensor data dictionaries
            
        Returns:
            int: Number of successfully written points
        """
        if not self.write_api:
            logger.error("Not connected to InfluxDB. Call connect() first.")
            return 0
        
        if not sensor_data_list:
            return 0
        
        try:
            points = []
            for sensor_data in sensor_data_list:
                try:
                    point = self._create_point_from_sensor_data(sensor_data)
                    points.append(point)
                except Exception as e:
                    logger.warning(f"Error creating point for {sensor_data.get('equipment_id', 'unknown')}: {e}")
                    continue
            
            if points:
                self.write_api.write(bucket=self.bucket, record=points)
                self.stats['points_written'] += len(points)
                return len(points)
            else:
                return 0
                
        except InfluxDBError as e:
            self.stats['write_errors'] += len(sensor_data_list)
            logger.error(f"InfluxDB batch write error: {e}")
            return 0
        except Exception as e:
            self.stats['write_errors'] += len(sensor_data_list)
            logger.error(f"Unexpected error writing batch to InfluxDB: {e}")
            return 0
    
    def query_sensor_data(self,
                         equipment_id: str = None,
                         equipment_type: str = None,
                         site_location: str = None,
                         start_time: str = "-1h",
                         end_time: str = "now()",
                         fields: List[str] = None) -> List[Dict]:
        """
        Query sensor data from InfluxDB
        
        Args:
            equipment_id: Filter by equipment ID
            equipment_type: Filter by equipment type
            site_location: Filter by site location
            start_time: Start time for query (InfluxDB time format)
            end_time: End time for query (InfluxDB time format)
            fields: List of fields to retrieve (None for all)
            
        Returns:
            List of dictionaries containing query results
        """
        if not self.query_api:
            logger.error("Not connected to InfluxDB. Call connect() first.")
            return []
        
        try:
            # Build query
            query = f'''
                from(bucket: "{self.bucket}")
                |> range(start: {start_time}, stop: {end_time})
                |> filter(fn: (r) => r._measurement == "sensor_data")
            '''
            
            # Add filters
            if equipment_id:
                query += f'|> filter(fn: (r) => r.equipment_id == "{equipment_id}")'
            if equipment_type:
                query += f'|> filter(fn: (r) => r.equipment_type == "{equipment_type}")'
            if site_location:
                query += f'|> filter(fn: (r) => r.site_location == "{site_location}")'
            
            # Filter fields if specified
            if fields:
                field_filter = ' or '.join([f'r._field == "{field}"' for field in fields])
                query += f'|> filter(fn: (r) => {field_filter})'
            
            # Execute query
            result = self.query_api.query(query)
            self.stats['queries_executed'] += 1
            
            # Process results
            data_points = []
            for table in result:
                for record in table.records:
                    data_point = {
                        'time': record.get_time().isoformat(),
                        'equipment_id': record.values.get('equipment_id'),
                        'equipment_type': record.values.get('equipment_type'),
                        'site_location': record.values.get('site_location'),
                        'status': record.values.get('status'),
                        'field': record.get_field(),
                        'value': record.get_value()
                    }
                    data_points.append(data_point)
            
            return data_points
            
        except InfluxDBError as e:
            self.stats['query_errors'] += 1
            logger.error(f"InfluxDB query error: {e}")
            return []
        except Exception as e:
            self.stats['query_errors'] += 1
            logger.error(f"Unexpected error querying InfluxDB: {e}")
            return []
    
    def get_equipment_latest_data(self, equipment_id: str) -> Optional[Dict]:
        """
        Get latest sensor data for specific equipment
        
        Args:
            equipment_id: Equipment ID to query
            
        Returns:
            Dictionary with latest sensor data or None
        """
        query = f'''
            from(bucket: "{self.bucket}")
            |> range(start: -24h)
            |> filter(fn: (r) => r._measurement == "sensor_data")
            |> filter(fn: (r) => r.equipment_id == "{equipment_id}")
            |> last()
        '''
        
        try:
            result = self.query_api.query(query)
            self.stats['queries_executed'] += 1
            
            if not result:
                return None
            
            # Aggregate all fields for the latest timestamp
            latest_data = {
                'equipment_id': equipment_id,
                'timestamp': None
            }
            
            for table in result:
                for record in table.records:
                    if latest_data['timestamp'] is None:
                        latest_data['timestamp'] = record.get_time().isoformat()
                        latest_data['equipment_type'] = record.values.get('equipment_type')
                        latest_data['site_location'] = record.values.get('site_location')
                        latest_data['status'] = record.values.get('status')
                    
                    field_name = record.get_field()
                    field_value = record.get_value()
                    latest_data[field_name] = field_value
            
            return latest_data if latest_data.get('timestamp') else None
            
        except Exception as e:
            self.stats['query_errors'] += 1
            logger.error(f"Error getting latest data for {equipment_id}: {e}")
            return None
    
    def get_equipment_statistics(self,
                               equipment_id: str = None,
                               equipment_type: str = None,
                               time_range: str = "-24h") -> Dict:
        """
        Get statistical summary of equipment data
        
        Args:
            equipment_id: Filter by equipment ID
            equipment_type: Filter by equipment type
            time_range: Time range for statistics
            
        Returns:
            Dictionary with statistical summary
        """
        query = f'''
            from(bucket: "{self.bucket}")
            |> range(start: {time_range})
            |> filter(fn: (r) => r._measurement == "sensor_data")
        '''
        
        if equipment_id:
            query += f'|> filter(fn: (r) => r.equipment_id == "{equipment_id}")'
        if equipment_type:
            query += f'|> filter(fn: (r) => r.equipment_type == "{equipment_type}")'
        
        # Add aggregation for key metrics
        query += '''
            |> filter(fn: (r) => r._field == "temperature" or r._field == "vibration" or r._field == "oil_pressure")
            |> group(columns: ["_field"])
            |> aggregateWindow(every: 1h, fn: mean, createEmpty: false)
            |> yield()
        '''
        
        try:
            result = self.query_api.query(query)
            self.stats['queries_executed'] += 1
            
            statistics = {}
            for table in result:
                field_name = table.records[0].get_field() if table.records else None
                if field_name:
                    values = [record.get_value() for record in table.records if record.get_value() is not None]
                    if values:
                        statistics[field_name] = {
                            'count': len(values),
                            'mean': sum(values) / len(values),
                            'min': min(values),
                            'max': max(values)
                        }
            
            return statistics
            
        except Exception as e:
            self.stats['query_errors'] += 1
            logger.error(f"Error getting equipment statistics: {e}")
            return {}
    
    def get_storage_stats(self) -> Dict:
        """Get storage statistics"""
        return self.stats.copy()
    
    def create_bucket_if_not_exists(self, bucket_name: str = None) -> bool:
        """
        Create bucket if it doesn't exist
        
        Args:
            bucket_name: Name of bucket to create
            
        Returns:
            bool: True if bucket exists or was created
        """
        bucket_name = bucket_name or self.bucket
        
        try:
            buckets_api = self.client.buckets_api()
            
            # Check if bucket exists
            existing_buckets = buckets_api.find_buckets()
            for bucket in existing_buckets.buckets:
                if bucket.name == bucket_name:
                    logger.info(f"Bucket '{bucket_name}' already exists")
                    return True
            
            # Create bucket
            buckets_api.create_bucket(bucket_name=bucket_name, org=self.org)
            logger.info(f"Created bucket '{bucket_name}'")
            return True
            
        except Exception as e:
            logger.error(f"Error creating bucket '{bucket_name}': {e}")
            return False


def main():
    """Example usage of InfluxDB client"""
    client = InfluxDBClient()
    
    # Connect to InfluxDB
    if not client.connect():
        print("Failed to connect to InfluxDB")
        return
    
    # Create bucket if needed
    client.create_bucket_if_not_exists()
    
    # Example sensor data
    sensor_data = {
        'equipment_id': 'excavator_test_001',
        'equipment_type': 'excavator',
        'site_location': 'Site_A',
        'timestamp': datetime.now(timezone.utc).isoformat(),
        'temperature': 85.5,
        'vibration': 4.2,
        'fuel_level': 67.5,
        'hydraulic_pressure': 245.0,
        'engine_rpm': 1850,
        'oil_pressure': 5.2,
        'coolant_temperature': 88.0,
        'battery_voltage': 13.2,
        'gps_latitude': -23.5505,
        'gps_longitude': 46.6333,
        'operating_hours': 1250.5,
        'load_weight': 32.5,
        'status': 'operational',
        'alerts': []
    }
    
    # Write single data point
    print("Writing single sensor data point...")
    success = client.write_sensor_data(sensor_data)
    print(f"Write successful: {success}")
    
    # Query data
    print("\nQuerying recent data...")
    recent_data = client.query_sensor_data(
        equipment_id='excavator_test_001',
        start_time='-1h'
    )
    print(f"Retrieved {len(recent_data)} data points")
    
    # Get latest data
    print("\nGetting latest data...")
    latest = client.get_equipment_latest_data('excavator_test_001')
    if latest:
        print(f"Latest temperature: {latest.get('temperature')}°C")
    
    # Get statistics
    print("\nStorage statistics:")
    stats = client.get_storage_stats()
    print(stats)
    
    # Disconnect
    client.disconnect()


if __name__ == "__main__":
    main()
