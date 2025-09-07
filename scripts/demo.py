#!/usr/bin/env python3
"""
Demo Script for Mining Equipment Predictive Maintenance System
Demonstrates key system capabilities with sample data and scenarios
"""

import asyncio
import json
import time
import logging
from pathlib import Path
import sys
from datetime import datetime, timedelta
import pandas as pd
import numpy as np

# Add src to path
sys.path.append(str(Path(__file__).parent.parent / 'src'))

from src.data_ingestion.sensor_simulator import MiningEquipmentSimulator
from src.data_quality.schema_validator import DataQualityChecker
from src.ml_models.anomaly_detection import EnsembleAnomalyDetector
from src.storage.influxdb_client import InfluxDBClient

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class SystemDemo:
    """Comprehensive system demonstration"""
    
    def __init__(self):
        self.simulator = MiningEquipmentSimulator()
        self.quality_checker = DataQualityChecker()
        self.anomaly_detector = EnsembleAnomalyDetector()
        self.influx_client = None
        
    async def run_complete_demo(self):
        """Run complete system demonstration"""
        print("🎯 Mining Equipment Predictive Maintenance System Demo")
        print("=" * 60)
        
        # Demo scenarios
        scenarios = [
            ("1. IoT Sensor Data Simulation", self.demo_sensor_simulation),
            ("2. Data Quality Validation", self.demo_data_quality),
            ("3. Anomaly Detection & ML", self.demo_anomaly_detection),
            ("4. Time-Series Data Storage", self.demo_data_storage),
            ("5. Real-Time Monitoring Simulation", self.demo_real_time_monitoring),
            ("6. Equipment Failure Scenario", self.demo_failure_scenario),
            ("7. System Performance Metrics", self.demo_performance_metrics)
        ]
        
        for title, demo_func in scenarios:
            print(f"\n{title}")
            print("-" * len(title))
            try:
                await demo_func()
                print("✅ Demo completed successfully")
            except Exception as e:
                print(f"❌ Demo failed: {e}")
                logger.error(f"Demo error: {e}")
            
            print("\nPress Enter to continue to next demo...")
            input()
    
    async def demo_sensor_simulation(self):
        """Demonstrate IoT sensor data simulation"""
        print("Generating realistic sensor data for mining equipment...")
        
        # Show equipment fleet
        print(f"Equipment Fleet: {len(self.simulator.equipment_fleet)} pieces of equipment")
        
        equipment_summary = {}
        for equipment in self.simulator.equipment_fleet:
            eq_type = equipment['type']
            equipment_summary[eq_type] = equipment_summary.get(eq_type, 0) + 1
        
        for eq_type, count in equipment_summary.items():
            print(f"  - {eq_type}: {count} units")
        
        # Generate sample readings
        print("\nGenerating sensor readings...")
        readings = self.simulator.generate_batch_readings(10)
        
        print(f"Generated {len(readings)} sensor readings:")
        for i, reading in enumerate(readings[:3]):
            print(f"  Reading {i+1}:")
            print(f"    Equipment: {reading['equipment_id']} ({reading['equipment_type']})")
            print(f"    Temperature: {reading['temperature']}°C")
            print(f"    Vibration: {reading['vibration']} mm/s")
            print(f"    Status: {reading['status']}")
            if reading['alerts']:
                print(f"    Alerts: {reading['alerts']}")
        
        return readings
    
    async def demo_data_quality(self):
        """Demonstrate data quality validation"""
        print("Validating sensor data quality...")
        
        # Generate test data with some invalid records
        test_data = []
        
        # Valid records
        for i in range(5):
            reading = self.simulator.generate_sensor_reading(self.simulator.equipment_fleet[i])
            test_data.append(reading.__dict__)
        
        # Add some invalid records
        invalid_records = [
            {
                'equipment_id': '',  # Invalid: empty
                'equipment_type': 'invalid_type',  # Invalid: not in enum
                'temperature': 300,  # Invalid: too high
                'vibration': -5,  # Invalid: negative
                'fuel_level': 150,  # Invalid: over 100%
                'timestamp': 'invalid_timestamp'  # Invalid: bad format
            },
            {
                'equipment_id': 'test_equipment',
                'equipment_type': 'excavator',
                'temperature': 85,
                'vibration': 4.2,
                # Missing required fields
                'timestamp': datetime.now().isoformat()
            }
        ]
        
        test_data.extend(invalid_records)
        
        # Validate batch
        validation_results = self.quality_checker.validate_batch(test_data)
        
        print(f"Validation Results:")
        print(f"  Total Records: {validation_results['total_records']}")
        print(f"  Valid Records: {validation_results['valid_records']}")
        print(f"  Invalid Records: {validation_results['invalid_records']}")
        print(f"  Validation Rate: {validation_results['valid_records']/validation_results['total_records']*100:.1f}%")
        
        if validation_results['validation_details']:
            print(f"\nValidation Issues:")
            for detail in validation_results['validation_details'][:3]:
                print(f"  Equipment {detail['equipment_id']}:")
                for result in detail['results']:
                    print(f"    - {result['severity']}: {result['message']}")
    
    async def demo_anomaly_detection(self):
        """Demonstrate anomaly detection capabilities"""
        print("Training and testing anomaly detection models...")
        
        # Generate training data
        print("Generating training data...")
        training_data = []
        for i in range(1000):
            equipment = np.random.choice(self.simulator.equipment_fleet)
            reading = self.simulator.generate_sensor_reading(equipment)
            training_data.append(reading.__dict__)
        
        df_train = pd.DataFrame(training_data)
        
        # Train models
        print("Training anomaly detection ensemble...")
        training_results = self.anomaly_detector.train(df_train)
        
        print("Training Results:")
        for model_name, success in training_results.items():
            status = "✅ Success" if success else "❌ Failed"
            print(f"  {model_name}: {status}")
        
        # Test anomaly detection
        print("\nTesting anomaly detection...")
        
        # Generate test data with some anomalies
        test_data = []
        for i in range(50):
            equipment = np.random.choice(self.simulator.equipment_fleet)
            
            # Inject some anomalies
            if i % 10 == 0:  # 10% anomaly rate
                self.simulator.anomaly_probability = 1.0  # Force anomaly
            else:
                self.simulator.anomaly_probability = 0.0  # Force normal
            
            reading = self.simulator.generate_sensor_reading(equipment)
            test_data.append(reading.__dict__)
        
        df_test = pd.DataFrame(test_data)
        
        # Make predictions
        results = self.anomaly_detector.predict(df_test)
        
        anomaly_count = sum(results['ensemble_prediction'] == -1)
        print(f"Anomaly Detection Results:")
        print(f"  Test Samples: {len(test_data)}")
        print(f"  Anomalies Detected: {anomaly_count}")
        print(f"  Anomaly Rate: {anomaly_count/len(test_data)*100:.1f}%")
        
        # Show anomalous equipment
        anomalous_indices = np.where(results['ensemble_prediction'] == -1)[0]
        if len(anomalous_indices) > 0:
            print(f"\nAnomalous Equipment:")
            for idx in anomalous_indices[:3]:
                equipment_id = results['equipment_ids'][idx]
                timestamp = results['timestamps'][idx]
                print(f"  - {equipment_id} at {timestamp}")
    
    async def demo_data_storage(self):
        """Demonstrate time-series data storage"""
        print("Testing InfluxDB time-series data storage...")
        
        # Try to connect to InfluxDB
        try:
            self.influx_client = InfluxDBClient()
            if not self.influx_client.connect():
                print("⚠️  InfluxDB not available - skipping storage demo")
                print("   Start Docker services to enable storage features")
                return
            
            # Generate and store sample data
            print("Storing sensor data to InfluxDB...")
            sample_data = []
            for i in range(20):
                equipment = np.random.choice(self.simulator.equipment_fleet)
                reading = self.simulator.generate_sensor_reading(equipment)
                sample_data.append(reading.__dict__)
            
            # Store data
            success_count = self.influx_client.write_sensor_batch(sample_data)
            print(f"Stored {success_count}/{len(sample_data)} records successfully")
            
            # Query data back
            print("Querying stored data...")
            equipment_id = sample_data[0]['equipment_id']
            queried_data = self.influx_client.query_sensor_data(
                equipment_id=equipment_id,
                start_time="-1h"
            )
            
            print(f"Retrieved {len(queried_data)} data points for {equipment_id}")
            
            # Get statistics
            stats = self.influx_client.get_equipment_statistics(
                equipment_id=equipment_id,
                time_range="-1h"
            )
            
            if stats:
                print(f"Equipment Statistics:")
                for field, field_stats in stats.items():
                    print(f"  {field}: mean={field_stats['mean']:.2f}, "
                          f"min={field_stats['min']:.2f}, max={field_stats['max']:.2f}")
            
            self.influx_client.disconnect()
            
        except Exception as e:
            print(f"⚠️  Storage demo failed: {e}")
            print("   Make sure InfluxDB is running: docker-compose up -d")
    
    async def demo_real_time_monitoring(self):
        """Simulate real-time monitoring scenario"""
        print("Simulating real-time equipment monitoring...")
        
        # Select a few pieces of equipment to monitor
        monitored_equipment = self.simulator.equipment_fleet[:5]
        
        print(f"Monitoring {len(monitored_equipment)} pieces of equipment:")
        for eq in monitored_equipment:
            print(f"  - {eq['id']} ({eq['type']}) at {eq['site']}")
        
        print("\nReal-time monitoring simulation (10 seconds)...")
        
        for cycle in range(5):  # 5 cycles, 2 seconds each
            print(f"\nCycle {cycle + 1}:")
            
            for equipment in monitored_equipment:
                reading = self.simulator.generate_sensor_reading(equipment)
                
                # Check for alerts
                status_icon = "🟢" if reading.status == "operational" else \
                             "🟡" if reading.status == "warning" else "🔴"
                
                print(f"  {status_icon} {reading.equipment_id}: "
                      f"T={reading.temperature:.1f}°C, "
                      f"V={reading.vibration:.1f}mm/s, "
                      f"Status={reading.status}")
                
                if reading.alerts:
                    for alert in reading.alerts:
                        print(f"    ⚠️  ALERT: {alert}")
            
            await asyncio.sleep(2)  # Wait 2 seconds
        
        print("\n✅ Real-time monitoring simulation completed")
    
    async def demo_failure_scenario(self):
        """Demonstrate equipment failure prediction scenario"""
        print("Simulating equipment failure prediction scenario...")
        
        # Select equipment for failure simulation
        target_equipment = self.simulator.equipment_fleet[0]
        print(f"Target Equipment: {target_equipment['id']} ({target_equipment['type']})")
        
        print("\nSimulating gradual equipment degradation...")
        
        # Simulate progressive failure over time
        degradation_steps = [
            ("Normal Operation", 0.0),
            ("Early Warning Signs", 0.3),
            ("Performance Degradation", 0.6),
            ("Critical Condition", 0.9),
            ("Imminent Failure", 1.0)
        ]
        
        failure_data = []
        
        for step_name, anomaly_prob in degradation_steps:
            print(f"\n{step_name} (Anomaly Probability: {anomaly_prob*100:.0f}%)")
            
            # Generate readings with increasing anomaly probability
            self.simulator.anomaly_probability = anomaly_prob
            
            step_readings = []
            for i in range(10):
                reading = self.simulator.generate_sensor_reading(target_equipment)
                step_readings.append(reading.__dict__)
                failure_data.append(reading.__dict__)
            
            # Calculate average metrics for this step
            temps = [r['temperature'] for r in step_readings]
            vibrations = [r['vibration'] for r in step_readings]
            statuses = [r['status'] for r in step_readings]
            
            print(f"  Avg Temperature: {np.mean(temps):.1f}°C")
            print(f"  Avg Vibration: {np.mean(vibrations):.1f} mm/s")
            print(f"  Status Distribution: {dict(pd.Series(statuses).value_counts())}")
            
            # Count alerts
            all_alerts = []
            for r in step_readings:
                all_alerts.extend(r['alerts'])
            
            if all_alerts:
                print(f"  Alerts Generated: {len(all_alerts)}")
                unique_alerts = list(set(all_alerts))
                for alert in unique_alerts[:2]:  # Show first 2 unique alerts
                    print(f"    - {alert}")
        
        print(f"\n📊 Failure Scenario Summary:")
        print(f"  Total Data Points: {len(failure_data)}")
        print(f"  Equipment Status Progression: Normal → Warning → Critical → Failure")
        print(f"  Key Indicators: Temperature rise, Vibration increase, Multiple alerts")
        
        # Reset anomaly probability
        self.simulator.anomaly_probability = 0.05
    
    async def demo_performance_metrics(self):
        """Demonstrate system performance metrics"""
        print("Measuring system performance metrics...")
        
        # Data generation performance
        start_time = time.time()
        large_batch = self.simulator.generate_batch_readings(1000)
        generation_time = time.time() - start_time
        
        print(f"Data Generation Performance:")
        print(f"  Generated 1000 readings in {generation_time:.2f} seconds")
        print(f"  Rate: {1000/generation_time:.0f} readings/second")
        
        # Data validation performance
        start_time = time.time()
        validation_results = self.quality_checker.validate_batch(large_batch)
        validation_time = time.time() - start_time
        
        print(f"\nData Validation Performance:")
        print(f"  Validated 1000 readings in {validation_time:.2f} seconds")
        print(f"  Rate: {1000/validation_time:.0f} validations/second")
        print(f"  Validation Rate: {validation_results['valid_records']/validation_results['total_records']*100:.1f}%")
        
        # Memory usage estimation
        import sys
        data_size = sys.getsizeof(large_batch) / 1024 / 1024  # MB
        print(f"\nMemory Usage:")
        print(f"  1000 readings: {data_size:.2f} MB")
        print(f"  Estimated daily storage (100 equipment, 10s intervals): {data_size * 864:.0f} MB")
        
        # System capacity estimates
        print(f"\nSystem Capacity Estimates:")
        print(f"  Data Ingestion: {1000/generation_time * 60:.0f} readings/minute")
        print(f"  Data Processing: {1000/validation_time * 60:.0f} validations/minute")
        print(f"  Daily Data Volume: ~{data_size * 864:.1f} MB/day")


async def main():
    """Main demo function"""
    demo = SystemDemo()
    
    print("🎯 Mining Equipment Predictive Maintenance System")
    print("Interactive Demo & System Validation")
    print("=" * 60)
    
    print("\nDemo Options:")
    print("1. Run complete interactive demo")
    print("2. Quick system validation")
    print("3. Performance benchmarks only")
    
    choice = input("\nSelect option (1-3): ").strip()
    
    if choice == "1":
        await demo.run_complete_demo()
    elif choice == "2":
        print("\n🔍 Running Quick System Validation...")
        await demo.demo_sensor_simulation()
        await demo.demo_data_quality()
        await demo.demo_performance_metrics()
    elif choice == "3":
        print("\n⚡ Running Performance Benchmarks...")
        await demo.demo_performance_metrics()
    else:
        print("Invalid option selected")
        return
    
    print("\n🎉 Demo completed successfully!")
    print("\nNext Steps:")
    print("1. Start the full system: python scripts/start_system.py")
    print("2. Access the dashboard: http://localhost:8080/dashboard.html")
    print("3. Explore the API: http://localhost:8000/docs")


if __name__ == "__main__":
    asyncio.run(main())
