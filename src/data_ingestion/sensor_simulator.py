"""
IoT Sensor Data Simulator for Mining Equipment
Generates realistic sensor data for various mining equipment types
"""

import json
import random
import time
import uuid
from datetime import datetime, timezone
from dataclasses import dataclass, asdict
from typing import Dict, List, Optional
from enum import Enum
import numpy as np


class EquipmentType(Enum):
    EXCAVATOR = "excavator"
    DRILLING_RIG = "drilling_rig"
    TRUCK = "truck"
    CONVEYOR_BELT = "conveyor_belt"


class EquipmentStatus(Enum):
    OPERATIONAL = "operational"
    MAINTENANCE = "maintenance"
    WARNING = "warning"
    CRITICAL = "critical"
    OFFLINE = "offline"


@dataclass
class SensorReading:
    """Individual sensor reading data structure"""
    equipment_id: str
    equipment_type: str
    site_location: str
    timestamp: str
    temperature: float  # Celsius
    vibration: float  # mm/s RMS
    fuel_level: float  # percentage
    hydraulic_pressure: float  # bar
    engine_rpm: float
    oil_pressure: float  # bar
    coolant_temperature: float  # Celsius
    battery_voltage: float  # volts
    gps_latitude: float
    gps_longitude: float
    operating_hours: float
    load_weight: float  # tons
    status: str
    alerts: List[str]


class MiningEquipmentSimulator:
    """Simulates realistic sensor data for different mining equipment"""
    
    def __init__(self):
        self.equipment_configs = {
            EquipmentType.EXCAVATOR: {
                "temperature_range": (70, 95),
                "vibration_range": (2.5, 8.0),
                "hydraulic_pressure_range": (200, 350),
                "engine_rpm_range": (1200, 2200),
                "oil_pressure_range": (3.5, 7.0),
                "load_weight_range": (15, 45)
            },
            EquipmentType.DRILLING_RIG: {
                "temperature_range": (75, 100),
                "vibration_range": (3.0, 12.0),
                "hydraulic_pressure_range": (250, 400),
                "engine_rpm_range": (1500, 2500),
                "oil_pressure_range": (4.0, 8.0),
                "load_weight_range": (0, 10)
            },
            EquipmentType.TRUCK: {
                "temperature_range": (65, 90),
                "vibration_range": (1.5, 6.0),
                "hydraulic_pressure_range": (150, 280),
                "engine_rpm_range": (800, 2000),
                "oil_pressure_range": (3.0, 6.5),
                "load_weight_range": (0, 100)
            },
            EquipmentType.CONVEYOR_BELT: {
                "temperature_range": (40, 70),
                "vibration_range": (0.5, 4.0),
                "hydraulic_pressure_range": (50, 150),
                "engine_rpm_range": (500, 1200),
                "oil_pressure_range": (2.0, 5.0),
                "load_weight_range": (5, 25)
            }
        }
        
        # Mining site locations (example coordinates)
        self.site_locations = {
            "Site_A": {"lat": -23.5505, "lon": 46.6333},  # Madagascar
            "Site_B": {"lat": -26.2041, "lon": 28.0473},  # South Africa
            "Site_C": {"lat": -12.0464, "lon": -77.0428}, # Peru
            "Site_D": {"lat": 64.0685, "lon": -21.9426},  # Iceland
        }
        
        self.equipment_fleet = self._initialize_fleet()
        self.anomaly_probability = 0.05  # 5% chance of anomaly per reading
        
    def _initialize_fleet(self) -> List[Dict]:
        """Initialize a fleet of mining equipment with unique IDs"""
        fleet = []
        equipment_counts = {
            EquipmentType.EXCAVATOR: 25,
            EquipmentType.DRILLING_RIG: 15,
            EquipmentType.TRUCK: 40,
            EquipmentType.CONVEYOR_BELT: 20
        }
        
        for eq_type, count in equipment_counts.items():
            for i in range(count):
                equipment = {
                    "id": f"{eq_type.value}_{str(uuid.uuid4())[:8]}",
                    "type": eq_type.value,
                    "site": random.choice(list(self.site_locations.keys())),
                    "install_date": datetime.now().replace(
                        year=random.randint(2018, 2023),
                        month=random.randint(1, 12),
                        day=random.randint(1, 28)
                    ),
                    "operating_hours": random.uniform(1000, 15000),
                    "last_maintenance": datetime.now().replace(
                        day=random.randint(1, 28)
                    ),
                    "status": EquipmentStatus.OPERATIONAL.value
                }
                fleet.append(equipment)
        
        return fleet
    
    def _add_noise(self, value: float, noise_factor: float = 0.1) -> float:
        """Add realistic noise to sensor readings"""
        noise = np.random.normal(0, value * noise_factor)
        return max(0, value + noise)
    
    def _generate_anomaly(self, equipment_type: EquipmentType, base_reading: Dict) -> Dict:
        """Generate anomalous readings that could indicate equipment failure"""
        anomaly_reading = base_reading.copy()
        anomaly_type = random.choice([
            "overheating", "high_vibration", "low_oil_pressure", 
            "hydraulic_failure", "engine_stress"
        ])
        
        if anomaly_type == "overheating":
            anomaly_reading["temperature"] *= random.uniform(1.3, 1.8)
            anomaly_reading["coolant_temperature"] *= random.uniform(1.4, 2.0)
            anomaly_reading["alerts"].append("CRITICAL: Engine overheating detected")
            anomaly_reading["status"] = EquipmentStatus.CRITICAL.value
            
        elif anomaly_type == "high_vibration":
            anomaly_reading["vibration"] *= random.uniform(2.0, 4.0)
            anomaly_reading["alerts"].append("WARNING: Excessive vibration detected")
            anomaly_reading["status"] = EquipmentStatus.WARNING.value
            
        elif anomaly_type == "low_oil_pressure":
            anomaly_reading["oil_pressure"] *= random.uniform(0.3, 0.7)
            anomaly_reading["alerts"].append("CRITICAL: Low oil pressure")
            anomaly_reading["status"] = EquipmentStatus.CRITICAL.value
            
        elif anomaly_type == "hydraulic_failure":
            anomaly_reading["hydraulic_pressure"] *= random.uniform(0.2, 0.6)
            anomaly_reading["alerts"].append("CRITICAL: Hydraulic system failure")
            anomaly_reading["status"] = EquipmentStatus.CRITICAL.value
            
        elif anomaly_type == "engine_stress":
            anomaly_reading["engine_rpm"] *= random.uniform(1.2, 1.6)
            anomaly_reading["temperature"] *= random.uniform(1.1, 1.3)
            anomaly_reading["alerts"].append("WARNING: Engine operating under stress")
            anomaly_reading["status"] = EquipmentStatus.WARNING.value
        
        return anomaly_reading
    
    def generate_sensor_reading(self, equipment: Dict) -> SensorReading:
        """Generate a single sensor reading for a piece of equipment"""
        eq_type = EquipmentType(equipment["type"])
        config = self.equipment_configs[eq_type]
        site_coords = self.site_locations[equipment["site"]]
        
        # Base sensor readings with realistic variations
        base_reading = {
            "temperature": self._add_noise(
                random.uniform(*config["temperature_range"])
            ),
            "vibration": self._add_noise(
                random.uniform(*config["vibration_range"])
            ),
            "fuel_level": max(5, min(100, 
                random.normalvariate(70, 20)
            )),
            "hydraulic_pressure": self._add_noise(
                random.uniform(*config["hydraulic_pressure_range"])
            ),
            "engine_rpm": self._add_noise(
                random.uniform(*config["engine_rpm_range"])
            ),
            "oil_pressure": self._add_noise(
                random.uniform(*config["oil_pressure_range"])
            ),
            "coolant_temperature": self._add_noise(
                random.uniform(75, 95)
            ),
            "battery_voltage": self._add_noise(
                random.uniform(12.0, 14.4)
            ),
            "load_weight": self._add_noise(
                random.uniform(*config["load_weight_range"])
            ),
            "alerts": []
        }
        
        # Add small GPS variations to simulate movement
        gps_variation = 0.001  # ~100m variation
        gps_lat = site_coords["lat"] + random.uniform(-gps_variation, gps_variation)
        gps_lon = site_coords["lon"] + random.uniform(-gps_variation, gps_variation)
        
        # Determine if this reading should be anomalous
        if random.random() < self.anomaly_probability:
            reading_data = self._generate_anomaly(eq_type, base_reading)
        else:
            reading_data = base_reading
            reading_data["status"] = equipment["status"]
        
        # Create the sensor reading object
        reading = SensorReading(
            equipment_id=equipment["id"],
            equipment_type=equipment["type"],
            site_location=equipment["site"],
            timestamp=datetime.now(timezone.utc).isoformat(),
            temperature=round(reading_data["temperature"], 2),
            vibration=round(reading_data["vibration"], 2),
            fuel_level=round(reading_data["fuel_level"], 1),
            hydraulic_pressure=round(reading_data["hydraulic_pressure"], 1),
            engine_rpm=round(reading_data["engine_rpm"], 0),
            oil_pressure=round(reading_data["oil_pressure"], 2),
            coolant_temperature=round(reading_data["coolant_temperature"], 2),
            battery_voltage=round(reading_data["battery_voltage"], 2),
            gps_latitude=round(gps_lat, 6),
            gps_longitude=round(gps_lon, 6),
            operating_hours=round(equipment["operating_hours"], 1),
            load_weight=round(reading_data["load_weight"], 1),
            status=reading_data["status"],
            alerts=reading_data["alerts"]
        )
        
        # Update equipment operating hours
        equipment["operating_hours"] += 0.003  # ~10 seconds of operation
        
        return reading
    
    def generate_batch_readings(self, batch_size: int = None) -> List[Dict]:
        """Generate a batch of sensor readings for random equipment"""
        if batch_size is None:
            batch_size = random.randint(10, 50)
        
        readings = []
        selected_equipment = random.sample(self.equipment_fleet, 
                                         min(batch_size, len(self.equipment_fleet)))
        
        for equipment in selected_equipment:
            reading = self.generate_sensor_reading(equipment)
            readings.append(asdict(reading))
        
        return readings
    
    def run_continuous_simulation(self, interval: float = 10.0, 
                                callback=None) -> None:
        """Run continuous sensor data generation"""
        print(f"Starting continuous sensor simulation...")
        print(f"Fleet size: {len(self.equipment_fleet)} pieces of equipment")
        print(f"Reading interval: {interval} seconds")
        
        try:
            while True:
                readings = self.generate_batch_readings()
                
                if callback:
                    callback(readings)
                else:
                    # Default: print readings to console
                    print(f"\n[{datetime.now()}] Generated {len(readings)} sensor readings")
                    for reading in readings[:3]:  # Show first 3 readings
                        print(f"  {reading['equipment_id']}: "
                              f"Temp={reading['temperature']}°C, "
                              f"Vib={reading['vibration']}mm/s, "
                              f"Status={reading['status']}")
                
                time.sleep(interval)
                
        except KeyboardInterrupt:
            print("\nSensor simulation stopped by user")


def main():
    """Example usage of the sensor simulator"""
    simulator = MiningEquipmentSimulator()
    
    # Generate a single batch of readings
    print("=== Single Batch Generation ===")
    readings = simulator.generate_batch_readings(5)
    for reading in readings:
        print(json.dumps(reading, indent=2))
    
    print("\n=== Starting Continuous Simulation ===")
    print("Press Ctrl+C to stop...")
    
    # Run continuous simulation
    simulator.run_continuous_simulation(interval=10.0)


if __name__ == "__main__":
    main()
