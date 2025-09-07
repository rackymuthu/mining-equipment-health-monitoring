"""
Data Quality and Schema Validation for Mining Equipment Sensor Data
Validates incoming sensor data against predefined schemas and quality rules
"""

import json
import logging
from typing import Dict, List, Optional, Tuple, Any
from datetime import datetime, timezone
from dataclasses import dataclass
from enum import Enum

from pydantic import BaseModel, ValidationError, Field, validator
import pandas as pd
import numpy as np

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class ValidationSeverity(Enum):
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


@dataclass
class ValidationResult:
    """Result of data validation"""
    is_valid: bool
    severity: ValidationSeverity
    field_name: Optional[str]
    message: str
    suggested_fix: Optional[str] = None
    original_value: Any = None
    corrected_value: Any = None


class SensorDataSchema(BaseModel):
    """Pydantic schema for sensor data validation"""
    equipment_id: str = Field(..., min_length=1, max_length=100)
    equipment_type: str = Field(..., regex=r'^(excavator|drilling_rig|truck|conveyor_belt)$')
    site_location: str = Field(..., min_length=1, max_length=50)
    timestamp: str = Field(...)
    temperature: float = Field(..., ge=-50, le=200)  # Celsius
    vibration: float = Field(..., ge=0, le=50)  # mm/s RMS
    fuel_level: float = Field(..., ge=0, le=100)  # percentage
    hydraulic_pressure: float = Field(..., ge=0, le=1000)  # bar
    engine_rpm: float = Field(..., ge=0, le=5000)
    oil_pressure: float = Field(..., ge=0, le=20)  # bar
    coolant_temperature: float = Field(..., ge=-50, le=200)  # Celsius
    battery_voltage: float = Field(..., ge=8.0, le=16.0)  # volts
    gps_latitude: float = Field(..., ge=-90, le=90)
    gps_longitude: float = Field(..., ge=-180, le=180)
    operating_hours: float = Field(..., ge=0)
    load_weight: float = Field(..., ge=0)  # tons
    status: str = Field(..., regex=r'^(operational|maintenance|warning|critical|offline)$')
    alerts: List[str] = Field(default_factory=list)

    @validator('timestamp')
    def validate_timestamp(cls, v):
        try:
            # Try to parse the timestamp
            dt = datetime.fromisoformat(v.replace('Z', '+00:00'))
            # Check if timestamp is reasonable (not too far in future/past)
            now = datetime.now(timezone.utc)
            if abs((dt - now).total_seconds()) > 86400:  # 24 hours
                raise ValueError("Timestamp is more than 24 hours from current time")
            return v
        except ValueError as e:
            raise ValueError(f"Invalid timestamp format: {e}")

    @validator('equipment_id')
    def validate_equipment_id(cls, v):
        if not v or v.isspace():
            raise ValueError("Equipment ID cannot be empty or whitespace")
        return v.strip()


class DataQualityChecker:
    """Comprehensive data quality checker for sensor data"""
    
    def __init__(self, config: Optional[Dict] = None):
        """
        Initialize data quality checker
        
        Args:
            config: Configuration dictionary with quality thresholds
        """
        self.config = config or self._default_config()
        self.validation_stats = {
            'total_records': 0,
            'valid_records': 0,
            'invalid_records': 0,
            'warnings': 0,
            'errors': 0,
            'critical_errors': 0,
            'field_errors': {}
        }
    
    def _default_config(self) -> Dict:
        """Default configuration for data quality checks"""
        return {
            'max_missing_percent': 5.0,
            'duplicate_check_window': 300,  # seconds
            'outlier_std_threshold': 3.0,
            'equipment_type_ranges': {
                'excavator': {
                    'temperature': (60, 110),
                    'vibration': (1.0, 15.0),
                    'hydraulic_pressure': (150, 400),
                    'engine_rpm': (800, 2500)
                },
                'drilling_rig': {
                    'temperature': (65, 120),
                    'vibration': (2.0, 20.0),
                    'hydraulic_pressure': (200, 450),
                    'engine_rpm': (1000, 3000)
                },
                'truck': {
                    'temperature': (55, 100),
                    'vibration': (1.0, 10.0),
                    'hydraulic_pressure': (100, 300),
                    'engine_rpm': (600, 2200)
                },
                'conveyor_belt': {
                    'temperature': (30, 80),
                    'vibration': (0.5, 8.0),
                    'hydraulic_pressure': (30, 200),
                    'engine_rpm': (300, 1500)
                }
            }
        }
    
    def validate_schema(self, data: Dict) -> List[ValidationResult]:
        """
        Validate data against the sensor data schema
        
        Args:
            data: Dictionary containing sensor data
            
        Returns:
            List of validation results
        """
        results = []
        
        try:
            # Validate using Pydantic schema
            validated_data = SensorDataSchema(**data)
            results.append(ValidationResult(
                is_valid=True,
                severity=ValidationSeverity.INFO,
                field_name=None,
                message="Schema validation passed"
            ))
            
        except ValidationError as e:
            for error in e.errors():
                field_name = '.'.join(str(loc) for loc in error['loc'])
                results.append(ValidationResult(
                    is_valid=False,
                    severity=ValidationSeverity.ERROR,
                    field_name=field_name,
                    message=f"Schema validation failed: {error['msg']}",
                    original_value=error.get('input'),
                    suggested_fix=self._suggest_schema_fix(error)
                ))
        
        return results
    
    def _suggest_schema_fix(self, error: Dict) -> Optional[str]:
        """Suggest fixes for schema validation errors"""
        error_type = error['type']
        field = '.'.join(str(loc) for loc in error['loc'])
        
        if error_type == 'value_error.missing':
            return f"Add required field '{field}'"
        elif error_type == 'type_error':
            return f"Convert '{field}' to correct data type"
        elif 'greater_than' in error_type:
            return f"Ensure '{field}' is greater than minimum allowed value"
        elif 'less_than' in error_type:
            return f"Ensure '{field}' is less than maximum allowed value"
        elif error_type == 'value_error.str.regex':
            return f"Ensure '{field}' matches expected format/values"
        
        return None
    
    def check_data_completeness(self, data: Dict) -> List[ValidationResult]:
        """Check for missing or null values"""
        results = []
        required_fields = [
            'equipment_id', 'equipment_type', 'site_location', 'timestamp',
            'temperature', 'vibration', 'fuel_level', 'hydraulic_pressure'
        ]
        
        missing_fields = []
        null_fields = []
        
        for field in required_fields:
            if field not in data:
                missing_fields.append(field)
            elif data[field] is None or data[field] == '':
                null_fields.append(field)
        
        if missing_fields:
            results.append(ValidationResult(
                is_valid=False,
                severity=ValidationSeverity.CRITICAL,
                field_name=', '.join(missing_fields),
                message=f"Missing required fields: {missing_fields}",
                suggested_fix="Add missing fields to the data"
            ))
        
        if null_fields:
            results.append(ValidationResult(
                is_valid=False,
                severity=ValidationSeverity.ERROR,
                field_name=', '.join(null_fields),
                message=f"Null values in required fields: {null_fields}",
                suggested_fix="Provide valid values for null fields"
            ))
        
        if not missing_fields and not null_fields:
            results.append(ValidationResult(
                is_valid=True,
                severity=ValidationSeverity.INFO,
                field_name=None,
                message="Data completeness check passed"
            ))
        
        return results
    
    def check_business_rules(self, data: Dict) -> List[ValidationResult]:
        """Check business-specific validation rules"""
        results = []
        
        if 'equipment_type' not in data:
            return results
        
        equipment_type = data.get('equipment_type')
        if equipment_type not in self.config['equipment_type_ranges']:
            results.append(ValidationResult(
                is_valid=False,
                severity=ValidationSeverity.WARNING,
                field_name='equipment_type',
                message=f"Unknown equipment type: {equipment_type}",
                original_value=equipment_type
            ))
            return results
        
        ranges = self.config['equipment_type_ranges'][equipment_type]
        
        # Check sensor values against equipment-specific ranges
        for sensor, (min_val, max_val) in ranges.items():
            if sensor in data and data[sensor] is not None:
                value = data[sensor]
                if not (min_val <= value <= max_val):
                    severity = ValidationSeverity.WARNING
                    if sensor in ['temperature', 'oil_pressure']:
                        severity = ValidationSeverity.CRITICAL
                    
                    results.append(ValidationResult(
                        is_valid=False,
                        severity=severity,
                        field_name=sensor,
                        message=f"{sensor} value {value} outside expected range [{min_val}, {max_val}] for {equipment_type}",
                        original_value=value,
                        suggested_fix=f"Check sensor calibration or equipment condition"
                    ))
        
        # Check logical relationships
        if data.get('fuel_level', 100) < 10 and data.get('status') == 'operational':
            results.append(ValidationResult(
                is_valid=False,
                severity=ValidationSeverity.WARNING,
                field_name='fuel_level',
                message="Low fuel level but equipment status is operational",
                suggested_fix="Consider updating status to 'warning' or refuel equipment"
            ))
        
        # Check alert consistency
        if data.get('alerts') and data.get('status') == 'operational':
            results.append(ValidationResult(
                is_valid=False,
                severity=ValidationSeverity.WARNING,
                field_name='status',
                message="Equipment has alerts but status is operational",
                suggested_fix="Update status to reflect alert conditions"
            ))
        
        return results
    
    def detect_outliers(self, data_batch: List[Dict], 
                       equipment_id: str = None) -> List[ValidationResult]:
        """Detect statistical outliers in sensor data"""
        results = []
        
        if len(data_batch) < 10:
            return results  # Need sufficient data for outlier detection
        
        # Filter data for specific equipment if provided
        if equipment_id:
            data_batch = [d for d in data_batch if d.get('equipment_id') == equipment_id]
        
        if len(data_batch) < 10:
            return results
        
        # Convert to DataFrame for analysis
        df = pd.DataFrame(data_batch)
        numeric_columns = ['temperature', 'vibration', 'hydraulic_pressure', 
                          'engine_rpm', 'oil_pressure', 'fuel_level']
        
        for col in numeric_columns:
            if col in df.columns:
                values = pd.to_numeric(df[col], errors='coerce').dropna()
                if len(values) < 5:
                    continue
                
                mean_val = values.mean()
                std_val = values.std()
                threshold = self.config['outlier_std_threshold']
                
                # Find outliers
                outliers = values[abs(values - mean_val) > threshold * std_val]
                
                if len(outliers) > 0:
                    results.append(ValidationResult(
                        is_valid=False,
                        severity=ValidationSeverity.WARNING,
                        field_name=col,
                        message=f"Detected {len(outliers)} outliers in {col}",
                        suggested_fix="Investigate sensor readings or equipment condition"
                    ))
        
        return results
    
    def validate_record(self, data: Dict) -> Tuple[bool, List[ValidationResult]]:
        """
        Comprehensive validation of a single sensor data record
        
        Args:
            data: Sensor data dictionary
            
        Returns:
            Tuple of (is_valid, list_of_validation_results)
        """
        all_results = []
        
        # Update statistics
        self.validation_stats['total_records'] += 1
        
        # Run all validation checks
        all_results.extend(self.validate_schema(data))
        all_results.extend(self.check_data_completeness(data))
        all_results.extend(self.check_business_rules(data))
        
        # Determine overall validity
        has_errors = any(not r.is_valid and r.severity in [ValidationSeverity.ERROR, ValidationSeverity.CRITICAL] 
                        for r in all_results)
        
        # Update statistics
        if has_errors:
            self.validation_stats['invalid_records'] += 1
        else:
            self.validation_stats['valid_records'] += 1
        
        # Count by severity
        for result in all_results:
            if result.severity == ValidationSeverity.WARNING:
                self.validation_stats['warnings'] += 1
            elif result.severity == ValidationSeverity.ERROR:
                self.validation_stats['errors'] += 1
            elif result.severity == ValidationSeverity.CRITICAL:
                self.validation_stats['critical_errors'] += 1
            
            # Track field-specific errors
            if result.field_name and not result.is_valid:
                field = result.field_name
                if field not in self.validation_stats['field_errors']:
                    self.validation_stats['field_errors'][field] = 0
                self.validation_stats['field_errors'][field] += 1
        
        return not has_errors, all_results
    
    def validate_batch(self, data_batch: List[Dict]) -> Dict:
        """
        Validate a batch of sensor data records
        
        Args:
            data_batch: List of sensor data dictionaries
            
        Returns:
            Dictionary with validation summary and details
        """
        batch_results = {
            'total_records': len(data_batch),
            'valid_records': 0,
            'invalid_records': 0,
            'validation_details': [],
            'outliers': []
        }
        
        # Validate each record
        for i, data in enumerate(data_batch):
            is_valid, results = self.validate_record(data)
            
            if is_valid:
                batch_results['valid_records'] += 1
            else:
                batch_results['invalid_records'] += 1
                batch_results['validation_details'].append({
                    'record_index': i,
                    'equipment_id': data.get('equipment_id', 'unknown'),
                    'results': [
                        {
                            'field': r.field_name,
                            'severity': r.severity.value,
                            'message': r.message,
                            'suggested_fix': r.suggested_fix
                        } for r in results if not r.is_valid
                    ]
                })
        
        # Check for outliers across the batch
        outlier_results = self.detect_outliers(data_batch)
        batch_results['outliers'] = [
            {
                'field': r.field_name,
                'message': r.message
            } for r in outlier_results
        ]
        
        return batch_results
    
    def get_validation_stats(self) -> Dict:
        """Get comprehensive validation statistics"""
        total = self.validation_stats['total_records']
        if total == 0:
            return self.validation_stats
        
        stats = self.validation_stats.copy()
        stats['validation_rate'] = round(stats['valid_records'] / total * 100, 2)
        stats['error_rate'] = round(stats['invalid_records'] / total * 100, 2)
        stats['warning_rate'] = round(stats['warnings'] / total * 100, 2)
        
        return stats
    
    def reset_stats(self):
        """Reset validation statistics"""
        self.validation_stats = {
            'total_records': 0,
            'valid_records': 0,
            'invalid_records': 0,
            'warnings': 0,
            'errors': 0,
            'critical_errors': 0,
            'field_errors': {}
        }


def main():
    """Example usage of the data quality checker"""
    checker = DataQualityChecker()
    
    # Example valid data
    valid_data = {
        'equipment_id': 'excavator_12345',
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
    
    # Example invalid data
    invalid_data = {
        'equipment_id': '',  # Invalid: empty
        'equipment_type': 'invalid_type',  # Invalid: not in enum
        'timestamp': 'invalid_timestamp',  # Invalid: bad format
        'temperature': 250.0,  # Invalid: too high
        'vibration': -5.0,  # Invalid: negative
        'fuel_level': 150.0,  # Invalid: over 100%
    }
    
    print("=== Validating Valid Data ===")
    is_valid, results = checker.validate_record(valid_data)
    print(f"Valid: {is_valid}")
    for result in results:
        print(f"  {result.severity.value}: {result.message}")
    
    print("\n=== Validating Invalid Data ===")
    is_valid, results = checker.validate_record(invalid_data)
    print(f"Valid: {is_valid}")
    for result in results:
        if not result.is_valid:
            print(f"  {result.severity.value} in {result.field_name}: {result.message}")
            if result.suggested_fix:
                print(f"    Fix: {result.suggested_fix}")
    
    print("\n=== Validation Statistics ===")
    stats = checker.get_validation_stats()
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
