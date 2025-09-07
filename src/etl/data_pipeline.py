"""
ETL Data Pipeline for Mining Equipment Predictive Maintenance
Handles data extraction, transformation, and loading for data warehouse integration
"""

import logging
import os
from typing import Dict, List, Optional, Any, Callable
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
from dataclasses import dataclass
from abc import ABC, abstractmethod

from ..storage.influxdb_client import InfluxDBClient
from ..data_quality.schema_validator import DataQualityChecker

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@dataclass
class ETLJobConfig:
    """Configuration for ETL jobs"""
    job_name: str
    source_type: str  # 'influxdb', 'kafka', 'file', 'api'
    target_type: str  # 'snowflake', 'redshift', 'bigquery', 'postgres'
    schedule: str     # cron expression
    batch_size: int = 1000
    lookback_hours: int = 24
    enable_quality_checks: bool = True
    retry_attempts: int = 3
    timeout_seconds: int = 3600


class DataSource(ABC):
    """Abstract base class for data sources"""
    
    @abstractmethod
    def extract(self, config: ETLJobConfig, start_time: datetime, end_time: datetime) -> pd.DataFrame:
        """Extract data from source"""
        pass


class DataTarget(ABC):
    """Abstract base class for data targets"""
    
    @abstractmethod
    def load(self, df: pd.DataFrame, config: ETLJobConfig) -> bool:
        """Load data to target"""
        pass


class InfluxDBSource(DataSource):
    """InfluxDB data source"""
    
    def __init__(self, client: InfluxDBClient = None):
        self.client = client or InfluxDBClient()
        
    def extract(self, config: ETLJobConfig, start_time: datetime, end_time: datetime) -> pd.DataFrame:
        """Extract sensor data from InfluxDB"""
        try:
            if not self.client.client:
                self.client.connect()
            
            # Convert datetime to InfluxDB format
            start_str = start_time.strftime('%Y-%m-%dT%H:%M:%SZ')
            end_str = end_time.strftime('%Y-%m-%dT%H:%M:%SZ')
            
            # Query data
            data_points = self.client.query_sensor_data(
                start_time=start_str,
                end_time=end_str
            )
            
            if not data_points:
                logger.warning(f"No data found for period {start_time} to {end_time}")
                return pd.DataFrame()
            
            # Convert to DataFrame
            df = pd.DataFrame(data_points)
            
            # Pivot to get one row per timestamp/equipment
            if not df.empty:
                df_pivot = df.pivot_table(
                    index=['time', 'equipment_id', 'equipment_type', 'site_location', 'status'],
                    columns='field',
                    values='value',
                    aggfunc='first'
                ).reset_index()
                
                # Flatten column names
                df_pivot.columns.name = None
                
                logger.info(f"Extracted {len(df_pivot)} records from InfluxDB")
                return df_pivot
            
            return pd.DataFrame()
            
        except Exception as e:
            logger.error(f"Error extracting from InfluxDB: {e}")
            return pd.DataFrame()


class PostgreSQLTarget(DataTarget):
    """PostgreSQL data warehouse target"""
    
    def __init__(self, connection_string: str):
        self.connection_string = connection_string
        
    def load(self, df: pd.DataFrame, config: ETLJobConfig) -> bool:
        """Load data to PostgreSQL"""
        try:
            import psycopg2
            from sqlalchemy import create_engine
            
            if df.empty:
                logger.warning("No data to load")
                return True
            
            # Create database engine
            engine = create_engine(self.connection_string)
            
            # Define table schema based on job config
            table_name = f"sensor_data_{config.job_name.lower()}"
            
            # Load data
            df.to_sql(
                table_name,
                engine,
                if_exists='append',
                index=False,
                method='multi',
                chunksize=config.batch_size
            )
            
            logger.info(f"Loaded {len(df)} records to {table_name}")
            return True
            
        except Exception as e:
            logger.error(f"Error loading to PostgreSQL: {e}")
            return False


class FileTarget(DataTarget):
    """File system target (CSV, Parquet)"""
    
    def __init__(self, base_path: str, file_format: str = 'parquet'):
        self.base_path = base_path
        self.file_format = file_format
        os.makedirs(base_path, exist_ok=True)
        
    def load(self, df: pd.DataFrame, config: ETLJobConfig) -> bool:
        """Load data to file system"""
        try:
            if df.empty:
                logger.warning("No data to load")
                return True
            
            # Create filename with timestamp
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            filename = f"{config.job_name}_{timestamp}.{self.file_format}"
            filepath = os.path.join(self.base_path, filename)
            
            # Save based on format
            if self.file_format == 'parquet':
                df.to_parquet(filepath, index=False)
            elif self.file_format == 'csv':
                df.to_csv(filepath, index=False)
            else:
                raise ValueError(f"Unsupported file format: {self.file_format}")
            
            logger.info(f"Saved {len(df)} records to {filepath}")
            return True
            
        except Exception as e:
            logger.error(f"Error saving to file: {e}")
            return False


class DataTransformer:
    """Data transformation utilities"""
    
    def __init__(self):
        self.quality_checker = DataQualityChecker()
    
    def clean_data(self, df: pd.DataFrame) -> pd.DataFrame:
        """Clean and standardize data"""
        if df.empty:
            return df
        
        df_clean = df.copy()
        
        # Handle missing values
        numeric_columns = df_clean.select_dtypes(include=[np.number]).columns
        for col in numeric_columns:
            # Fill with forward fill, then backward fill, then median
            df_clean[col] = df_clean[col].fillna(method='ffill').fillna(method='bfill')
            if df_clean[col].isna().any():
                df_clean[col] = df_clean[col].fillna(df_clean[col].median())
        
        # Handle categorical missing values
        categorical_columns = df_clean.select_dtypes(include=['object']).columns
        for col in categorical_columns:
            df_clean[col] = df_clean[col].fillna('unknown')
        
        # Remove duplicates
        initial_count = len(df_clean)
        df_clean = df_clean.drop_duplicates()
        if len(df_clean) < initial_count:
            logger.info(f"Removed {initial_count - len(df_clean)} duplicate records")
        
        # Handle outliers (cap at 99th percentile)
        for col in numeric_columns:
            if col in df_clean.columns:
                upper_limit = df_clean[col].quantile(0.99)
                lower_limit = df_clean[col].quantile(0.01)
                df_clean[col] = df_clean[col].clip(lower=lower_limit, upper=upper_limit)
        
        return df_clean
    
    def enrich_data(self, df: pd.DataFrame) -> pd.DataFrame:
        """Enrich data with additional calculated fields"""
        if df.empty:
            return df
        
        df_enriched = df.copy()
        
        # Add time-based features
        if 'time' in df_enriched.columns:
            df_enriched['time'] = pd.to_datetime(df_enriched['time'])
            df_enriched['hour'] = df_enriched['time'].dt.hour
            df_enriched['day_of_week'] = df_enriched['time'].dt.dayofweek
            df_enriched['is_weekend'] = df_enriched['day_of_week'].isin([5, 6])
            df_enriched['shift'] = df_enriched['hour'].apply(
                lambda x: 'night' if x < 6 or x >= 22 else 'day'
            )
        
        # Add equipment health indicators
        if all(col in df_enriched.columns for col in ['temperature', 'oil_pressure', 'vibration']):
            # Simple health score (0-100)
            temp_score = np.clip(100 - (df_enriched['temperature'] - 70) * 2, 0, 100)
            oil_score = np.clip(df_enriched['oil_pressure'] * 20, 0, 100)
            vib_score = np.clip(100 - df_enriched['vibration'] * 10, 0, 100)
            
            df_enriched['health_score'] = (temp_score + oil_score + vib_score) / 3
            df_enriched['health_category'] = pd.cut(
                df_enriched['health_score'],
                bins=[0, 30, 60, 80, 100],
                labels=['critical', 'poor', 'fair', 'good']
            )
        
        # Add maintenance indicators
        if 'operating_hours' in df_enriched.columns:
            df_enriched['maintenance_due'] = df_enriched['operating_hours'] % 500 < 50
            df_enriched['hours_since_maintenance'] = df_enriched['operating_hours'] % 500
        
        return df_enriched
    
    def validate_data(self, df: pd.DataFrame) -> Tuple[pd.DataFrame, Dict]:
        """Validate data quality and return clean data with validation report"""
        if df.empty:
            return df, {'valid_records': 0, 'invalid_records': 0, 'validation_rate': 100}
        
        # Convert DataFrame to list of dictionaries for validation
        records = df.to_dict('records')
        
        # Validate each record
        valid_records = []
        validation_stats = {
            'total_records': len(records),
            'valid_records': 0,
            'invalid_records': 0,
            'validation_errors': []
        }
        
        for i, record in enumerate(records):
            try:
                is_valid, results = self.quality_checker.validate_record(record)
                if is_valid:
                    valid_records.append(record)
                    validation_stats['valid_records'] += 1
                else:
                    validation_stats['invalid_records'] += 1
                    validation_stats['validation_errors'].extend([
                        f"Record {i}: {r.message}" for r in results if not r.is_valid
                    ])
            except Exception as e:
                logger.warning(f"Error validating record {i}: {e}")
                validation_stats['invalid_records'] += 1
        
        # Calculate validation rate
        validation_stats['validation_rate'] = (
            validation_stats['valid_records'] / validation_stats['total_records'] * 100
            if validation_stats['total_records'] > 0 else 100
        )
        
        # Convert back to DataFrame
        clean_df = pd.DataFrame(valid_records) if valid_records else pd.DataFrame()
        
        return clean_df, validation_stats


class ETLJob:
    """Individual ETL job"""
    
    def __init__(self, 
                 config: ETLJobConfig,
                 source: DataSource,
                 target: DataTarget,
                 transformer: DataTransformer = None):
        self.config = config
        self.source = source
        self.target = target
        self.transformer = transformer or DataTransformer()
        
        # Job statistics
        self.stats = {
            'runs': 0,
            'successful_runs': 0,
            'failed_runs': 0,
            'total_records_processed': 0,
            'last_run': None,
            'last_success': None,
            'last_error': None
        }
    
    def run(self, start_time: datetime = None, end_time: datetime = None) -> bool:
        """Execute the ETL job"""
        self.stats['runs'] += 1
        self.stats['last_run'] = datetime.now()
        
        try:
            # Set default time range
            if end_time is None:
                end_time = datetime.now()
            if start_time is None:
                start_time = end_time - timedelta(hours=self.config.lookback_hours)
            
            logger.info(f"Starting ETL job '{self.config.job_name}' for period {start_time} to {end_time}")
            
            # Extract data
            logger.info("Extracting data...")
            df = self.source.extract(self.config, start_time, end_time)
            
            if df.empty:
                logger.warning("No data extracted, skipping transformation and loading")
                self.stats['successful_runs'] += 1
                self.stats['last_success'] = datetime.now()
                return True
            
            # Transform data
            logger.info(f"Transforming {len(df)} records...")
            
            # Clean data
            df_clean = self.transformer.clean_data(df)
            
            # Enrich data
            df_enriched = self.transformer.enrich_data(df_clean)
            
            # Validate data if enabled
            if self.config.enable_quality_checks:
                df_validated, validation_stats = self.transformer.validate_data(df_enriched)
                logger.info(f"Data validation: {validation_stats['validation_rate']:.1f}% valid "
                           f"({validation_stats['valid_records']}/{validation_stats['total_records']})")
                
                if validation_stats['validation_rate'] < 50:
                    logger.error("Data validation rate too low, aborting job")
                    self.stats['failed_runs'] += 1
                    self.stats['last_error'] = "Data validation rate below threshold"
                    return False
                
                df_final = df_validated
            else:
                df_final = df_enriched
            
            # Load data
            logger.info(f"Loading {len(df_final)} records...")
            success = self.target.load(df_final, self.config)
            
            if success:
                self.stats['successful_runs'] += 1
                self.stats['total_records_processed'] += len(df_final)
                self.stats['last_success'] = datetime.now()
                logger.info(f"ETL job '{self.config.job_name}' completed successfully")
                return True
            else:
                self.stats['failed_runs'] += 1
                self.stats['last_error'] = "Failed to load data to target"
                logger.error(f"ETL job '{self.config.job_name}' failed during loading")
                return False
            
        except Exception as e:
            self.stats['failed_runs'] += 1
            self.stats['last_error'] = str(e)
            logger.error(f"ETL job '{self.config.job_name}' failed with error: {e}")
            return False
    
    def get_stats(self) -> Dict:
        """Get job statistics"""
        stats = self.stats.copy()
        if stats['runs'] > 0:
            stats['success_rate'] = stats['successful_runs'] / stats['runs'] * 100
        else:
            stats['success_rate'] = 0
        return stats


class ETLPipeline:
    """ETL pipeline manager"""
    
    def __init__(self):
        self.jobs = {}
        self.global_stats = {
            'pipelines_run': 0,
            'successful_pipelines': 0,
            'failed_pipelines': 0,
            'start_time': datetime.now()
        }
    
    def add_job(self, job: ETLJob):
        """Add an ETL job to the pipeline"""
        self.jobs[job.config.job_name] = job
        logger.info(f"Added ETL job '{job.config.job_name}' to pipeline")
    
    def run_job(self, job_name: str, start_time: datetime = None, end_time: datetime = None) -> bool:
        """Run a specific ETL job"""
        if job_name not in self.jobs:
            logger.error(f"Job '{job_name}' not found in pipeline")
            return False
        
        job = self.jobs[job_name]
        return job.run(start_time, end_time)
    
    def run_all_jobs(self, start_time: datetime = None, end_time: datetime = None) -> Dict[str, bool]:
        """Run all ETL jobs in the pipeline"""
        self.global_stats['pipelines_run'] += 1
        results = {}
        
        logger.info(f"Running {len(self.jobs)} ETL jobs...")
        
        for job_name, job in self.jobs.items():
            try:
                success = job.run(start_time, end_time)
                results[job_name] = success
                
                if success:
                    logger.info(f"✓ Job '{job_name}' completed successfully")
                else:
                    logger.error(f"✗ Job '{job_name}' failed")
                    
            except Exception as e:
                logger.error(f"✗ Job '{job_name}' failed with exception: {e}")
                results[job_name] = False
        
        # Update global stats
        if all(results.values()):
            self.global_stats['successful_pipelines'] += 1
        else:
            self.global_stats['failed_pipelines'] += 1
        
        success_count = sum(results.values())
        logger.info(f"Pipeline completed: {success_count}/{len(results)} jobs successful")
        
        return results
    
    def get_pipeline_stats(self) -> Dict:
        """Get comprehensive pipeline statistics"""
        stats = {
            'global_stats': self.global_stats.copy(),
            'job_stats': {name: job.get_stats() for name, job in self.jobs.items()}
        }
        
        # Calculate overall success rate
        total_runs = sum(job.stats['runs'] for job in self.jobs.values())
        total_successful = sum(job.stats['successful_runs'] for job in self.jobs.values())
        
        if total_runs > 0:
            stats['overall_success_rate'] = total_successful / total_runs * 100
        else:
            stats['overall_success_rate'] = 0
        
        stats['total_records_processed'] = sum(
            job.stats['total_records_processed'] for job in self.jobs.values()
        )
        
        return stats


def create_sample_pipeline() -> ETLPipeline:
    """Create a sample ETL pipeline for demonstration"""
    
    # Create pipeline
    pipeline = ETLPipeline()
    
    # Job 1: InfluxDB to File
    config1 = ETLJobConfig(
        job_name="sensor_data_to_file",
        source_type="influxdb",
        target_type="file",
        schedule="0 */6 * * *",  # Every 6 hours
        batch_size=1000,
        lookback_hours=6
    )
    
    source1 = InfluxDBSource()
    target1 = FileTarget("data/warehouse", "parquet")
    job1 = ETLJob(config1, source1, target1)
    pipeline.add_job(job1)
    
    # Job 2: Daily aggregation
    config2 = ETLJobConfig(
        job_name="daily_aggregation",
        source_type="influxdb",
        target_type="file",
        schedule="0 2 * * *",  # Daily at 2 AM
        batch_size=5000,
        lookback_hours=24
    )
    
    source2 = InfluxDBSource()
    target2 = FileTarget("data/aggregated", "parquet")
    job2 = ETLJob(config2, source2, target2)
    pipeline.add_job(job2)
    
    return pipeline


def main():
    """Example usage of ETL pipeline"""
    
    print("=== Creating ETL Pipeline ===")
    pipeline = create_sample_pipeline()
    
    print("\n=== Running ETL Jobs ===")
    results = pipeline.run_all_jobs()
    
    print(f"\nJob Results:")
    for job_name, success in results.items():
        status = "SUCCESS" if success else "FAILED"
        print(f"  {job_name}: {status}")
    
    print("\n=== Pipeline Statistics ===")
    stats = pipeline.get_pipeline_stats()
    print(f"Overall Success Rate: {stats['overall_success_rate']:.1f}%")
    print(f"Total Records Processed: {stats['total_records_processed']}")
    
    for job_name, job_stats in stats['job_stats'].items():
        print(f"\n{job_name}:")
        print(f"  Runs: {job_stats['runs']}")
        print(f"  Success Rate: {job_stats.get('success_rate', 0):.1f}%")
        print(f"  Records Processed: {job_stats['total_records_processed']}")


if __name__ == "__main__":
    main()
