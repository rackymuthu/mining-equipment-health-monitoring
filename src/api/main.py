"""
FastAPI REST API for Mining Equipment Predictive Maintenance System
Provides endpoints for data access, monitoring, and system management
"""

import logging
from typing import Dict, List, Optional, Any
from datetime import datetime, timedelta
import json

from fastapi import FastAPI, HTTPException, Query, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
import uvicorn

from ..storage.influxdb_client import InfluxDBClient
from ..ml_models.anomaly_detection import EnsembleAnomalyDetector
from ..data_quality.schema_validator import DataQualityChecker
from ..etl.data_pipeline import ETLPipeline

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Initialize FastAPI app
app = FastAPI(
    title="Mining Equipment Predictive Maintenance API",
    description="Real-time monitoring and predictive maintenance for mining equipment",
    version="1.0.0"
)

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Global components
influxdb_client = InfluxDBClient()
anomaly_detector = EnsembleAnomalyDetector()
quality_checker = DataQualityChecker()
etl_pipeline = ETLPipeline()


# Pydantic models for API
class EquipmentStatus(BaseModel):
    equipment_id: str
    equipment_type: str
    site_location: str
    status: str
    last_update: datetime
    health_score: Optional[float] = None
    alerts: List[str] = []


class SensorReading(BaseModel):
    equipment_id: str
    equipment_type: str
    site_location: str
    timestamp: datetime
    temperature: float
    vibration: float
    fuel_level: float
    hydraulic_pressure: float
    engine_rpm: float
    oil_pressure: float
    coolant_temperature: float
    battery_voltage: float
    gps_latitude: float
    gps_longitude: float
    operating_hours: float
    load_weight: float
    status: str
    alerts: List[str] = []


class AnomalyAlert(BaseModel):
    equipment_id: str
    equipment_type: str
    site_location: str
    timestamp: datetime
    anomaly_score: float
    predicted_failure: Optional[str] = None
    recommended_action: str
    severity: str


class SystemHealth(BaseModel):
    status: str
    components: Dict[str, str]
    uptime: float
    total_equipment: int
    active_alerts: int
    data_quality_score: float


# Startup event
@app.on_event("startup")
async def startup_event():
    """Initialize system components on startup"""
    try:
        # Connect to InfluxDB
        if not influxdb_client.connect():
            logger.error("Failed to connect to InfluxDB")
        
        # Load ML models if they exist
        try:
            anomaly_detector.load_ensemble("models/")
            logger.info("Loaded anomaly detection models")
        except Exception as e:
            logger.warning(f"Could not load ML models: {e}")
        
        logger.info("API startup completed")
        
    except Exception as e:
        logger.error(f"Error during startup: {e}")


# Equipment endpoints
@app.get("/api/v1/equipment", response_model=List[EquipmentStatus])
async def get_all_equipment(
    site_location: Optional[str] = None,
    equipment_type: Optional[str] = None,
    status: Optional[str] = None
):
    """Get all equipment with current status"""
    try:
        # Query recent data from InfluxDB
        data_points = influxdb_client.query_sensor_data(
            equipment_type=equipment_type,
            site_location=site_location,
            start_time="-1h"
        )
        
        if not data_points:
            return []
        
        # Group by equipment and get latest status
        equipment_dict = {}
        for point in data_points:
            eq_id = point['equipment_id']
            if eq_id not in equipment_dict:
                equipment_dict[eq_id] = {
                    'equipment_id': eq_id,
                    'equipment_type': point['equipment_type'],
                    'site_location': point['site_location'],
                    'status': point['status'],
                    'last_update': point['time'],
                    'alerts': []
                }
            
            # Update with latest timestamp
            if point['time'] > equipment_dict[eq_id]['last_update']:
                equipment_dict[eq_id]['last_update'] = point['time']
                equipment_dict[eq_id]['status'] = point['status']
        
        # Filter by status if specified
        if status:
            equipment_dict = {k: v for k, v in equipment_dict.items() if v['status'] == status}
        
        return list(equipment_dict.values())
        
    except Exception as e:
        logger.error(f"Error getting equipment list: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/v1/equipment/{equipment_id}", response_model=EquipmentStatus)
async def get_equipment_details(equipment_id: str):
    """Get detailed information for specific equipment"""
    try:
        # Get latest data
        latest_data = influxdb_client.get_equipment_latest_data(equipment_id)
        
        if not latest_data:
            raise HTTPException(status_code=404, detail=f"Equipment {equipment_id} not found")
        
        return EquipmentStatus(
            equipment_id=latest_data['equipment_id'],
            equipment_type=latest_data['equipment_type'],
            site_location=latest_data['site_location'],
            status=latest_data['status'],
            last_update=latest_data['timestamp'],
            health_score=latest_data.get('health_score'),
            alerts=json.loads(latest_data.get('alerts', '[]')) if latest_data.get('alerts') else []
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error getting equipment details for {equipment_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/v1/equipment/{equipment_id}/sensor-data")
async def get_equipment_sensor_data(
    equipment_id: str,
    hours: int = Query(24, description="Hours of data to retrieve", ge=1, le=168),
    fields: Optional[str] = Query(None, description="Comma-separated list of fields to retrieve")
):
    """Get historical sensor data for equipment"""
    try:
        field_list = fields.split(',') if fields else None
        
        data_points = influxdb_client.query_sensor_data(
            equipment_id=equipment_id,
            start_time=f"-{hours}h",
            fields=field_list
        )
        
        if not data_points:
            return {"equipment_id": equipment_id, "data": []}
        
        return {
            "equipment_id": equipment_id,
            "time_range": f"last {hours} hours",
            "data_points": len(data_points),
            "data": data_points
        }
        
    except Exception as e:
        logger.error(f"Error getting sensor data for {equipment_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/v1/equipment/{equipment_id}/statistics")
async def get_equipment_statistics(
    equipment_id: str,
    time_range: str = Query("-24h", description="Time range for statistics")
):
    """Get statistical summary for equipment"""
    try:
        stats = influxdb_client.get_equipment_statistics(
            equipment_id=equipment_id,
            time_range=time_range
        )
        
        if not stats:
            raise HTTPException(status_code=404, detail=f"No statistics found for equipment {equipment_id}")
        
        return {
            "equipment_id": equipment_id,
            "time_range": time_range,
            "statistics": stats
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error getting statistics for {equipment_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# Anomaly detection endpoints
@app.post("/api/v1/anomaly-detection/predict")
async def predict_anomalies(sensor_data: List[Dict[str, Any]]):
    """Predict anomalies for given sensor data"""
    try:
        if not anomaly_detector.is_trained:
            raise HTTPException(status_code=503, detail="Anomaly detection models not available")
        
        # Convert to DataFrame
        import pandas as pd
        df = pd.DataFrame(sensor_data)
        
        # Make predictions
        results = anomaly_detector.predict(df)
        
        return {
            "predictions": results,
            "total_samples": len(sensor_data),
            "anomalies_detected": sum(results['ensemble_prediction'] == -1)
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error predicting anomalies: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/v1/alerts")
async def get_active_alerts(
    site_location: Optional[str] = None,
    equipment_type: Optional[str] = None,
    severity: Optional[str] = None,
    limit: int = Query(100, description="Maximum number of alerts to return")
):
    """Get active alerts"""
    try:
        # Query alert data from InfluxDB
        data_points = influxdb_client.query_sensor_data(
            equipment_type=equipment_type,
            site_location=site_location,
            start_time="-24h"
        )
        
        # Filter for records with alerts
        alerts = []
        for point in data_points:
            if point.get('alert_count', 0) > 0:
                alerts.append({
                    'equipment_id': point['equipment_id'],
                    'equipment_type': point['equipment_type'],
                    'site_location': point['site_location'],
                    'timestamp': point['time'],
                    'status': point['status'],
                    'alert_count': point.get('alert_count', 0)
                })
        
        # Sort by timestamp (most recent first) and limit
        alerts.sort(key=lambda x: x['timestamp'], reverse=True)
        return alerts[:limit]
        
    except Exception as e:
        logger.error(f"Error getting alerts: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# Data quality endpoints
@app.post("/api/v1/data-quality/validate")
async def validate_sensor_data(sensor_data: List[Dict[str, Any]]):
    """Validate sensor data quality"""
    try:
        # Validate batch
        validation_results = quality_checker.validate_batch(sensor_data)
        
        return {
            "validation_summary": validation_results,
            "data_quality_score": validation_results['valid_records'] / validation_results['total_records'] * 100 if validation_results['total_records'] > 0 else 0
        }
        
    except Exception as e:
        logger.error(f"Error validating data: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/v1/data-quality/stats")
async def get_data_quality_stats():
    """Get data quality statistics"""
    try:
        stats = quality_checker.get_validation_stats()
        return stats
        
    except Exception as e:
        logger.error(f"Error getting data quality stats: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# ETL endpoints
@app.post("/api/v1/etl/run-job/{job_name}")
async def run_etl_job(job_name: str, background_tasks: BackgroundTasks):
    """Run specific ETL job"""
    try:
        # Run job in background
        background_tasks.add_task(etl_pipeline.run_job, job_name)
        
        return {"message": f"ETL job '{job_name}' started", "status": "running"}
        
    except Exception as e:
        logger.error(f"Error running ETL job {job_name}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/v1/etl/stats")
async def get_etl_stats():
    """Get ETL pipeline statistics"""
    try:
        stats = etl_pipeline.get_pipeline_stats()
        return stats
        
    except Exception as e:
        logger.error(f"Error getting ETL stats: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# System monitoring endpoints
@app.get("/api/v1/system/health", response_model=SystemHealth)
async def get_system_health():
    """Get overall system health status"""
    try:
        # Check component health
        components = {}
        
        # Check InfluxDB
        try:
            if influxdb_client.client:
                health = influxdb_client.client.health()
                components['influxdb'] = 'healthy' if health.status == 'pass' else 'unhealthy'
            else:
                components['influxdb'] = 'disconnected'
        except:
            components['influxdb'] = 'error'
        
        # Check ML models
        components['ml_models'] = 'loaded' if anomaly_detector.is_trained else 'not_loaded'
        
        # Get system statistics
        total_equipment = len(influxdb_client.query_sensor_data(start_time="-1h"))
        active_alerts = len(influxdb_client.query_sensor_data(start_time="-1h"))  # Simplified
        
        # Calculate data quality score
        quality_stats = quality_checker.get_validation_stats()
        data_quality_score = quality_stats.get('validation_rate', 100)
        
        # Determine overall status
        overall_status = 'healthy'
        if components['influxdb'] != 'healthy':
            overall_status = 'degraded'
        if data_quality_score < 90:
            overall_status = 'warning'
        
        return SystemHealth(
            status=overall_status,
            components=components,
            uptime=0.0,  # Would calculate actual uptime
            total_equipment=total_equipment,
            active_alerts=active_alerts,
            data_quality_score=data_quality_score
        )
        
    except Exception as e:
        logger.error(f"Error getting system health: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/v1/dashboard/summary")
async def get_dashboard_summary():
    """Get summary data for dashboard"""
    try:
        # Get recent equipment data
        recent_data = influxdb_client.query_sensor_data(start_time="-1h")
        
        # Aggregate by status
        status_counts = {}
        site_counts = {}
        equipment_type_counts = {}
        
        for point in recent_data:
            status = point.get('status', 'unknown')
            site = point.get('site_location', 'unknown')
            eq_type = point.get('equipment_type', 'unknown')
            
            status_counts[status] = status_counts.get(status, 0) + 1
            site_counts[site] = site_counts.get(site, 0) + 1
            equipment_type_counts[eq_type] = equipment_type_counts.get(eq_type, 0) + 1
        
        # Get quality stats
        quality_stats = quality_checker.get_validation_stats()
        
        return {
            "total_equipment": len(set(point['equipment_id'] for point in recent_data)),
            "status_distribution": status_counts,
            "site_distribution": site_counts,
            "equipment_type_distribution": equipment_type_counts,
            "data_quality": {
                "validation_rate": quality_stats.get('validation_rate', 100),
                "total_records": quality_stats.get('total_records', 0),
                "error_rate": quality_stats.get('error_rate', 0)
            },
            "last_updated": datetime.now().isoformat()
        }
        
    except Exception as e:
        logger.error(f"Error getting dashboard summary: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# WebSocket endpoint for real-time updates
from fastapi import WebSocket, WebSocketDisconnect
import asyncio

class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)

    async def send_personal_message(self, message: str, websocket: WebSocket):
        await websocket.send_text(message)

    async def broadcast(self, message: str):
        for connection in self.active_connections:
            try:
                await connection.send_text(message)
            except:
                # Remove disconnected connections
                self.active_connections.remove(connection)

manager = ConnectionManager()

@app.websocket("/ws/realtime")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket endpoint for real-time data streaming"""
    await manager.connect(websocket)
    try:
        while True:
            # Send real-time updates every 30 seconds
            await asyncio.sleep(30)
            
            # Get latest system summary
            summary = await get_dashboard_summary()
            await manager.send_personal_message(json.dumps(summary), websocket)
            
    except WebSocketDisconnect:
        manager.disconnect(websocket)


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info"
    )
