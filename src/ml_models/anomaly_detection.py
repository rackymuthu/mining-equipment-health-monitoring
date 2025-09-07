"""
Anomaly Detection Models for Mining Equipment Predictive Maintenance
Implements multiple ML approaches for detecting equipment anomalies and predicting failures
"""

import logging
import pickle
import os
from typing import Dict, List, Tuple, Optional, Any
from datetime import datetime, timedelta
import warnings
warnings.filterwarnings('ignore')

import pandas as pd
import numpy as np
from sklearn.ensemble import IsolationForest, RandomForestClassifier
from sklearn.preprocessing import StandardScaler, RobustScaler
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report, confusion_matrix
from sklearn.cluster import DBSCAN
import joblib

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class FeatureEngineer:
    """Feature engineering for sensor data"""
    
    def __init__(self):
        self.scalers = {}
        self.feature_columns = []
    
    def create_features(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Create engineered features from raw sensor data
        
        Args:
            df: DataFrame with sensor data
            
        Returns:
            DataFrame with engineered features
        """
        df_features = df.copy()
        
        # Sort by equipment and timestamp
        df_features = df_features.sort_values(['equipment_id', 'timestamp'])
        
        # Time-based features
        df_features['timestamp'] = pd.to_datetime(df_features['timestamp'])
        df_features['hour'] = df_features['timestamp'].dt.hour
        df_features['day_of_week'] = df_features['timestamp'].dt.dayofweek
        df_features['is_weekend'] = df_features['day_of_week'].isin([5, 6]).astype(int)
        
        # Equipment age (operating hours)
        df_features['equipment_age_category'] = pd.cut(
            df_features['operating_hours'],
            bins=[0, 2000, 5000, 10000, float('inf')],
            labels=['new', 'moderate', 'high', 'very_high']
        )
        
        # Rolling statistics (grouped by equipment)
        window_sizes = [5, 10, 20]
        numeric_cols = ['temperature', 'vibration', 'hydraulic_pressure', 
                       'engine_rpm', 'oil_pressure', 'fuel_level']
        
        for col in numeric_cols:
            for window in window_sizes:
                # Rolling mean
                df_features[f'{col}_rolling_mean_{window}'] = (
                    df_features.groupby('equipment_id')[col]
                    .rolling(window=window, min_periods=1)
                    .mean()
                    .reset_index(level=0, drop=True)
                )
                
                # Rolling std
                df_features[f'{col}_rolling_std_{window}'] = (
                    df_features.groupby('equipment_id')[col]
                    .rolling(window=window, min_periods=1)
                    .std()
                    .reset_index(level=0, drop=True)
                )
                
                # Rolling min/max
                df_features[f'{col}_rolling_min_{window}'] = (
                    df_features.groupby('equipment_id')[col]
                    .rolling(window=window, min_periods=1)
                    .min()
                    .reset_index(level=0, drop=True)
                )
                
                df_features[f'{col}_rolling_max_{window}'] = (
                    df_features.groupby('equipment_id')[col]
                    .rolling(window=window, min_periods=1)
                    .max()
                    .reset_index(level=0, drop=True)
                )
        
        # Derived features
        df_features['temp_pressure_ratio'] = (
            df_features['temperature'] / (df_features['hydraulic_pressure'] + 1e-6)
        )
        df_features['vibration_rpm_ratio'] = (
            df_features['vibration'] / (df_features['engine_rpm'] + 1e-6)
        )
        df_features['oil_temp_diff'] = (
            df_features['temperature'] - df_features['coolant_temperature']
        )
        
        # Lag features
        lag_periods = [1, 3, 5]
        for col in numeric_cols:
            for lag in lag_periods:
                df_features[f'{col}_lag_{lag}'] = (
                    df_features.groupby('equipment_id')[col].shift(lag)
                )
        
        # Rate of change features
        for col in numeric_cols:
            df_features[f'{col}_diff'] = (
                df_features.groupby('equipment_id')[col].diff()
            )
            df_features[f'{col}_pct_change'] = (
                df_features.groupby('equipment_id')[col].pct_change()
            )
        
        # Equipment type encoding
        equipment_dummies = pd.get_dummies(df_features['equipment_type'], prefix='eq_type')
        df_features = pd.concat([df_features, equipment_dummies], axis=1)
        
        # Site location encoding
        site_dummies = pd.get_dummies(df_features['site_location'], prefix='site')
        df_features = pd.concat([df_features, site_dummies], axis=1)
        
        # Status encoding for supervised learning
        status_mapping = {
            'operational': 0,
            'warning': 1,
            'maintenance': 2,
            'critical': 3,
            'offline': 4
        }
        df_features['status_encoded'] = df_features['status'].map(status_mapping)
        
        # Alert features
        df_features['has_alerts'] = (df_features['alert_count'] > 0).astype(int)
        df_features['alert_severity'] = df_features['alert_count'].apply(
            lambda x: 'none' if x == 0 else 'low' if x <= 2 else 'high'
        )
        
        # Fill NaN values
        df_features = df_features.fillna(method='ffill').fillna(method='bfill').fillna(0)
        
        return df_features
    
    def select_features(self, df: pd.DataFrame) -> List[str]:
        """Select relevant features for modeling"""
        # Exclude non-feature columns
        exclude_cols = [
            'equipment_id', 'timestamp', 'site_location', 'equipment_type',
            'status', 'gps_latitude', 'gps_longitude', 'alerts'
        ]
        
        feature_cols = [col for col in df.columns if col not in exclude_cols]
        self.feature_columns = feature_cols
        return feature_cols


class AnomalyDetectionModel:
    """Base class for anomaly detection models"""
    
    def __init__(self, model_name: str):
        self.model_name = model_name
        self.model = None
        self.scaler = None
        self.feature_columns = []
        self.is_trained = False
        
    def prepare_data(self, df: pd.DataFrame, feature_cols: List[str]) -> np.ndarray:
        """Prepare data for model training/prediction"""
        X = df[feature_cols].copy()
        
        # Handle infinite values
        X = X.replace([np.inf, -np.inf], np.nan)
        X = X.fillna(0)
        
        return X.values
    
    def train(self, X: np.ndarray) -> bool:
        """Train the model (to be implemented by subclasses)"""
        raise NotImplementedError
    
    def predict(self, X: np.ndarray) -> np.ndarray:
        """Make predictions (to be implemented by subclasses)"""
        raise NotImplementedError
    
    def save_model(self, filepath: str):
        """Save trained model"""
        model_data = {
            'model': self.model,
            'scaler': self.scaler,
            'feature_columns': self.feature_columns,
            'model_name': self.model_name,
            'is_trained': self.is_trained
        }
        joblib.dump(model_data, filepath)
        logger.info(f"Model saved to {filepath}")
    
    def load_model(self, filepath: str):
        """Load trained model"""
        model_data = joblib.load(filepath)
        self.model = model_data['model']
        self.scaler = model_data['scaler']
        self.feature_columns = model_data['feature_columns']
        self.model_name = model_data['model_name']
        self.is_trained = model_data['is_trained']
        logger.info(f"Model loaded from {filepath}")


class IsolationForestDetector(AnomalyDetectionModel):
    """Isolation Forest for anomaly detection"""
    
    def __init__(self, contamination: float = 0.1, n_estimators: int = 100):
        super().__init__("IsolationForest")
        self.contamination = contamination
        self.n_estimators = n_estimators
        self.model = IsolationForest(
            contamination=contamination,
            n_estimators=n_estimators,
            random_state=42,
            n_jobs=-1
        )
        self.scaler = RobustScaler()
    
    def train(self, X: np.ndarray) -> bool:
        """Train Isolation Forest model"""
        try:
            # Scale features
            X_scaled = self.scaler.fit_transform(X)
            
            # Train model
            self.model.fit(X_scaled)
            self.is_trained = True
            
            logger.info(f"Isolation Forest trained on {X.shape[0]} samples with {X.shape[1]} features")
            return True
            
        except Exception as e:
            logger.error(f"Error training Isolation Forest: {e}")
            return False
    
    def predict(self, X: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
        """
        Predict anomalies
        
        Returns:
            Tuple of (predictions, scores) where predictions are -1 for anomalies, 1 for normal
        """
        if not self.is_trained:
            raise ValueError("Model not trained. Call train() first.")
        
        X_scaled = self.scaler.transform(X)
        predictions = self.model.predict(X_scaled)
        scores = self.model.score_samples(X_scaled)
        
        return predictions, scores


class DBSCANDetector(AnomalyDetectionModel):
    """DBSCAN clustering for anomaly detection"""
    
    def __init__(self, eps: float = 0.5, min_samples: int = 5):
        super().__init__("DBSCAN")
        self.eps = eps
        self.min_samples = min_samples
        self.model = DBSCAN(eps=eps, min_samples=min_samples, n_jobs=-1)
        self.scaler = StandardScaler()
    
    def train(self, X: np.ndarray) -> bool:
        """Train DBSCAN model"""
        try:
            # Scale features
            X_scaled = self.scaler.fit_transform(X)
            
            # Fit model
            self.model.fit(X_scaled)
            self.is_trained = True
            
            # Log cluster statistics
            labels = self.model.labels_
            n_clusters = len(set(labels)) - (1 if -1 in labels else 0)
            n_noise = list(labels).count(-1)
            
            logger.info(f"DBSCAN found {n_clusters} clusters with {n_noise} noise points")
            return True
            
        except Exception as e:
            logger.error(f"Error training DBSCAN: {e}")
            return False
    
    def predict(self, X: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
        """
        Predict anomalies using DBSCAN
        
        Returns:
            Tuple of (predictions, cluster_labels) where -1 indicates anomalies
        """
        if not self.is_trained:
            raise ValueError("Model not trained. Call train() first.")
        
        X_scaled = self.scaler.transform(X)
        cluster_labels = self.model.fit_predict(X_scaled)
        
        # Convert cluster labels to anomaly predictions
        predictions = np.where(cluster_labels == -1, -1, 1)
        
        return predictions, cluster_labels


class SupervisedAnomalyDetector(AnomalyDetectionModel):
    """Supervised Random Forest for anomaly detection using status labels"""
    
    def __init__(self, n_estimators: int = 100):
        super().__init__("RandomForest")
        self.n_estimators = n_estimators
        self.model = RandomForestClassifier(
            n_estimators=n_estimators,
            random_state=42,
            n_jobs=-1,
            class_weight='balanced'
        )
        self.scaler = StandardScaler()
    
    def train(self, X: np.ndarray, y: np.ndarray) -> bool:
        """Train supervised model"""
        try:
            # Scale features
            X_scaled = self.scaler.fit_transform(X)
            
            # Train model
            self.model.fit(X_scaled, y)
            self.is_trained = True
            
            # Feature importance
            if hasattr(self.model, 'feature_importances_'):
                feature_importance = self.model.feature_importances_
                logger.info(f"Top 5 important features: {np.argsort(feature_importance)[-5:]}")
            
            logger.info(f"Random Forest trained on {X.shape[0]} samples")
            return True
            
        except Exception as e:
            logger.error(f"Error training Random Forest: {e}")
            return False
    
    def predict(self, X: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
        """
        Predict equipment status
        
        Returns:
            Tuple of (predictions, probabilities)
        """
        if not self.is_trained:
            raise ValueError("Model not trained. Call train() first.")
        
        X_scaled = self.scaler.transform(X)
        predictions = self.model.predict(X_scaled)
        probabilities = self.model.predict_proba(X_scaled)
        
        return predictions, probabilities


class EnsembleAnomalyDetector:
    """Ensemble of multiple anomaly detection models"""
    
    def __init__(self):
        self.models = {
            'isolation_forest': IsolationForestDetector(contamination=0.1),
            'dbscan': DBSCANDetector(eps=0.5, min_samples=5),
            'random_forest': SupervisedAnomalyDetector(n_estimators=100)
        }
        self.feature_engineer = FeatureEngineer()
        self.is_trained = False
    
    def train(self, df: pd.DataFrame) -> Dict[str, bool]:
        """Train all models in the ensemble"""
        results = {}
        
        # Feature engineering
        logger.info("Creating features...")
        df_features = self.feature_engineer.create_features(df)
        feature_cols = self.feature_engineer.select_features(df_features)
        
        # Prepare data
        X = df_features[feature_cols].values
        X = np.nan_to_num(X, nan=0, posinf=0, neginf=0)
        
        # Train unsupervised models
        for model_name in ['isolation_forest', 'dbscan']:
            logger.info(f"Training {model_name}...")
            model = self.models[model_name]
            model.feature_columns = feature_cols
            success = model.train(X)
            results[model_name] = success
        
        # Train supervised model if status labels are available
        if 'status_encoded' in df_features.columns:
            logger.info("Training supervised model...")
            y = df_features['status_encoded'].values
            model = self.models['random_forest']
            model.feature_columns = feature_cols
            success = model.train(X, y)
            results['random_forest'] = success
        
        self.is_trained = all(results.values())
        return results
    
    def predict(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Make ensemble predictions"""
        if not self.is_trained:
            raise ValueError("Ensemble not trained. Call train() first.")
        
        # Feature engineering
        df_features = self.feature_engineer.create_features(df)
        feature_cols = self.feature_engineer.feature_columns
        
        X = df_features[feature_cols].values
        X = np.nan_to_num(X, nan=0, posinf=0, neginf=0)
        
        predictions = {}
        
        # Get predictions from each model
        for model_name, model in self.models.items():
            if model.is_trained:
                try:
                    if model_name == 'random_forest':
                        pred, prob = model.predict(X)
                        predictions[model_name] = {
                            'predictions': pred,
                            'probabilities': prob
                        }
                    else:
                        pred, scores = model.predict(X)
                        predictions[model_name] = {
                            'predictions': pred,
                            'scores': scores
                        }
                except Exception as e:
                    logger.error(f"Error getting predictions from {model_name}: {e}")
        
        # Ensemble voting
        ensemble_predictions = self._ensemble_vote(predictions)
        
        return {
            'individual_predictions': predictions,
            'ensemble_prediction': ensemble_predictions,
            'equipment_ids': df['equipment_id'].tolist(),
            'timestamps': df['timestamp'].tolist()
        }
    
    def _ensemble_vote(self, predictions: Dict) -> np.ndarray:
        """Combine predictions from multiple models"""
        if not predictions:
            return np.array([])
        
        # Get the number of samples
        n_samples = None
        for model_preds in predictions.values():
            if 'predictions' in model_preds:
                n_samples = len(model_preds['predictions'])
                break
        
        if n_samples is None:
            return np.array([])
        
        # Simple majority voting for anomaly detection
        votes = np.zeros(n_samples)
        
        for model_name, model_preds in predictions.items():
            if 'predictions' in model_preds:
                preds = model_preds['predictions']
                if model_name == 'random_forest':
                    # For supervised model, consider warning/critical/maintenance as anomalies
                    anomaly_votes = np.where(preds >= 1, -1, 1)
                else:
                    # For unsupervised models, -1 is anomaly
                    anomaly_votes = preds
                
                votes += (anomaly_votes == -1).astype(int)
        
        # Majority vote (more than half predict anomaly)
        ensemble_pred = np.where(votes > len(predictions) / 2, -1, 1)
        
        return ensemble_pred
    
    def save_ensemble(self, model_dir: str):
        """Save all models in the ensemble"""
        os.makedirs(model_dir, exist_ok=True)
        
        for model_name, model in self.models.items():
            if model.is_trained:
                filepath = os.path.join(model_dir, f"{model_name}.joblib")
                model.save_model(filepath)
        
        # Save feature engineer
        fe_path = os.path.join(model_dir, "feature_engineer.joblib")
        joblib.dump(self.feature_engineer, fe_path)
        
        logger.info(f"Ensemble saved to {model_dir}")
    
    def load_ensemble(self, model_dir: str):
        """Load all models in the ensemble"""
        for model_name, model in self.models.items():
            filepath = os.path.join(model_dir, f"{model_name}.joblib")
            if os.path.exists(filepath):
                model.load_model(filepath)
        
        # Load feature engineer
        fe_path = os.path.join(model_dir, "feature_engineer.joblib")
        if os.path.exists(fe_path):
            self.feature_engineer = joblib.load(fe_path)
        
        self.is_trained = any(model.is_trained for model in self.models.values())
        logger.info(f"Ensemble loaded from {model_dir}")


def main():
    """Example usage of anomaly detection models"""
    
    # Create sample data
    np.random.seed(42)
    n_samples = 1000
    
    sample_data = {
        'equipment_id': [f'eq_{i//10}' for i in range(n_samples)],
        'equipment_type': np.random.choice(['excavator', 'truck', 'drilling_rig'], n_samples),
        'site_location': np.random.choice(['Site_A', 'Site_B'], n_samples),
        'timestamp': pd.date_range('2024-01-01', periods=n_samples, freq='10min'),
        'temperature': np.random.normal(80, 10, n_samples),
        'vibration': np.random.exponential(3, n_samples),
        'hydraulic_pressure': np.random.normal(250, 30, n_samples),
        'engine_rpm': np.random.normal(1800, 200, n_samples),
        'oil_pressure': np.random.normal(5, 1, n_samples),
        'fuel_level': np.random.uniform(10, 100, n_samples),
        'coolant_temperature': np.random.normal(75, 8, n_samples),
        'battery_voltage': np.random.normal(13, 0.5, n_samples),
        'gps_latitude': np.random.normal(-23.5, 0.1, n_samples),
        'gps_longitude': np.random.normal(46.6, 0.1, n_samples),
        'operating_hours': np.random.uniform(1000, 5000, n_samples),
        'load_weight': np.random.uniform(10, 50, n_samples),
        'status': np.random.choice(['operational', 'warning', 'critical'], n_samples, p=[0.8, 0.15, 0.05]),
        'alert_count': np.random.poisson(0.2, n_samples)
    }
    
    df = pd.DataFrame(sample_data)
    
    print("=== Training Ensemble Anomaly Detection Models ===")
    ensemble = EnsembleAnomalyDetector()
    
    # Train models
    training_results = ensemble.train(df)
    print(f"Training results: {training_results}")
    
    # Make predictions
    print("\n=== Making Predictions ===")
    test_data = df.sample(100).copy()
    results = ensemble.predict(test_data)
    
    print(f"Ensemble predictions: {np.sum(results['ensemble_prediction'] == -1)} anomalies detected out of {len(test_data)} samples")
    
    # Save models
    print("\n=== Saving Models ===")
    ensemble.save_ensemble("models/")
    
    print("Anomaly detection system ready!")


if __name__ == "__main__":
    main()
