#!/usr/bin/env python3
"""
AWS Managed Flink job for real-time fraud detection in advertising events.

This job:
1. Consumes enriched events from Kafka
2. Implements pattern detection for unusual click rates and bot behavior
3. Creates anomaly detection algorithms using statistical thresholds
4. Writes fraud alerts to monitoring system with severity levels
5. Adds campaign budget overspend protection logic
"""

import json
import logging
import os
import hashlib
from datetime import datetime, timedelta
from typing import Dict, Any, Optional, List, Tuple
from collections import defaultdict
import math

import boto3
import numpy as np
from sklearn.ensemble import IsolationForest

from pyflink.datastream import StreamExecutionEnvironment, TimeCharacteristic
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream.functions import (
    KeyedProcessFunction, MapFunction, RuntimeContext
)
from pyflink.datastream.state import (
    ValueStateDescriptor, MapStateDescriptor, ListStateDescriptor
)
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import WatermarkStrategy

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class FraudDetectionFunction(KeyedProcessFunction):
    """
    Keyed process function for fraud detection per user/campaign
    Maintains state for user behavior tracking and anomaly detection
    """
    
    def __init__(self):
        self.user_click_state = None
        self.user_impression_state = None
        self.campaign_budget_state = None
        self.user_behavior_state = None
        self.anomaly_detector_state = None
        
        self.click_rate_threshold = int(os.getenv('CLICK_RATE_THRESHOLD', '10'))
        self.bot_score_threshold = float(os.getenv('BOT_SCORE_THRESHOLD', '0.8'))
        self.budget_alert_threshold = float(os.getenv('BUDGET_ALERT_THRESHOLD', '0.9'))
        self.suspicious_pattern_threshold = float(os.getenv('SUSPICIOUS_PATTERN_THRESHOLD', '0.7'))
        
        self.cloudwatch = None
        
    def open(self, runtime_context: RuntimeContext):
        """Initialize state and external connections"""
        self.user_click_state = runtime_context.get_state(
            ValueStateDescriptor("user_clicks", Types.PICKLED_BYTE_ARRAY())
        )
        
        self.user_impression_state = runtime_context.get_state(
            ValueStateDescriptor("user_impressions", Types.PICKLED_BYTE_ARRAY())
        )
        
        self.campaign_budget_state = runtime_context.get_state(
            ValueStateDescriptor("campaign_budget", Types.PICKLED_BYTE_ARRAY())
        )
        
        self.user_behavior_state = runtime_context.get_state(
            ValueStateDescriptor("user_behavior", Types.PICKLED_BYTE_ARRAY())
        )
        
        self.anomaly_detector_state = runtime_context.get_state(
            ValueStateDescriptor("anomaly_detector", Types.PICKLED_BYTE_ARRAY())
        )
        
        self.cloudwatch = boto3.client('cloudwatch')
        
        logger.info("Initialized fraud detection function")
    
    def process_element(self, event_json: str, ctx, out):
        """Process each event for fraud detection"""
        try:
            event = json.loads(event_json)
            event_type = event.get('event_type')
            user_id = event.get('user_id')
            campaign_id = event.get('campaign_id')
            timestamp = event.get('timestamp')
            
            if not all([event_type, user_id, campaign_id, timestamp]):
                logger.warning(f"Event missing required fields: {event.get('event_id')}")
                return
            
            event_time = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
            
            self._update_user_behavior(event, event_time)
            
            fraud_alerts = []
            
            if event_type == 'click':
                click_fraud_alert = self._detect_click_fraud(event, event_time)
                if click_fraud_alert:
                    fraud_alerts.append(click_fraud_alert)
            
            bot_alert = self._detect_bot_traffic(event, event_time)
            if bot_alert:
                fraud_alerts.append(bot_alert)
            
            if event_type in ['impression', 'click']:
                budget_alert = self._check_budget_overspend(event, event_time)
                if budget_alert:
                    fraud_alerts.append(budget_alert)
            
            anomaly_alert = self._detect_statistical_anomalies(event, event_time)
            if anomaly_alert:
                fraud_alerts.append(anomaly_alert)
            
            for alert in fraud_alerts:
                out.collect(json.dumps(alert))
                self._send_cloudwatch_metric(alert)
            
            if ctx.timestamp() % 300000 == 0:  # Every 5 minutes
                self._cleanup_old_state(event_time)
                
        except Exception as e:
            logger.error(f"Error processing event for fraud detection: {e}")
    
    def _update_user_behavior(self, event: Dict[str, Any], event_time: datetime):
        """Update user behavior tracking state"""
        user_id = event.get('user_id')
        event_type = event.get('event_type')
        
        behavior_data = self.user_behavior_state.value()
        if behavior_data is None:
            behavior_data = {
                'first_seen': event_time.isoformat(),
                'last_seen': event_time.isoformat(),
                'event_counts': defaultdict(int),
                'hourly_patterns': defaultdict(int),
                'device_types': set(),
                'user_agents': set(),
                'geo_locations': set(),
                'click_intervals': [],
                'session_durations': []
            }
        
        behavior_data['last_seen'] = event_time.isoformat()
        behavior_data['event_counts'][event_type] += 1
        behavior_data['hourly_patterns'][event_time.hour] += 1
        
        device_info = event.get('device_info', {})
        if device_info:
            behavior_data['device_types'].add(device_info.get('type', 'unknown'))
        
        user_agent = event.get('user_agent', '')
        if user_agent:
            ua_hash = hashlib.md5(user_agent.encode()).hexdigest()[:8]
            behavior_data['user_agents'].add(ua_hash)
        
        geo = event.get('geo', {})
        if geo:
            location = f"{geo.get('country', 'unknown')}_{geo.get('region', 'unknown')}"
            behavior_data['geo_locations'].add(location)
        
        if event_type == 'click':
            click_times = behavior_data.get('click_times', [])
            click_times.append(event_time.timestamp())
            
            if len(click_times) > 100:
                click_times = click_times[-100:]
            
            if len(click_times) > 1:
                intervals = [click_times[i] - click_times[i-1] for i in range(1, len(click_times))]
                behavior_data['click_intervals'] = intervals[-50:]  # Keep last 50 intervals
            
            behavior_data['click_times'] = click_times
        
        behavior_data['device_types'] = list(behavior_data['device_types'])
        behavior_data['user_agents'] = list(behavior_data['user_agents'])
        behavior_data['geo_locations'] = list(behavior_data['geo_locations'])
        
        self.user_behavior_state.update(behavior_data)
    
    def _detect_click_fraud(self, event: Dict[str, Any], event_time: datetime) -> Optional[Dict[str, Any]]:
        """Detect click fraud patterns"""
        user_id = event.get('user_id')
        
        behavior_data = self.user_behavior_state.value()
        if not behavior_data:
            return None
        
        fraud_patterns = []
        confidence_score = 0.0
        
        # 1. Check click rate (clicks per minute)
        click_count = behavior_data['event_counts'].get('click', 0)
        first_seen = datetime.fromisoformat(behavior_data['first_seen'])
        time_diff_minutes = max((event_time - first_seen).total_seconds() / 60, 1)
        click_rate = click_count / time_diff_minutes
        
        if click_rate > self.click_rate_threshold:
            fraud_patterns.append(f"High click rate: {click_rate:.2f} clicks/min")
            confidence_score += 0.4
        
        # 2. Check click interval patterns (bot-like regular intervals)
        click_intervals = behavior_data.get('click_intervals', [])
        if len(click_intervals) >= 5:
            interval_std = np.std(click_intervals)
            interval_mean = np.mean(click_intervals)
            
            # Very regular intervals suggest bot behavior
            if interval_std < 0.5 and interval_mean < 10:  # Less than 0.5s std, mean < 10s
                fraud_patterns.append(f"Regular click intervals: {interval_mean:.2f}±{interval_std:.2f}s")
                confidence_score += 0.3
        
        # 3. Check for rapid successive clicks
        if len(click_intervals) > 0:
            rapid_clicks = sum(1 for interval in click_intervals[-10:] if interval < 1.0)
            if rapid_clicks >= 3:
                fraud_patterns.append(f"Rapid successive clicks: {rapid_clicks} clicks < 1s apart")
                confidence_score += 0.2
        
        # 4. Check click-to-impression ratio
        impression_count = behavior_data['event_counts'].get('impression', 0)
        if impression_count > 0:
            ctr = click_count / impression_count
            if ctr > 0.5:  # Unusually high CTR
                fraud_patterns.append(f"Unusually high CTR: {ctr:.2%}")
                confidence_score += 0.1
        
        # Generate alert if confidence is high enough
        if confidence_score >= 0.5:
            severity = self._calculate_severity(confidence_score)
            
            return {
                'alert_id': f"fraud_{event.get('event_id')}_{int(event_time.timestamp())}",
                'event_id': event.get('event_id'),
                'fraud_type': 'click_fraud',
                'confidence_score': min(confidence_score, 1.0),
                'detected_patterns': fraud_patterns,
                'alert_timestamp': event_time.isoformat() + 'Z',
                'severity': severity,
                'campaign_id': event.get('campaign_id'),
                'user_id': user_id,
                'additional_data': {
                    'click_rate': click_rate,
                    'total_clicks': click_count,
                    'total_impressions': impression_count
                }
            }
        
        return None
    
    def _detect_bot_traffic(self, event: Dict[str, Any], event_time: datetime) -> Optional[Dict[str, Any]]:
        """Detect bot traffic patterns"""
        behavior_data = self.user_behavior_state.value()
        if not behavior_data:
            return None
        
        bot_indicators = []
        bot_score = 0.0
        
        # 1. Check user agent patterns
        user_agents = behavior_data.get('user_agents', [])
        if len(user_agents) == 1 and len(behavior_data['event_counts']) > 50:
            bot_indicators.append("Single user agent with high activity")
            bot_score += 0.2
        
        # 2. Check device diversity
        device_types = behavior_data.get('device_types', [])
        if len(device_types) == 1 and behavior_data['event_counts'].get('click', 0) > 20:
            bot_indicators.append("Single device type with high click activity")
            bot_score += 0.15
        
        # 3. Check geographic diversity (too consistent location)
        geo_locations = behavior_data.get('geo_locations', [])
        if len(geo_locations) == 1 and sum(behavior_data['event_counts'].values()) > 100:
            bot_indicators.append("Single location with high activity volume")
            bot_score += 0.1
        
        # 4. Check hourly activity patterns (too uniform)
        hourly_patterns = behavior_data.get('hourly_patterns', {})
        if len(hourly_patterns) >= 12:  # Active in at least 12 hours
            pattern_values = list(hourly_patterns.values())
            pattern_std = np.std(pattern_values)
            pattern_mean = np.mean(pattern_values)
            
            # Very uniform activity across hours suggests bot
            if pattern_std / pattern_mean < 0.3:  # Low coefficient of variation
                bot_indicators.append("Uniform activity pattern across hours")
                bot_score += 0.2
        
        # 5. Check session behavior
        total_events = sum(behavior_data['event_counts'].values())
        first_seen = datetime.fromisoformat(behavior_data['first_seen'])
        session_duration_hours = (event_time - first_seen).total_seconds() / 3600
        
        if session_duration_hours > 0:
            events_per_hour = total_events / session_duration_hours
            if events_per_hour > 1000:  # Very high event rate
                bot_indicators.append(f"Extremely high event rate: {events_per_hour:.0f} events/hour")
                bot_score += 0.25
        
        # 6. Check for missing referrer patterns
        referrer = event.get('referrer', '')
        if not referrer and behavior_data['event_counts'].get('click', 0) > 10:
            bot_indicators.append("High click activity without referrer")
            bot_score += 0.1
        
        # Generate alert if bot score is high enough
        if bot_score >= self.bot_score_threshold:
            severity = self._calculate_severity(bot_score)
            
            return {
                'alert_id': f"bot_{event.get('event_id')}_{int(event_time.timestamp())}",
                'event_id': event.get('event_id'),
                'fraud_type': 'bot_traffic',
                'confidence_score': min(bot_score, 1.0),
                'detected_patterns': bot_indicators,
                'alert_timestamp': event_time.isoformat() + 'Z',
                'severity': severity,
                'campaign_id': event.get('campaign_id'),
                'user_id': event.get('user_id'),
                'additional_data': {
                    'total_events': total_events,
                    'session_duration_hours': session_duration_hours,
                    'unique_devices': len(device_types),
                    'unique_locations': len(geo_locations)
                }
            }
        
        return None
    
    def _check_budget_overspend(self, event: Dict[str, Any], event_time: datetime) -> Optional[Dict[str, Any]]:
        """Check for campaign budget overspend protection"""
        campaign_id = event.get('campaign_id')
        campaign_metadata = event.get('campaign_metadata', {})
        
        if not campaign_metadata:
            return None
        
        daily_budget = campaign_metadata.get('daily_budget_usd', 0)
        if daily_budget <= 0:
            return None
        
        budget_data = self.campaign_budget_state.value()
        if budget_data is None:
            budget_data = {
                'daily_spend': 0.0,
                'last_reset_date': event_time.date().isoformat(),
                'spend_events': []
            }
        
        current_date = event_time.date().isoformat()
        if budget_data['last_reset_date'] != current_date:
            budget_data['daily_spend'] = 0.0
            budget_data['last_reset_date'] = current_date
            budget_data['spend_events'] = []
        
        bid_price = event.get('bid_price_usd', 0.0)
        if bid_price > 0:
            budget_data['daily_spend'] += bid_price
            budget_data['spend_events'].append({
                'timestamp': event_time.isoformat(),
                'amount': bid_price,
                'event_id': event.get('event_id')
            })
        
        if len(budget_data['spend_events']) > 1000:
            budget_data['spend_events'] = budget_data['spend_events'][-1000:]
        
        self.campaign_budget_state.update(budget_data)
        
        spend_ratio = budget_data['daily_spend'] / daily_budget
        
        if spend_ratio >= self.budget_alert_threshold:
            severity = 'critical' if spend_ratio >= 1.0 else 'high'
            
            return {
                'alert_id': f"budget_{campaign_id}_{int(event_time.timestamp())}",
                'event_id': event.get('event_id'),
                'fraud_type': 'budget_overspend',
                'confidence_score': min(spend_ratio, 1.0),
                'detected_patterns': [f"Budget usage: {spend_ratio:.1%} of daily budget"],
                'alert_timestamp': event_time.isoformat() + 'Z',
                'severity': severity,
                'campaign_id': campaign_id,
                'additional_data': {
                    'daily_budget_usd': daily_budget,
                    'current_spend_usd': budget_data['daily_spend'],
                    'spend_ratio': spend_ratio,
                    'events_today': len(budget_data['spend_events'])
                }
            }
        
        return None
    
    def _detect_statistical_anomalies(self, event: Dict[str, Any], event_time: datetime) -> Optional[Dict[str, Any]]:
        """Detect statistical anomalies using machine learning"""
        behavior_data = self.user_behavior_state.value()
        if not behavior_data:
            return None
        
        features = self._extract_features(behavior_data, event)
        
        if len(features) < 5:
            return None
        
        detector_data = self.anomaly_detector_state.value()
        if detector_data is None:
            detector_data = {
                'feature_history': [],
                'contamination': 0.1,
                'model_trained': False
            }
        
        detector_data['feature_history'].append(features)
        
        if len(detector_data['feature_history']) > 1000:
            detector_data['feature_history'] = detector_data['feature_history'][-1000:]
        
        anomaly_score = 0.0
        if len(detector_data['feature_history']) >= 50:
            try:
                X = np.array(detector_data['feature_history'])
                
                X = np.nan_to_num(X, nan=0.0, posinf=1.0, neginf=-1.0)
                
                clf = IsolationForest(
                    contamination=detector_data['contamination'],
                    random_state=42,
                    n_estimators=50
                )
                
                clf.fit(X)
                current_features = np.array(features).reshape(1, -1)
                current_features = np.nan_to_num(current_features, nan=0.0, posinf=1.0, neginf=-1.0)
                
                scores = clf.decision_function(current_features)
                anomaly_score = max(0, (0.5 - scores[0]) * 2)  # Normalize to 0-1
                
                detector_data['model_trained'] = True
                
            except Exception as e:
                logger.warning(f"Error in anomaly detection: {e}")
                anomaly_score = 0.0
        
        self.anomaly_detector_state.update(detector_data)
        
        if anomaly_score >= self.suspicious_pattern_threshold:
            return {
                'alert_id': f"anomaly_{event.get('event_id')}_{int(event_time.timestamp())}",
                'event_id': event.get('event_id'),
                'fraud_type': 'invalid_traffic',
                'confidence_score': anomaly_score,
                'detected_patterns': ["Statistical anomaly detected in user behavior"],
                'alert_timestamp': event_time.isoformat() + 'Z',
                'severity': self._calculate_severity(anomaly_score),
                'campaign_id': event.get('campaign_id'),
                'user_id': event.get('user_id'),
                'additional_data': {
                    'anomaly_score': anomaly_score,
                    'features_analyzed': len(features),
                    'model_trained': detector_data['model_trained']
                }
            }
        
        return None
    
    def _extract_features(self, behavior_data: Dict[str, Any], event: Dict[str, Any]) -> List[float]:
        """Extract numerical features for anomaly detection"""
        features = []
        
        try:
            # Event count features
            total_events = sum(behavior_data['event_counts'].values())
            features.append(float(total_events))
            features.append(float(behavior_data['event_counts'].get('click', 0)))
            features.append(float(behavior_data['event_counts'].get('impression', 0)))
            
            # Diversity features
            features.append(float(len(behavior_data.get('device_types', []))))
            features.append(float(len(behavior_data.get('user_agents', []))))
            features.append(float(len(behavior_data.get('geo_locations', []))))
            
            # Time-based features
            first_seen = datetime.fromisoformat(behavior_data['first_seen'])
            last_seen = datetime.fromisoformat(behavior_data['last_seen'])
            session_duration = (last_seen - first_seen).total_seconds()
            features.append(float(session_duration))
            
            # Activity rate
            if session_duration > 0:
                features.append(float(total_events / session_duration))
            else:
                features.append(0.0)
            
            # Click interval statistics
            click_intervals = behavior_data.get('click_intervals', [])
            if click_intervals:
                features.append(float(np.mean(click_intervals)))
                features.append(float(np.std(click_intervals)))
                features.append(float(np.min(click_intervals)))
                features.append(float(np.max(click_intervals)))
            else:
                features.extend([0.0, 0.0, 0.0, 0.0])
            
            # Hourly pattern variance
            hourly_patterns = behavior_data.get('hourly_patterns', {})
            if hourly_patterns:
                pattern_values = list(hourly_patterns.values())
                features.append(float(np.std(pattern_values)))
            else:
                features.append(0.0)
            
            # Current event features
            device_info = event.get('device_info', {})
            features.append(1.0 if device_info.get('type') == 'mobile' else 0.0)
            features.append(1.0 if device_info.get('type') == 'desktop' else 0.0)
            
            # Geo features
            geo = event.get('geo', {})
            features.append(1.0 if geo.get('country') == 'US' else 0.0)
            
        except Exception as e:
            logger.warning(f"Error extracting features: {e}")
            return []
        
        return features
    
    def _calculate_severity(self, confidence_score: float) -> str:
        """Calculate alert severity based on confidence score"""
        if confidence_score >= 0.9:
            return 'critical'
        elif confidence_score >= 0.7:
            return 'high'
        elif confidence_score >= 0.5:
            return 'medium'
        else:
            return 'low'
    
    def _send_cloudwatch_metric(self, alert: Dict[str, Any]):
        """Send fraud alert metrics to CloudWatch"""
        try:
            namespace = os.getenv('CLOUDWATCH_NAMESPACE', 'AdvertisingAnalytics/Fraud')
            
            self.cloudwatch.put_metric_data(
                Namespace=namespace,
                MetricData=[
                    {
                        'MetricName': 'FraudAlerts',
                        'Dimensions': [
                            {'Name': 'FraudType', 'Value': alert['fraud_type']},
                            {'Name': 'Severity', 'Value': alert['severity']},
                            {'Name': 'CampaignId', 'Value': alert['campaign_id']}
                        ],
                        'Value': 1.0,
                        'Unit': 'Count'
                    },
                    {
                        'MetricName': 'FraudConfidence',
                        'Dimensions': [
                            {'Name': 'FraudType', 'Value': alert['fraud_type']},
                            {'Name': 'CampaignId', 'Value': alert['campaign_id']}
                        ],
                        'Value': alert['confidence_score'],
                        'Unit': 'None'
                    }
                ]
            )
        except Exception as e:
            logger.warning(f"Failed to send CloudWatch metrics: {e}")
    
    def _cleanup_old_state(self, current_time: datetime):
        """Clean up old state data to prevent memory issues"""
        try:
            behavior_data = self.user_behavior_state.value()
            if behavior_data:
                first_seen = datetime.fromisoformat(behavior_data['first_seen'])
                if (current_time - first_seen).total_seconds() > 86400:  # 24 hours
                    behavior_data['event_counts'] = defaultdict(int)
                    behavior_data['click_intervals'] = behavior_data['click_intervals'][-10:]
                    behavior_data['first_seen'] = current_time.isoformat()
                    self.user_behavior_state.update(behavior_data)
            
            detector_data = self.anomaly_detector_state.value()
            if detector_data and len(detector_data['feature_history']) > 500:
                detector_data['feature_history'] = detector_data['feature_history'][-500:]
                self.anomaly_detector_state.update(detector_data)
                
        except Exception as e:
            logger.warning(f"Error during state cleanup: {e}")


class EventParsingFunction(MapFunction):
    """Parse JSON events and extract timestamp for watermarking"""
    
    def map(self, event_json: str) -> Tuple[str, int]:
        """Parse event and return (event_json, timestamp_millis)"""
        try:
            event = json.loads(event_json)
            timestamp_str = event.get('timestamp', datetime.utcnow().isoformat() + 'Z')
            timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            timestamp_millis = int(timestamp.timestamp() * 1000)
            
            return (event_json, timestamp_millis)
        except Exception as e:
            logger.error(f"Error parsing event: {e}")
            return (event_json, int(datetime.utcnow().timestamp() * 1000))


def create_kafka_consumer(bootstrap_servers: str, topic: str, group_id: str) -> FlinkKafkaConsumer:
    """Create Kafka consumer for enriched events"""
    properties = {
        'bootstrap.servers': bootstrap_servers,
        'group.id': group_id,
        'auto.offset.reset': 'latest',
        'enable.auto.commit': 'false'
    }
    
    auth_method = os.getenv('KAFKA_AUTH_METHOD', 'PLAINTEXT')
    if auth_method == 'IAM':
        properties.update({
            'security.protocol': 'SASL_SSL',
            'sasl.mechanism': 'AWS_MSK_IAM',
            'sasl.jaas.config': 'software.amazon.msk.auth.iam.IAMLoginModule required;',
            'sasl.client.callback.handler.class': 'software.amazon.msk.auth.iam.IAMClientCallbackHandler'
        })
    
    return FlinkKafkaConsumer(
        topics=[topic],
        deserialization_schema=SimpleStringSchema(),
        properties=properties
    )


def create_kafka_producer(bootstrap_servers: str, topic: str) -> FlinkKafkaProducer:
    """Create Kafka producer for fraud alerts"""
    properties = {
        'bootstrap.servers': bootstrap_servers,
        'acks': 'all',
        'retries': '3',
        'compression.type': 'lz4'
    }
    
    auth_method = os.getenv('KAFKA_AUTH_METHOD', 'PLAINTEXT')
    if auth_method == 'IAM':
        properties.update({
            'security.protocol': 'SASL_SSL',
            'sasl.mechanism': 'AWS_MSK_IAM',
            'sasl.jaas.config': 'software.amazon.msk.auth.iam.IAMLoginModule required;',
            'sasl.client.callback.handler.class': 'software.amazon.msk.auth.iam.IAMClientCallbackHandler'
        })
    
    return FlinkKafkaProducer(
        topic=topic,
        serialization_schema=SimpleStringSchema(),
        producer_config=properties
    )


def main():
    """Main function to set up and run the Flink job"""
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_stream_time_characteristic(TimeCharacteristic.EventTime)
    
    env.enable_checkpointing(60000)  # Checkpoint every 60 seconds
    env.get_checkpoint_config().set_checkpoint_timeout(10000) # 10 second timeout
    env.get_checkpoint_config().set_max_concurrent_checkpoints(1)
    
    kafka_bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    input_topic = 'enriched-events'
    output_topic = os.getenv('FRAUD_ALERT_TOPIC', 'fraud-alerts')
    
    logger.info(f"Starting Fraud Detection Job")
    logger.info(f"Kafka servers: {kafka_bootstrap_servers}")
    logger.info(f"Input topic: {input_topic}")
    logger.info(f"Output topic: {output_topic}")
    
    kafka_consumer = create_kafka_consumer(
        bootstrap_servers=kafka_bootstrap_servers,
        topic=input_topic,
        group_id='fraud-detection-job'
    )
    
    kafka_producer = create_kafka_producer(
        bootstrap_servers=kafka_bootstrap_servers,
        topic=output_topic
    )
    
    event_stream = env.add_source(kafka_consumer).name("Enriched Events")
    
    parsed_stream = event_stream.map(
        EventParsingFunction(),
        output_type=Types.TUPLE([Types.STRING(), Types.LONG()])
    ).assign_timestamps_and_watermarks(
        WatermarkStrategy.for_bounded_out_of_orderness(Time.minutes(1))
        .with_timestamp_assigner(lambda event_tuple, timestamp: event_tuple[1])
    ).name("Event Parsing")
    
    keyed_stream = parsed_stream.key_by(
        lambda event_tuple: json.loads(event_tuple[0]).get('user_id', 'unknown')
    )
    
    fraud_alerts = keyed_stream.process(
        FraudDetectionFunction(),
        output_type=Types.STRING()
    ).name("Fraud Detection")
    
    fraud_alerts.add_sink(kafka_producer).name("Fraud Alerts Sink")
    
    env.execute("Fraud Detection Job")


if __name__ == '__main__':
    main()