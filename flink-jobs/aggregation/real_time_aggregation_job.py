#!/usr/bin/env python3
"""
AWS Managed Flink job for real-time aggregation of advertising metrics.

This job:
1. Consumes enriched events from Kafka
2. Implements sliding window aggregations (1min, 5min, 1hour) for CTR, RPM calculations
3. Creates keyed streams partitioned by campaign and creative dimensions
4. Writes aggregated metrics to OpenSearch for real-time dashboards
5. Handles watermarks for late-arriving events
"""

import json
import logging
import os
from datetime import datetime, timedelta
from typing import Dict, Any, Tuple, Iterable

import boto3
from opensearchpy import OpenSearch, RequestsHttpConnection
from aws_requests_auth.aws_auth import AWSRequestsAuth

from pyflink.datastream import StreamExecutionEnvironment, TimeCharacteristic
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream.functions import (
    MapFunction, WindowFunction, AggregateFunction, RuntimeContext
)
from pyflink.datastream.window import TumblingEventTimeWindows, SlidingEventTimeWindows
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream.formats.json import JsonRowDeserializationSchema
from pyflink.table import DataTypes

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class EventParsingFunction(MapFunction):
    """Parse JSON events and extract timestamp for watermarking"""
    
    def map(self, event_json: str) -> Tuple[Dict[str, Any], int]:
        """Parse event and return (event_dict, timestamp_millis)"""
        try:
            event = json.loads(event_json)
            timestamp_str = event.get('timestamp', datetime.utcnow().isoformat() + 'Z')
            timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            timestamp_millis = int(timestamp.timestamp() * 1000)
            
            return (event, timestamp_millis)
        except Exception as e:
            logger.error(f"Error parsing event: {e}")
            return ({}, int(datetime.utcnow().timestamp() * 1000))


class MetricsAggregateFunction(AggregateFunction):
    """Aggregate function for calculating real-time metrics"""
    
    def create_accumulator(self) -> Dict[str, Any]:
        """Create initial accumulator"""
        return {
            'impression_count': 0,
            'click_count': 0,
            'conversion_count': 0,
            'unique_users': set(),
            'total_spend_usd': 0.0,
            'total_revenue_usd': 0.0,
            'campaign_id': None,
            'creative_id': None,
            'advertiser_id': None,
            # Device breakdown
            'mobile_impressions': 0,
            'desktop_impressions': 0,
            'tablet_impressions': 0,
            'mobile_clicks': 0,
            'desktop_clicks': 0,
            'tablet_clicks': 0,
            # Geo breakdown
            'us_impressions': 0,
            'ca_impressions': 0,
            'gb_impressions': 0,
            'other_impressions': 0,
            'us_clicks': 0,
            'ca_clicks': 0,
            'gb_clicks': 0,
            'other_clicks': 0
        }
    
    def add(self, event_tuple: Tuple[Dict[str, Any], int], accumulator: Dict[str, Any]) -> Dict[str, Any]:
        """Add event to accumulator"""
        event, _ = event_tuple
        
        accumulator['campaign_id'] = event.get('campaign_id')
        accumulator['creative_id'] = event.get('creative_id')
        
        campaign_metadata = event.get('campaign_metadata', {})
        accumulator['advertiser_id'] = campaign_metadata.get('advertiser_id', 'unknown')
        
        event_type = event.get('event_type')
        
        if event_type == 'impression':
            accumulator['impression_count'] += 1
            bid_price = event.get('bid_price_usd', 0.0)
            accumulator['total_spend_usd'] += bid_price if bid_price else 0.0
            
            # Update device breakdown for impressions
            device_type = self._get_device_type(event)
            if device_type == 'mobile':
                accumulator['mobile_impressions'] += 1
            elif device_type == 'desktop':
                accumulator['desktop_impressions'] += 1
            elif device_type == 'tablet':
                accumulator['tablet_impressions'] += 1
            
            # Update geo breakdown for impressions
            country = self._get_country(event)
            if country == 'US':
                accumulator['us_impressions'] += 1
            elif country == 'CA':
                accumulator['ca_impressions'] += 1
            elif country == 'GB':
                accumulator['gb_impressions'] += 1
            else:
                accumulator['other_impressions'] += 1
        
        elif event_type == 'click':
            accumulator['click_count'] += 1
            
            # Update device breakdown for clicks
            device_type = self._get_device_type(event)
            if device_type == 'mobile':
                accumulator['mobile_clicks'] += 1
            elif device_type == 'desktop':
                accumulator['desktop_clicks'] += 1
            elif device_type == 'tablet':
                accumulator['tablet_clicks'] += 1
            
            # Update geo breakdown for clicks
            country = self._get_country(event)
            if country == 'US':
                accumulator['us_clicks'] += 1
            elif country == 'CA':
                accumulator['ca_clicks'] += 1
            elif country == 'GB':
                accumulator['gb_clicks'] += 1
            else:
                accumulator['other_clicks'] += 1
        
        elif event_type == 'conversion':
            accumulator['conversion_count'] += 1
            # In a real system, extract conversion value from event
            accumulator['total_revenue_usd'] += 10.0  # Placeholder
        
        # Track unique users
        user_id = event.get('user_id')
        if user_id:
            accumulator['unique_users'].add(user_id)
        
        return accumulator
    
    def get_result(self, accumulator: Dict[str, Any]) -> Dict[str, Any]:
        """Get final result from accumulator"""
        # Calculate derived metrics
        impression_count = accumulator['impression_count']
        click_count = accumulator['click_count']
        conversion_count = accumulator['conversion_count']
        total_spend = accumulator['total_spend_usd']
        total_revenue = accumulator['total_revenue_usd']
        
        # CTR = (clicks / impressions) * 100
        ctr = (click_count / impression_count * 100) if impression_count > 0 else 0.0
        
        # CVR = (conversions / clicks) * 100
        cvr = (conversion_count / click_count * 100) if click_count > 0 else 0.0
        
        # CPM = (total spend / impressions) * 1000
        cpm = (total_spend / impression_count * 1000) if impression_count > 0 else 0.0
        
        # CPC = total spend / clicks
        cpc = (total_spend / click_count) if click_count > 0 else 0.0
        
        # CPA = total spend / conversions
        cpa = (total_spend / conversion_count) if conversion_count > 0 else 0.0
        
        # RPM = (total revenue / impressions) * 1000
        rpm = (total_revenue / impression_count * 1000) if impression_count > 0 else 0.0
        
        # ROAS = total revenue / total spend
        roas = (total_revenue / total_spend) if total_spend > 0 else 0.0
        
        return {
            'campaign_id': accumulator['campaign_id'],
            'creative_id': accumulator['creative_id'],
            'advertiser_id': accumulator['advertiser_id'],
            'impression_count': impression_count,
            'click_count': click_count,
            'conversion_count': conversion_count,
            'unique_users': len(accumulator['unique_users']),
            'total_spend_usd': total_spend,
            'total_revenue_usd': total_revenue,
            'ctr': round(ctr, 4),
            'cvr': round(cvr, 4),
            'cpm': round(cpm, 4),
            'cpc': round(cpc, 4),
            'cpa': round(cpa, 4),
            'rpm': round(rpm, 4),
            'roas': round(roas, 4),
            'device_breakdown': {
                'mobile_impressions': accumulator['mobile_impressions'],
                'desktop_impressions': accumulator['desktop_impressions'],
                'tablet_impressions': accumulator['tablet_impressions'],
                'mobile_clicks': accumulator['mobile_clicks'],
                'desktop_clicks': accumulator['desktop_clicks'],
                'tablet_clicks': accumulator['tablet_clicks']
            },
            'geo_breakdown': {
                'us_impressions': accumulator['us_impressions'],
                'ca_impressions': accumulator['ca_impressions'],
                'gb_impressions': accumulator['gb_impressions'],
                'other_impressions': accumulator['other_impressions'],
                'us_clicks': accumulator['us_clicks'],
                'ca_clicks': accumulator['ca_clicks'],
                'gb_clicks': accumulator['gb_clicks'],
                'other_clicks': accumulator['other_clicks']
            },
            'calculation_timestamp': datetime.utcnow().isoformat() + 'Z'
        }
    
    def merge(self, acc1: Dict[str, Any], acc2: Dict[str, Any]) -> Dict[str, Any]:
        """Merge two accumulators"""
        merged = self.create_accumulator()
        
        # Merge basic counts
        merged['impression_count'] = acc1['impression_count'] + acc2['impression_count']
        merged['click_count'] = acc1['click_count'] + acc2['click_count']
        merged['conversion_count'] = acc1['conversion_count'] + acc2['conversion_count']
        merged['total_spend_usd'] = acc1['total_spend_usd'] + acc2['total_spend_usd']
        merged['total_revenue_usd'] = acc1['total_revenue_usd'] + acc2['total_revenue_usd']
        
        # Merge unique users
        merged['unique_users'] = acc1['unique_users'].union(acc2['unique_users'])
        
        # Merge device breakdown
        merged['mobile_impressions'] = acc1['mobile_impressions'] + acc2['mobile_impressions']
        merged['desktop_impressions'] = acc1['desktop_impressions'] + acc2['desktop_impressions']
        merged['tablet_impressions'] = acc1['tablet_impressions'] + acc2['tablet_impressions']
        merged['mobile_clicks'] = acc1['mobile_clicks'] + acc2['mobile_clicks']
        merged['desktop_clicks'] = acc1['desktop_clicks'] + acc2['desktop_clicks']
        merged['tablet_clicks'] = acc1['tablet_clicks'] + acc2['tablet_clicks']
        
        # Merge geo breakdown
        merged['us_impressions'] = acc1['us_impressions'] + acc2['us_impressions']
        merged['ca_impressions'] = acc1['ca_impressions'] + acc2['ca_impressions']
        merged['gb_impressions'] = acc1['gb_impressions'] + acc2['gb_impressions']
        merged['other_impressions'] = acc1['other_impressions'] + acc2['other_impressions']
        merged['us_clicks'] = acc1['us_clicks'] + acc2['us_clicks']
        merged['ca_clicks'] = acc1['ca_clicks'] + acc2['ca_clicks']
        merged['gb_clicks'] = acc1['gb_clicks'] + acc2['gb_clicks']
        merged['other_clicks'] = acc1['other_clicks'] + acc2['other_clicks']
        
        # Use campaign info from first accumulator
        merged['campaign_id'] = acc1['campaign_id'] or acc2['campaign_id']
        merged['creative_id'] = acc1['creative_id'] or acc2['creative_id']
        merged['advertiser_id'] = acc1['advertiser_id'] or acc2['advertiser_id']
        
        return merged
    
    def _get_device_type(self, event: Dict[str, Any]) -> str:
        """Extract device type from event"""
        device_info = event.get('device_info', {})
        return device_info.get('type', 'unknown').lower()
    
    def _get_country(self, event: Dict[str, Any]) -> str:
        """Extract country from event"""
        geo = event.get('geo', {})
        return geo.get('country', 'unknown').upper()


class WindowMetadataFunction(WindowFunction):
    """Add window metadata to aggregated metrics"""
    
    def __init__(self, window_size_minutes: int):
        self.window_size_minutes = window_size_minutes
    
    def apply(self, key: Tuple[str, str], window, inputs: Iterable[Dict[str, Any]]) -> Iterable[str]:
        """Apply window metadata and return JSON string"""
        # Should only have one element from aggregate function
        metrics = next(iter(inputs))
        
        # Add window metadata
        metrics['window_start'] = datetime.fromtimestamp(window.start / 1000).isoformat() + 'Z'
        metrics['window_end'] = datetime.fromtimestamp(window.end / 1000).isoformat() + 'Z'
        metrics['window_size_minutes'] = self.window_size_minutes
        
        # Ensure campaign and creative IDs are set from key
        metrics['campaign_id'] = key[0]
        metrics['creative_id'] = key[1]
        
        yield json.dumps(metrics)


class OpenSearchSinkFunction(MapFunction):
    """Sink function to write metrics to OpenSearch"""
    
    def __init__(self, index_prefix: str):
        self.index_prefix = index_prefix
        self.opensearch_client = None
    
    def open(self, runtime_context: RuntimeContext):
        """Initialize OpenSearch client"""
        endpoint = os.getenv('OPENSEARCH_ENDPOINT', 'https://localhost:9200')
        region = os.getenv('AWS_REGION', 'us-east-1')
        
        credentials = boto3.Session().get_credentials()
        awsauth = AWSRequestsAuth(credentials, region, 'es')
        
        host = endpoint.replace('https://', '').replace('http://', '')
        
        self.opensearch_client = OpenSearch(
            hosts=[{'host': host, 'port': 443}],
            http_auth=awsauth,
            use_ssl=True,
            verify_certs=True,
            connection_class=RequestsHttpConnection
        )
        
        logger.info(f"Initialized OpenSearch client for endpoint: {endpoint}")
    
    def map(self, metrics_json: str) -> str:
        """Write metrics to OpenSearch"""
        try:
            metrics = json.loads(metrics_json)
            
            # Create daily rotating index
            date_str = datetime.utcnow().strftime('%Y.%m.%d')
            index_name = f"{self.index_prefix}-{date_str}"
            
            # Create document ID for upsert behavior
            doc_id = f"{metrics['campaign_id']}_{metrics['creative_id']}_{metrics['window_size_minutes']}_{metrics['window_start']}"
            
            # Index document
            self.opensearch_client.index(
                index=index_name,
                id=doc_id,
                body=metrics
            )
            
            return metrics_json
            
        except Exception as e:
            logger.error(f"Error writing to OpenSearch: {e}")
            return metrics_json


def create_kafka_consumer(bootstrap_servers: str, topic: str, group_id: str) -> FlinkKafkaConsumer:
    """Create Kafka consumer for enriched events"""
    properties = {
        'bootstrap.servers': bootstrap_servers,
        'group.id': group_id,
        'auto.offset.reset': 'latest',
        'enable.auto.commit': 'false',
        'fetch.min.bytes': '1', 
        'fetch.max.wait.ms': '100' 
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


def main():
    """Main function to set up and run the Flink job"""
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_stream_time_characteristic(TimeCharacteristic.EventTime)
    
    env.enable_checkpointing(30000)  # 30 seconds
    env.get_checkpoint_config().set_checkpoint_timeout(10000) # 10 seconds
    env.get_checkpoint_config().set_max_concurrent_checkpoints(1)
    
    kafka_bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    input_topic = 'enriched-events'
    
    logger.info(f"Starting Real-time Aggregation Job")
    logger.info(f"Kafka servers: {kafka_bootstrap_servers}")
    logger.info(f"Input topic: {input_topic}")
    
    kafka_consumer = create_kafka_consumer(
        bootstrap_servers=kafka_bootstrap_servers,
        topic=input_topic,
        group_id='real-time-aggregation-job'
    )
    
    event_stream = env.add_source(kafka_consumer).name("Enriched Events")
    
    parsed_stream = event_stream.map(
        EventParsingFunction(),
        output_type=Types.TUPLE([Types.PICKLED_BYTE_ARRAY(), Types.LONG()])
    ).assign_timestamps_and_watermarks(
        WatermarkStrategy.for_bounded_out_of_orderness(Time.minutes(2))
        .with_timestamp_assigner(lambda event_tuple, timestamp: event_tuple[1])
    ).name("Event Parsing")
    
    window_sizes = [1, 5, 60]  # 1min, 5min, 1hour
    
    for window_size_minutes in window_sizes:
        logger.info(f"Setting up {window_size_minutes}-minute aggregation window")
        
        keyed_stream = parsed_stream.key_by(
            lambda event_tuple: (
                event_tuple[0].get('campaign_id', 'unknown'),
                event_tuple[0].get('creative_id', 'unknown')
            )
        )
        
        windowed_stream = keyed_stream.window(
            SlidingEventTimeWindows.of(
                Time.minutes(window_size_minutes),
                Time.minutes(1)
            )
        )
        
        aggregated_stream = windowed_stream.aggregate(
            MetricsAggregateFunction(),
            WindowMetadataFunction(window_size_minutes),
            Types.STRING()
        ).name(f"Aggregate {window_size_minutes}min Window")
        
        aggregated_stream.map(
            OpenSearchSinkFunction(f"analytics-metrics-{window_size_minutes}m"),
            output_type=Types.STRING()
        ).name(f"OpenSearch Sink {window_size_minutes}min")
    
    env.execute("Real-time Aggregation Job")


if __name__ == '__main__':
    main()