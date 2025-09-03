#!/usr/bin/env python3
"""
AWS Managed Flink job for enriching advertising events with campaign metadata.

This job:
1. Consumes events from multiple Kafka topics (ad-requests, ad-impressions, ad-clicks, conversions)
2. Enriches events with campaign metadata from Redis cache with DynamoDB fallback
3. Publishes enriched events to the enriched-events topic
4. Provides fault tolerance through checkpointing
"""

import json
import logging
import os
from datetime import datetime
from typing import Dict, Any, Optional

import redis
import boto3
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream.functions import MapFunction, RuntimeContext
from pyflink.common.time import Time

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class CampaignEnrichmentFunction(MapFunction):
    """
    Map function to enrich events with campaign metadata from Redis cache
    with DynamoDB fallback for cache misses
    """
    
    def __init__(self):
        self.redis_client = None
        self.dynamodb_client = None
        self.campaign_table_name = None
        
    def open(self, runtime_context: RuntimeContext):
        """Initialize Redis and DynamoDB connections"""
        # Redis configuration
        redis_endpoint = os.getenv('REDIS_ENDPOINT', 'localhost:6379')
        host, port = redis_endpoint.split(':')
        
        self.redis_client = redis.Redis(
            host=host,
            port=int(port),
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5,
            retry_on_timeout=True
        )
        
        # DynamoDB configuration
        self.dynamodb_client = boto3.client('dynamodb')
        self.campaign_table_name = os.getenv('CAMPAIGN_TABLE_NAME', 'campaign-metadata')
        
        logger.info(f"Initialized enrichment function with Redis: {redis_endpoint}")
        
    def map(self, event_json: str) -> str:
        """Enrich event with campaign metadata"""
        try:
            event = json.loads(event_json)
            campaign_id = event.get('campaign_id')
            
            if not campaign_id:
                logger.warning(f"Event missing campaign_id: {event.get('event_id')}")
                return self._create_enriched_event(event, self._get_default_metadata(campaign_id))
            
            # Get campaign metadata
            campaign_metadata = self._get_campaign_metadata(campaign_id)
            
            # Create enriched event
            enriched_event = self._create_enriched_event(event, campaign_metadata)
            
            return json.dumps(enriched_event)
            
        except Exception as e:
            logger.error(f"Error enriching event: {e}")
            # Return event with default metadata to prevent job failure
            try:
                event = json.loads(event_json) if isinstance(event_json, str) else event_json
                default_metadata = self._get_default_metadata(event.get('campaign_id', 'unknown'))
                enriched_event = self._create_enriched_event(event, default_metadata)
                return json.dumps(enriched_event)
            except:
                logger.error(f"Failed to create fallback event for: {event_json}")
                return event_json
    
    def _get_campaign_metadata(self, campaign_id: str) -> Dict[str, Any]:
        """Get campaign metadata from Redis cache with DynamoDB fallback"""
        cache_key = f"campaign:{campaign_id}"
        
        # Try Redis cache first
        try:
            cached_data = self.redis_client.get(cache_key)
            if cached_data:
                return json.loads(cached_data)
        except Exception as e:
            logger.warning(f"Redis cache error for campaign {campaign_id}: {e}")
        
        # Cache miss - fetch from DynamoDB
        try:
            metadata = self._fetch_campaign_from_dynamodb(campaign_id)
            
            # Cache the result in Redis (1 hour TTL)
            try:
                self.redis_client.setex(cache_key, 3600, json.dumps(metadata))
            except Exception as e:
                logger.warning(f"Failed to cache campaign metadata for {campaign_id}: {e}")
            
            return metadata
            
        except Exception as e:
            logger.error(f"Failed to fetch campaign metadata for {campaign_id}: {e}")
            return self._get_default_metadata(campaign_id)
    
    def _fetch_campaign_from_dynamodb(self, campaign_id: str) -> Dict[str, Any]:
        """Fetch campaign metadata from DynamoDB"""
        try:
            response = self.dynamodb_client.get_item(
                TableName=self.campaign_table_name,
                Key={'campaign_id': {'S': campaign_id}}
            )
            
            if 'Item' not in response:
                logger.warning(f"Campaign metadata not found for campaign: {campaign_id}")
                return self._get_default_metadata(campaign_id)
            
            # Convert DynamoDB item to dict
            item = response['Item']
            return {
                'campaign_id': campaign_id,
                'advertiser_id': item.get('advertiser_id', {}).get('S', 'unknown'),
                'campaign_name': item.get('campaign_name', {}).get('S', 'Unknown Campaign'),
                'budget_usd': float(item.get('budget_usd', {}).get('N', '0')),
                'daily_budget_usd': float(item.get('daily_budget_usd', {}).get('N', '0')),
                'start_date': item.get('start_date', {}).get('S', '1970-01-01'),
                'end_date': item.get('end_date', {}).get('S', '1970-01-01'),
                'targeting': {
                    'geo_countries': [],
                    'device_types': [],
                    'demographics': {}
                },
                'creatives': []
            }
            
        except Exception as e:
            logger.error(f"DynamoDB error for campaign {campaign_id}: {e}")
            return self._get_default_metadata(campaign_id)
    
    def _get_default_metadata(self, campaign_id: str) -> Dict[str, Any]:
        """Create default campaign metadata for unknown campaigns"""
        return {
            'campaign_id': campaign_id or 'unknown',
            'advertiser_id': 'unknown',
            'campaign_name': 'Unknown Campaign',
            'budget_usd': 0.0,
            'daily_budget_usd': 0.0,
            'start_date': '1970-01-01',
            'end_date': '1970-01-01',
            'targeting': {
                'geo_countries': [],
                'device_types': [],
                'demographics': {}
            },
            'creatives': []
        }
    
    def _create_enriched_event(self, event: Dict[str, Any], campaign_metadata: Dict[str, Any]) -> Dict[str, Any]:
        """Create enriched event with campaign metadata"""
        enriched_event = {
            'event_id': event.get('event_id'),
            'event_type': event.get('event_type'),
            'timestamp': event.get('timestamp'),
            'user_id': event.get('user_id'),
            'session_id': event.get('session_id'),
            'campaign_id': event.get('campaign_id'),
            'creative_id': event.get('creative_id'),
            'placement_id': event.get('placement_id'),
            'device_info': event.get('device_info'),
            'geo': event.get('geo'),
            'user_agent': event.get('user_agent'),
            'referrer': event.get('referrer'),
            'custom_attributes': event.get('custom_attributes'),
            'campaign_metadata': campaign_metadata,
            'enrichment_timestamp': datetime.utcnow().isoformat() + 'Z'
        }
        
        # Add bid price if it's an impression or click event
        if event.get('event_type') in ['impression', 'click']:
            enriched_event['bid_price_usd'] = event.get('bid_price_usd')
        
        return enriched_event


def create_kafka_consumer(bootstrap_servers: str, topics: list, group_id: str) -> FlinkKafkaConsumer:
    """Create Kafka consumer for input events"""
    properties = {
        'bootstrap.servers': bootstrap_servers,
        'group.id': group_id,
        'auto.offset.reset': 'latest',
        'enable.auto.commit': 'false'
    }
    
    # Add AWS MSK IAM authentication if configured
    auth_method = os.getenv('KAFKA_AUTH_METHOD', 'PLAINTEXT')
    if auth_method == 'IAM':
        properties.update({
            'security.protocol': 'SASL_SSL',
            'sasl.mechanism': 'AWS_MSK_IAM',
            'sasl.jaas.config': 'software.amazon.msk.auth.iam.IAMLoginModule required;',
            'sasl.client.callback.handler.class': 'software.amazon.msk.auth.iam.IAMClientCallbackHandler'
        })
    
    return FlinkKafkaConsumer(
        topics=topics,
        deserialization_schema=SimpleStringSchema(),
        properties=properties
    )


def create_kafka_producer(bootstrap_servers: str, topic: str) -> FlinkKafkaProducer:
    """Create Kafka producer for enriched events"""
    properties = {
        'bootstrap.servers': bootstrap_servers,
        'acks': 'all',
        'retries': '3',
        'compression.type': 'lz4',
        'batch.size': '16384',
        'linger.ms': '5'
    }
    
    # Add AWS MSK IAM authentication if configured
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
    # Set up the streaming execution environment
    env = StreamExecutionEnvironment.get_execution_environment()
    
    # Configure checkpointing for fault tolerance
    env.enable_checkpointing(60000)  # Checkpoint every 60 seconds
    env.get_checkpoint_config().set_checkpoint_timeout(10000)  # 10 second timeout
    env.get_checkpoint_config().set_max_concurrent_checkpoints(1)
    
    # Get configuration from environment variables
    kafka_bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    
    # Input topics
    input_topics = ['ad-requests', 'ad-impressions', 'ad-clicks', 'conversions']
    output_topic = 'enriched-events'
    
    logger.info(f"Starting Event Enrichment Job")
    logger.info(f"Kafka servers: {kafka_bootstrap_servers}")
    logger.info(f"Input topics: {input_topics}")
    logger.info(f"Output topic: {output_topic}")
    
    # Create Kafka consumer
    kafka_consumer = create_kafka_consumer(
        bootstrap_servers=kafka_bootstrap_servers,
        topics=input_topics,
        group_id='event-enrichment-job'
    )
    
    # Create Kafka producer
    kafka_producer = create_kafka_producer(
        bootstrap_servers=kafka_bootstrap_servers,
        topic=output_topic
    )
    
    # Create data stream from Kafka source
    event_stream = env.add_source(kafka_consumer).name("Raw Events")
    
    # Enrich events with campaign metadata
    enriched_stream = event_stream.map(
        CampaignEnrichmentFunction(),
        output_type=Types.STRING()
    ).name("Campaign Enrichment")
    
    # Sink enriched events to Kafka
    enriched_stream.add_sink(kafka_producer).name("Enriched Events Sink")
    
    # Execute the job
    env.execute("Event Enrichment Job")


if __name__ == '__main__':
    main()