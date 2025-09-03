#!/usr/bin/env python3
"""
AWS Managed Flink job for multi-touch attribution tracking.

This job:
1. Consumes enriched click and conversion events from Kafka
2. Implements stateful processing for user journey tracking across 24-hour windows
3. Calculates multi-touch attribution for conversion events using various models
4. Writes attribution results to dedicated Kafka topic and storage
5. Manages state TTL for memory optimization
"""

import json
import logging
import os
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional, Tuple, Iterable
from dataclasses import dataclass, asdict
from enum import Enum

import boto3
from pyflink.datastream import StreamExecutionEnvironment, TimeCharacteristic
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream.functions import (
    KeyedProcessFunction, MapFunction, RuntimeContext
)
from pyflink.datastream.state import (
    ValueStateDescriptor, ListStateDescriptor, StateTtlConfig, Time as StateTime
)
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import WatermarkStrategy

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class AttributionModel(Enum):
    """Attribution model types"""
    FIRST_TOUCH = "first_touch"
    LAST_TOUCH = "last_touch"
    LINEAR = "linear"
    TIME_DECAY = "time_decay"
    POSITION_BASED = "position_based"


@dataclass
class TouchPoint:
    """Represents a single touchpoint in the user journey"""
    event_id: str
    timestamp: str
    campaign_id: str
    creative_id: str
    placement_id: str
    event_type: str  # 'impression', 'click'
    bid_price_usd: float
    device_type: str
    geo_country: str
    session_id: str


@dataclass
class UserJourney:
    """Represents a user's complete journey with touchpoints"""
    user_id: str
    touchpoints: List[TouchPoint]
    first_touch_timestamp: str
    last_touch_timestamp: str
    total_touchpoints: int
    unique_campaigns: int
    journey_duration_hours: float


@dataclass
class AttributionResult:
    """Attribution result for a conversion"""
    conversion_event_id: str
    conversion_timestamp: str
    user_id: str
    conversion_type: str
    conversion_value_usd: float
    order_id: Optional[str]
    attribution_model: str
    journey: UserJourney
    attributed_touchpoints: List[Dict[str, Any]]
    total_attributed_value: float
    calculation_timestamp: str


class EventParsingFunction(MapFunction):
    """Parse and filter events for attribution tracking"""
    
    def map(self, event_json: str) -> Optional[Tuple[str, Dict[str, Any]]]:
        """Parse event and return (user_id, event) for relevant events"""
        try:
            event = json.loads(event_json)
            event_type = event.get('event_type')
            
            if event_type not in ['click', 'conversion']:
                return None
            
            user_id = event.get('user_id')
            if not user_id:
                logger.warning(f"Event missing user_id: {event.get('event_id')}")
                return None
            
            return (user_id, event)
            
        except Exception as e:
            logger.error(f"Error parsing event: {e}")
            return None


class AttributionTrackingFunction(KeyedProcessFunction):
    """
    Keyed process function for tracking user journeys and calculating attribution
    """
    
    def __init__(self):
        self.journey_state_descriptor = None
        self.conversion_state_descriptor = None
        
        self.journey_state = None
        self.conversion_state = None
    
    def open(self, runtime_context: RuntimeContext):
        """Initialize state descriptors with TTL configuration"""
        
        ttl_config = StateTtlConfig.new_builder(StateTime.hours(25)) \
            .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite) \
            .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired) \
            .cleanup_incrementally(1000, True) \
            .build()
        
        self.journey_state_descriptor = ListStateDescriptor(
            "user_journey",
            Types.STRING()
        )
        self.journey_state_descriptor.enable_time_to_live(ttl_config)
        self.journey_state = runtime_context.get_list_state(self.journey_state_descriptor)
        
        self.conversion_state_descriptor = ValueStateDescriptor(
            "pending_conversions",
            Types.STRING()
        )
        self.conversion_state_descriptor.enable_time_to_live(ttl_config)
        self.conversion_state = runtime_context.get_value_state(self.conversion_state_descriptor)
        
        logger.info("Initialized attribution tracking function with 25-hour TTL")
    
    def process_element(self, value: Tuple[str, Dict[str, Any]], ctx: 'KeyedProcessFunction.Context') -> Iterable[str]:
        """Process click and conversion events for attribution"""
        user_id, event = value
        event_type = event.get('event_type')
        
        try:
            if event_type == 'click':
                yield from self._process_click_event(user_id, event, ctx)
            elif event_type == 'conversion':
                yield from self._process_conversion_event(user_id, event, ctx)
                
        except Exception as e:
            logger.error(f"Error processing event for user {user_id}: {e}")
    
    def _process_click_event(self, user_id: str, event: Dict[str, Any], ctx) -> Iterable[str]:
        """Process click event and add to user journey"""
        
        touchpoint = TouchPoint(
            event_id=event.get('event_id'),
            timestamp=event.get('timestamp'),
            campaign_id=event.get('campaign_id'),
            creative_id=event.get('creative_id'),
            placement_id=event.get('placement_id'),
            event_type='click',
            bid_price_usd=event.get('bid_price_usd', 0.0),
            device_type=event.get('device_info', {}).get('type', 'unknown'),
            geo_country=event.get('geo', {}).get('country', 'unknown'),
            session_id=event.get('session_id', '')
        )
        
        self.journey_state.add(json.dumps(asdict(touchpoint)))
        
        cleanup_time = ctx.timestamp() + (25 * 60 * 60 * 1000)  # 25 hours in milliseconds
        ctx.timer_service().register_event_time_timer(cleanup_time)
        
        logger.debug(f"Added click touchpoint for user {user_id}: {touchpoint.campaign_id}")
        return []
    
    def _process_conversion_event(self, user_id: str, event: Dict[str, Any], ctx) -> Iterable[str]:
        """Process conversion event and calculate attribution"""
        
        touchpoints_json = list(self.journey_state.get())
        
        if not touchpoints_json:
            logger.warning(f"No touchpoints found for conversion user {user_id}")
            return []
        
        touchpoints = []
        for tp_json in touchpoints_json:
            try:
                tp_dict = json.loads(tp_json)
                touchpoints.append(TouchPoint(**tp_dict))
            except Exception as e:
                logger.error(f"Error parsing touchpoint: {e}")
                continue
        
        if not touchpoints:
            logger.warning(f"No valid touchpoints for conversion user {user_id}")
            return []
        
        conversion_time = datetime.fromisoformat(event.get('timestamp').replace('Z', '+00:00'))
        attribution_window_start = conversion_time - timedelta(hours=24)
        
        valid_touchpoints = []
        for tp in touchpoints:
            tp_time = datetime.fromisoformat(tp.timestamp.replace('Z', '+00:00'))
            if tp_time >= attribution_window_start and tp_time <= conversion_time:
                valid_touchpoints.append(tp)
        
        if not valid_touchpoints:
            logger.warning(f"No touchpoints within 24h window for conversion user {user_id}")
            return []
        
        valid_touchpoints.sort(key=lambda x: x.timestamp)
        
        journey = self._create_user_journey(user_id, valid_touchpoints)
        
        attribution_results = []
        conversion_value = event.get('conversion_value_usd', 0.0)
        
        for model in AttributionModel:
            attributed_touchpoints = self._calculate_attribution(
                valid_touchpoints, conversion_value, model
            )
            
            result = AttributionResult(
                conversion_event_id=event.get('event_id'),
                conversion_timestamp=event.get('timestamp'),
                user_id=user_id,
                conversion_type=event.get('conversion_type', 'unknown'),
                conversion_value_usd=conversion_value,
                order_id=event.get('order_id'),
                attribution_model=model.value,
                journey=journey,
                attributed_touchpoints=attributed_touchpoints,
                total_attributed_value=conversion_value,
                calculation_timestamp=datetime.utcnow().isoformat() + 'Z'
            )
            
            attribution_results.append(json.dumps(asdict(result), default=str))
        
        logger.info(f"Calculated attribution for user {user_id}: {len(valid_touchpoints)} touchpoints, ${conversion_value}")
        
        return attribution_results
    
    def _create_user_journey(self, user_id: str, touchpoints: List[TouchPoint]) -> UserJourney:
        """Create user journey summary from touchpoints"""
        
        first_touch = min(touchpoints, key=lambda x: x.timestamp)
        last_touch = max(touchpoints, key=lambda x: x.timestamp)
        
        first_time = datetime.fromisoformat(first_touch.timestamp.replace('Z', '+00:00'))
        last_time = datetime.fromisoformat(last_touch.timestamp.replace('Z', '+00:00'))
        
        duration_hours = (last_time - first_time).total_seconds() / 3600
        unique_campaigns = len(set(tp.campaign_id for tp in touchpoints))
        
        return UserJourney(
            user_id=user_id,
            touchpoints=touchpoints,
            first_touch_timestamp=first_touch.timestamp,
            last_touch_timestamp=last_touch.timestamp,
            total_touchpoints=len(touchpoints),
            unique_campaigns=unique_campaigns,
            journey_duration_hours=duration_hours
        )
    
    def _calculate_attribution(self, touchpoints: List[TouchPoint], 
                             conversion_value: float, 
                             model: AttributionModel) -> List[Dict[str, Any]]:
        """Calculate attribution weights for touchpoints based on model"""
        
        attributed_touchpoints = []
        
        if model == AttributionModel.FIRST_TOUCH:
            # 100% credit to first touchpoint
            first_tp = touchpoints[0]
            attributed_touchpoints.append({
                'touchpoint': asdict(first_tp),
                'attribution_weight': 1.0,
                'attributed_value': conversion_value
            })
            
        elif model == AttributionModel.LAST_TOUCH:
            # 100% credit to last touchpoint
            last_tp = touchpoints[-1]
            attributed_touchpoints.append({
                'touchpoint': asdict(last_tp),
                'attribution_weight': 1.0,
                'attributed_value': conversion_value
            })
            
        elif model == AttributionModel.LINEAR:
            # Equal credit to all touchpoints
            weight = 1.0 / len(touchpoints)
            value_per_tp = conversion_value / len(touchpoints)
            
            for tp in touchpoints:
                attributed_touchpoints.append({
                    'touchpoint': asdict(tp),
                    'attribution_weight': weight,
                    'attributed_value': value_per_tp
                })
                
        elif model == AttributionModel.TIME_DECAY:
            # More credit to recent touchpoints (exponential decay)
            conversion_time = datetime.fromisoformat(touchpoints[-1].timestamp.replace('Z', '+00:00'))
            
            weights = []
            for tp in touchpoints:
                tp_time = datetime.fromisoformat(tp.timestamp.replace('Z', '+00:00'))
                hours_before = (conversion_time - tp_time).total_seconds() / 3600
                # Exponential decay with half-life of 12 hours
                weight = 0.5 ** (hours_before / 12)
                weights.append(weight)
            
            total_weight = sum(weights)
            normalized_weights = [w / total_weight for w in weights]
            
            for i, tp in enumerate(touchpoints):
                attributed_touchpoints.append({
                    'touchpoint': asdict(tp),
                    'attribution_weight': normalized_weights[i],
                    'attributed_value': conversion_value * normalized_weights[i]
                })
                
        elif model == AttributionModel.POSITION_BASED:
            # 40% first, 40% last, 20% distributed among middle touchpoints
            if len(touchpoints) == 1:
                attributed_touchpoints.append({
                    'touchpoint': asdict(touchpoints[0]),
                    'attribution_weight': 1.0,
                    'attributed_value': conversion_value
                })
            elif len(touchpoints) == 2:
                for i, tp in enumerate(touchpoints):
                    attributed_touchpoints.append({
                        'touchpoint': asdict(tp),
                        'attribution_weight': 0.5,
                        'attributed_value': conversion_value * 0.5
                    })
            else:
                # First touchpoint: 40%
                attributed_touchpoints.append({
                    'touchpoint': asdict(touchpoints[0]),
                    'attribution_weight': 0.4,
                    'attributed_value': conversion_value * 0.4
                })
                
                # Last touchpoint: 40%
                attributed_touchpoints.append({
                    'touchpoint': asdict(touchpoints[-1]),
                    'attribution_weight': 0.4,
                    'attributed_value': conversion_value * 0.4
                })
                
                # Middle touchpoints: 20% distributed equally
                middle_touchpoints = touchpoints[1:-1]
                if middle_touchpoints:
                    middle_weight = 0.2 / len(middle_touchpoints)
                    middle_value = conversion_value * middle_weight
                    
                    for tp in middle_touchpoints:
                        attributed_touchpoints.append({
                            'touchpoint': asdict(tp),
                            'attribution_weight': middle_weight,
                            'attributed_value': middle_value
                        })
        
        return attributed_touchpoints
    
    def on_timer(self, timestamp: int, ctx: 'KeyedProcessFunction.OnTimerContext') -> Iterable[str]:
        """Clean up expired state (handled automatically by TTL)"""
        return []


def create_kafka_consumer(bootstrap_servers: str, topic: str, group_id: str) -> FlinkKafkaConsumer:
    """Create Kafka consumer for enriched events"""
    properties = {
        'bootstrap.servers': bootstrap_servers,
        'group.id': group_id,
        'auto.offset.reset': 'earliest',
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
    """Create Kafka producer for attribution results"""
    properties = {
        'bootstrap.servers': bootstrap_servers,
        'acks': 'all',
        'retries': '3',
        'compression.type': 'lz4',
        'batch.size': '16384',
        'linger.ms': '10'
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
    
    env.enable_checkpointing(120000)  # Checkpoint every 2 minutes
    env.get_checkpoint_config().set_checkpoint_timeout(30000)  # 30 second timeout
    env.get_checkpoint_config().set_max_concurrent_checkpoints(1)
    
    kafka_bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    input_topic = 'enriched-events'
    output_topic = 'attribution-results'
    
    logger.info(f"Starting Attribution Tracking Job")
    logger.info(f"Kafka servers: {kafka_bootstrap_servers}")
    logger.info(f"Input topic: {input_topic}")
    logger.info(f"Output topic: {output_topic}")
    
    kafka_consumer = create_kafka_consumer(
        bootstrap_servers=kafka_bootstrap_servers,
        topic=input_topic,
        group_id='attribution-tracking-job'
    )
    
    kafka_producer = create_kafka_producer(
        bootstrap_servers=kafka_bootstrap_servers,
        topic=output_topic
    )
    
    event_stream = env.add_source(kafka_consumer).name("Enriched Events")
    
    parsed_stream = event_stream.map(
        EventParsingFunction(),
        output_type=Types.TUPLE([Types.STRING(), Types.PICKLED_BYTE_ARRAY()])
    ).filter(lambda x: x is not None).name("Event Parsing and Filtering")
    
    timestamped_stream = parsed_stream.assign_timestamps_and_watermarks(
        WatermarkStrategy.for_bounded_out_of_orderness(Time.minutes(5))
        .with_timestamp_assigner(lambda event_tuple, timestamp: 
            int(datetime.fromisoformat(
                event_tuple[1].get('timestamp', datetime.utcnow().isoformat()).replace('Z', '+00:00')
            ).timestamp() * 1000)
        )
    ).name("Timestamp Assignment")
    
    keyed_stream = timestamped_stream.key_by(lambda x: x[0])
    
    attribution_stream = keyed_stream.process(
        AttributionTrackingFunction(),
        output_type=Types.STRING()
    ).name("Attribution Tracking")
    
    attribution_stream.add_sink(kafka_producer).name("Attribution Results Sink")
    
    env.execute("Attribution Tracking Job")


if __name__ == '__main__':
    main()