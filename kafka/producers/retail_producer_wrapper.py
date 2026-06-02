"""
RetailPulse DE Platform
Kafka Producer Wrapper — Uses Mock Kafka for local development
"""

import sys
import os
import argparse
import logging
import json
import time
from datetime import datetime

# Add project root to path FIRST
project_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, project_root)
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Now try imports
try:
    from kafka import KafkaProducer
    from kafka.errors import KafkaError
    REAL_KAFKA = True
except ImportError:
    REAL_KAFKA = False

if not REAL_KAFKA:
    from mock_kafka import get_producer, MOCK_TOPICS
else:
    from kafka import KafkaProducer

# Import the POS generator
from streaming.pos_generator import generate_transaction, generate_inventory_event, generate_customer_event

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s'
)
logger = logging.getLogger("RetailProducer")


def create_producer():
    """Create Kafka or mock producer"""
    if REAL_KAFKA:
        try:
            return KafkaProducer(
                bootstrap_servers=['localhost:9092'],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                request_timeout_ms=10000
            )
        except Exception as e:
            logger.warning(f"Real Kafka unavailable ({e}), falling back to mock")
            return get_producer()
    else:
        logger.info("Using Mock Kafka (Real Kafka not installed)")
        return get_producer()


def run_producer(interval=0.3):
    """Run the producer continuously"""
    producer = create_producer()
    msg_count = 0
    
    logger.info("=== RetailPulse Producer Started ===")
    logger.info(f"Interval: {interval}s | Topics: transactions, inventory")
    
    try:
        while True:
            # Generate transaction
            transaction = generate_transaction()
            producer.send('transactions_topic', transaction)
            
            # Generate inventory and customer events from the transaction
            inventory = generate_inventory_event(transaction)
            producer.send('inventory_topic', inventory)
            
            customer = generate_customer_event(transaction)
            producer.send('customer_events', customer)
            
            msg_count += 1
            if msg_count % 100 == 0:
                logger.info(f"✓ Produced {msg_count} messages")
                if hasattr(producer, 'flush'):
                    producer.flush()
                    
                # Show mock Kafka stats
                if not REAL_KAFKA and hasattr(producer, 'topics'):
                    from kafka.mock_kafka import get_topic_stats
                    stats = get_topic_stats()
                    logger.info(f"Topic stats: {json.dumps(stats, indent=2)}")
            
            time.sleep(interval)
    
    except KeyboardInterrupt:
        logger.info(f"\n✓ Producer stopped ({msg_count} messages)")
    finally:
        if hasattr(producer, 'close'):
            producer.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='RetailPulse Kafka Producer')
    parser.add_argument('--interval', type=float, default=0.3, help='Message interval (seconds)')
    args = parser.parse_args()
    
    run_producer(args.interval)
