"""
RetailPulse DE Platform
Kafka Topic Setup Wrapper — Uses Mock Kafka for local development
"""

import logging
import os
import sys

# Try real Kafka first, fall back to mock
try:
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError
    REAL_KAFKA = True
except ImportError:
    REAL_KAFKA = False

if REAL_KAFKA:
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("KafkaAdmin")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def setup_with_real_kafka():
    """Setup topics on real Kafka broker"""
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
            request_timeout_ms=10000
        )
        
        topic_configs = [
            NewTopic(
                name="transactions_topic",
                num_partitions=6,
                replication_factor=1,
                topic_configs={
                    "retention.ms": str(7 * 24 * 60 * 60 * 1000),
                    "cleanup.policy": "delete",
                    "compression.type": "gzip",
                }
            ),
            NewTopic(
                name="inventory_topic",
                num_partitions=4,
                replication_factor=1,
                topic_configs={
                    "retention.ms": str(3 * 24 * 60 * 60 * 1000),
                    "cleanup.policy": "delete",
                    "compression.type": "gzip",
                }
            ),
            NewTopic(
                name="customer_events",
                num_partitions=4,
                replication_factor=1,
                topic_configs={
                    "retention.ms": str(14 * 24 * 60 * 60 * 1000),
                    "cleanup.policy": "delete",
                    "compression.type": "gzip",
                }
            ),
            NewTopic(
                name="dlq_topic",
                num_partitions=1,
                replication_factor=1,
                topic_configs={
                    "retention.ms": str(30 * 24 * 60 * 60 * 1000),
                    "cleanup.policy": "delete",
                }
            ),
        ]
        
        futures = admin_client.create_topics(topic_configs, validate_only=False)
        
        for topic, future in futures.items():
            try:
                future.result()  # Block until topic is created
                logger.info(f"✓ Topic '{topic}' created successfully")
            except TopicAlreadyExistsError:
                logger.info(f"✓ Topic '{topic}' already exists")
        
        admin_client.close()
        return True
    
    except Exception as e:
        logger.error(f"Failed to setup real Kafka: {e}")
        return False


def setup_with_mock_kafka():
    """Setup topics in mock Kafka"""
    import sys
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from mock_kafka import initialize_topics, get_topic_stats
    
    logger.info("Initializing Mock Kafka topics...")
    initialize_topics()
    
    stats = get_topic_stats()
    for topic_name, info in stats.items():
        logger.info(f"✓ Mock Topic '{topic_name}': {info['partitions']} partitions")
    
    return True


def main():
    """Main setup function"""
    logger.info("=" * 60)
    logger.info("RetailPulse Kafka Topic Setup")
    logger.info("=" * 60)
    
    if REAL_KAFKA:
        logger.info(f"Attempting to connect to Kafka at {KAFKA_BOOTSTRAP_SERVERS}...")
        if setup_with_real_kafka():
            logger.info("✓ Real Kafka setup complete")
            return
        else:
            logger.warning("Falling back to Mock Kafka...")
    else:
        logger.info("Real Kafka not installed, using Mock Kafka")
    
    setup_with_mock_kafka()
    logger.info("✓ Topic setup complete (using Mock Kafka)")


if __name__ == '__main__':
    main()
