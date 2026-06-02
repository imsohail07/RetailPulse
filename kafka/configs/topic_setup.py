"""
RetailPulse DE Platform
Kafka Topic Admin — Creates and configures all required topics
"""

import logging
import os
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("KafkaAdmin")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

TOPIC_CONFIGS = [
    NewTopic(
        name="transactions_topic",
        num_partitions=6,            # Partition by store (8 stores → 6 partitions balances well)
        replication_factor=1,        # Local dev; use 3 in prod
        topic_configs={
            "retention.ms":          str(7 * 24 * 60 * 60 * 1000),   # 7 days
            "cleanup.policy":        "delete",
            "compression.type":      "gzip",
            "max.message.bytes":     str(1 * 1024 * 1024),            # 1 MB
            "min.insync.replicas":   "1",
        }
    ),
    NewTopic(
        name="inventory_topic",
        num_partitions=4,
        replication_factor=1,
        topic_configs={
            "retention.ms":          str(3 * 24 * 60 * 60 * 1000),   # 3 days
            "cleanup.policy":        "delete",
            "compression.type":      "gzip",
        }
    ),
    NewTopic(
        name="customer_events",
        num_partitions=4,
        replication_factor=1,
        topic_configs={
            "retention.ms":          str(14 * 24 * 60 * 60 * 1000),  # 14 days
            "cleanup.policy":        "delete",
            "compression.type":      "gzip",
        }
    ),
    NewTopic(
        name="dlq_topic",
        num_partitions=2,
        replication_factor=1,
        topic_configs={
            "retention.ms":          str(30 * 24 * 60 * 60 * 1000),  # 30 days
            "cleanup.policy":        "delete",
        }
    ),
]


def create_topics() -> None:
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    try:
        results = admin.create_topics(new_topics=TOPIC_CONFIGS, validate_only=False)
        for topic, future in results.items():
            try:
                future.result()
                logger.info(f"Created topic: {topic}")
            except TopicAlreadyExistsError:
                logger.info(f"Topic already exists: {topic}")
            except Exception as e:
                logger.error(f"Failed to create topic {topic}: {e}")
    finally:
        admin.close()


def list_topics() -> None:
    from kafka import KafkaConsumer
    consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    topics = consumer.topics()
    consumer.close()
    logger.info(f"Available topics: {sorted(topics)}")


if __name__ == "__main__":
    create_topics()
    list_topics()
