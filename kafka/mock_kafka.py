"""
Mock Kafka Implementation for Local Development Testing
Simulates Kafka producer/consumer without requiring a running broker
"""

import json
import threading
import queue
from typing import Dict, List, Callable, Any
from datetime import datetime
import logging

logger = logging.getLogger("MockKafka")


class MockTopic:
    """Simulates a Kafka topic with in-memory message queue"""
    
    def __init__(self, name: str, partitions: int = 1):
        self.name = name
        self.partitions = partitions
        self.messages: List[Dict[str, Any]] = []
        self.consumers = []
        self.lock = threading.Lock()
    
    def put(self, message: Any, key: str = None):
        """Send message to topic"""
        with self.lock:
            msg = {
                'timestamp': datetime.now().isoformat(),
                'key': key,
                'value': message,
                'topic': self.name
            }
            self.messages.append(msg)
            logger.info(f"Topic '{self.name}': Message {len(self.messages)}")
            
            # Notify all consumers
            for consumer in self.consumers:
                consumer.queue.put(msg)
    
    def subscribe(self, consumer):
        """Register consumer for this topic"""
        self.consumers.append(consumer)
        logger.info(f"Consumer subscribed to '{self.name}'")
    
    def get_messages(self, limit: int = None) -> List[Dict]:
        """Get all messages from topic"""
        with self.lock:
            if limit:
                return self.messages[-limit:]
            return self.messages.copy()


class MockConsumer:
    """Simulates a Kafka consumer"""
    
    def __init__(self, topics: List[str], group_id: str = "default"):
        self.topics = topics
        self.group_id = group_id
        self.queue = queue.Queue()
        self.running = True
        self.processed = 0
        logger.info(f"Consumer '{group_id}' created for topics: {topics}")
    
    def __iter__(self):
        return self
    
    def __next__(self):
        """Get next message from queue"""
        if not self.running:
            raise StopIteration
        try:
            msg = self.queue.get(timeout=1)
            self.processed += 1
            return msg
        except queue.Empty:
            return None
    
    def close(self):
        """Close consumer"""
        self.running = False
        logger.info(f"Consumer '{self.group_id}' closed ({self.processed} messages)")


class MockProducer:
    """Simulates a Kafka producer"""
    
    def __init__(self):
        self.sent = 0
        logger.info("Producer created")
    
    def send(self, topic: str, value: Any, key: str = None):
        """Send message to topic"""
        self.sent += 1
        if topic in MOCK_TOPICS:
            MOCK_TOPICS[topic].put(value, key)
        return MockFuture()
    
    def flush(self):
        """Flush pending messages"""
        logger.info(f"Producer flushed ({self.sent} messages)")
    
    def close(self):
        """Close producer"""
        logger.info(f"Producer closed ({self.sent} messages sent)")


class MockFuture:
    """Simulates Kafka FutureRecordMetadata"""
    
    def get(self, timeout=10):
        return {}


# Global topic registry
MOCK_TOPICS: Dict[str, MockTopic] = {}


def initialize_topics():
    """Create mock topics matching the real Kafka setup"""
    topics = [
        ("transactions_topic", 6),
        ("inventory_topic", 4),
        ("customer_events", 4),
        ("dlq_topic", 1)
    ]
    
    for topic_name, partitions in topics:
        MOCK_TOPICS[topic_name] = MockTopic(topic_name, partitions)
        logger.info(f"Mock topic '{topic_name}' initialized")


def get_producer():
    """Factory function to get a producer"""
    initialize_topics()
    return MockProducer()


def get_consumer(topics: List[str], group_id: str = "default"):
    """Factory function to get a consumer"""
    initialize_topics()
    consumer = MockConsumer(topics, group_id)
    for topic in topics:
        if topic in MOCK_TOPICS:
            MOCK_TOPICS[topic].subscribe(consumer)
    return consumer


def get_topic_stats() -> Dict[str, Dict]:
    """Get statistics about all topics"""
    stats = {}
    for name, topic in MOCK_TOPICS.items():
        stats[name] = {
            'partitions': topic.partitions,
            'message_count': len(topic.messages),
            'consumers': len(topic.consumers)
        }
    return stats
