#!/usr/bin/env python3
"""
Kafka Producer for Log Ingestion Pipeline
Reads logs.json and publishes events to Kafka topic 'ingestion-logs'
"""

import json
import time
import logging
import os
from datetime import datetime
from typing import Dict, Any
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class LogIngestionProducer:
    def __init__(self, bootstrap_servers=None, topic=None):
        if bootstrap_servers is None:
            bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        if topic is None:
            topic = os.getenv('KAFKA_TOPIC', 'ingestion-logs')

        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda x: json.dumps(x).encode('utf-8'),
            key_serializer=lambda x: x.encode('utf-8') if x else None,
            retries=5,
            retry_backoff_ms=100,
            request_timeout_ms=30000,
            acks='all'
        )
        logger.info(f"Producer initialized for topic: {topic}")

    def enhance_log_event(self, log_event: Dict[str, Any]) -> Dict[str, Any]:
        """
        Enhance log event with improved structure and additional metadata
        """
        enhanced_event = {
            # Core event data
            "event_id": f"{log_event['Source']}_{log_event['Objet']}_{int(time.time() * 1000)}",
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "ingestion_timestamp": datetime.utcnow().isoformat() + "Z",

            # Execution details
            "execution": {
                "status": log_event['Etat'],
                "start_time": log_event['Debut'],
                "end_time": log_event['Fin'],
                "duration_seconds": log_event['Duree secondes'],
                "cpu_time_seconds": log_event['cpu_time (sec)'],
                "memory_used_bytes": log_event['memory_used (bytes)'],
                "description": log_event['Description']
            },

            # Source information
            "source": {
                "name": log_event['Source'],
                "object": log_event['Objet'],
                "company": log_event['Entreprise'],
                "zone": log_event['Zone']
            },

            # Metrics for monitoring
            "metrics": {
                "success": 1 if log_event['Etat'] == 'SUCCESS' else 0,
                "failure": 1 if log_event['Etat'] == 'FAILED' else 0,
                "duration_ms": log_event['Duree secondes'] * 1000,
                "cpu_usage_seconds": log_event['cpu_time (sec)'],
                "memory_usage_mb": round(log_event['memory_used (bytes)'] / (1024 * 1024), 2)
            },

            # Labels for Grafana/Prometheus
            "labels": {
                "status": log_event['Etat'].lower(),
                "source": log_event['Source'],
                "object": log_event['Objet'],
                "company": log_event['Entreprise'],
                "zone": log_event['Zone'],
                "service": "ingestion-microservice",
                "environment": "production"
            }
        }

        return enhanced_event

    def publish_logs(self, logs_file='logs.json', delay_seconds=1):
        """
        Read logs from file and publish to Kafka
        """
        try:
            with open(logs_file, 'r') as f:
                content = f.read().strip()

                # Try to parse as JSON array first
                try:
                    logs = json.loads(content)
                except json.JSONDecodeError:
                    # If that fails, try parsing as newline-delimited JSON (NDJSON)
                    logs = []
                    for line in content.split('\n'):
                        if line.strip():
                            logs.append(json.loads(line.strip()))

            logger.info(f"Loaded {len(logs)} log events from {logs_file}")

            for i, log_event in enumerate(logs):
                enhanced_event = self.enhance_log_event(log_event)

                # Use source as partition key for better distribution
                partition_key = f"{log_event['Source']}_{log_event['Entreprise']}"

                try:
                    future = self.producer.send(
                        self.topic,
                        value=enhanced_event,
                        key=partition_key
                    )

                    # Wait for confirmation
                    record_metadata = future.get(timeout=10)

                    logger.info(f"Published event {i+1}/{len(logs)} - "
                              f"Topic: {record_metadata.topic}, "
                              f"Partition: {record_metadata.partition}, "
                              f"Offset: {record_metadata.offset}")

                except KafkaError as e:
                    logger.error(f"Failed to publish event {i+1}: {e}")

                # Add delay between messages to simulate real-time ingestion
                if delay_seconds > 0:
                    time.sleep(delay_seconds)

            # Ensure all messages are sent
            self.producer.flush()
            logger.info("All log events published successfully")

        except FileNotFoundError:
            logger.error(f"Log file {logs_file} not found")
        except json.JSONDecodeError:
            logger.error(f"Invalid JSON in {logs_file}")
        except Exception as e:
            logger.error(f"Unexpected error: {e}")

    def close(self):
        """Close the producer"""
        self.producer.close()
        logger.info("Producer closed")

def main():
    """Main execution function"""
    producer = LogIngestionProducer()

    try:
        # Publish logs with 2 second delay between events
        producer.publish_logs(delay_seconds=2)
    except KeyboardInterrupt:
        logger.info("Publishing interrupted by user")
    finally:
        producer.close()

if __name__ == "__main__":
    main()