#!/usr/bin/env python3
"""
Kafka Consumer for Log Ingestion Pipeline
Consumes events from 'ingestion-logs' topic and forwards to Loki for Grafana monitoring
"""

import json
import logging
import time
import requests
import os
from datetime import datetime
from typing import Dict, Any, List
from kafka import KafkaConsumer
from kafka.errors import KafkaError

# Configure logging
logging.basicConfig(level=logging.DEBUG, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class LogIngestionConsumer:
    def __init__(self,
                 bootstrap_servers=None,
                 topic=None,
                 loki_url=None,
                 group_id='log-processor'):

        if bootstrap_servers is None:
            bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        if topic is None:
            topic = os.getenv('KAFKA_TOPIC', 'ingestion-logs')
        if loki_url is None:
            loki_url = os.getenv('LOKI_URL', 'http://localhost:3100/loki/api/v1/push')

        self.topic = topic
        self.loki_url = loki_url

        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda m: m.decode('utf-8') if m else None,
            consumer_timeout_ms=10000
        )

        logger.info(f"Consumer initialized for topic: {topic}, group: {group_id}")

    def extract_labels(self, event: Dict[str, Any]) -> Dict[str, str]:
        """
        Extract labels from event for Loki/Grafana
        """
        labels = event.get('labels', {})

        # Ensure all label values are strings
        return {k: str(v) for k, v in labels.items()}

    def format_for_loki(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """
        Format event for Loki ingestion
        """
        labels = self.extract_labels(event)

        # Create timestamp in nanoseconds for Loki
        timestamp_ns = str(int(time.time() * 1000000000))

        # Create log line with structured data
        log_line = {
            "event_id": event.get("event_id"),
            "status": event["execution"]["status"],
            "source": event["source"]["name"],
            "object": event["source"]["object"],
            "company": event["source"]["company"],
            "zone": event["source"]["zone"],
            "duration_seconds": event["execution"]["duration_seconds"],
            "cpu_time_seconds": event["execution"]["cpu_time_seconds"],
            "memory_used_bytes": event["execution"]["memory_used_bytes"],
            "memory_used_mb": event["metrics"]["memory_usage_mb"],
            "description": event["execution"]["description"],
            "start_time": event["execution"]["start_time"],
            "end_time": event["execution"]["end_time"],
            "ingestion_timestamp": event.get("ingestion_timestamp")
        }

        return {
            "streams": [
                {
                    "stream": labels,
                    "values": [
                        [timestamp_ns, json.dumps(log_line)]
                    ]
                }
            ]
        }

    def send_to_loki(self, loki_data: Dict[str, Any]) -> bool:
        """
        Send formatted data to Loki
        """
        try:
            headers = {'Content-Type': 'application/json'}
            logger.debug(f"Sending to Loki: {json.dumps(loki_data)[:200]}...")
            response = requests.post(
                self.loki_url,
                json=loki_data,
                headers=headers,
                timeout=10
            )

            if response.status_code == 204:
                logger.debug("Successfully sent data to Loki")
                return True
            else:
                logger.error(f"Failed to send to Loki: {response.status_code} - {response.text}")
                return False

        except requests.exceptions.RequestException as e:
            logger.error(f"Error sending to Loki: {e}")
            return False

    def process_event(self, event: Dict[str, Any]) -> bool:
        """
        Process a single event and send to Loki
        """
        try:
            # Format for Loki
            loki_data = self.format_for_loki(event)

            # Send to Loki
            success = self.send_to_loki(loki_data)

            if success:
                logger.info(f"Processed event: {event['event_id']} - "
                          f"Status: {event['execution']['status']} - "
                          f"Source: {event['source']['name']}")

            return success

        except Exception as e:
            logger.error(f"Error processing event: {e}")
            return False

    def consume_and_process(self):
        """
        Main consumer loop - consume events and process them
        """
        logger.info("Starting consumer loop...")

        processed_count = 0
        failed_count = 0

        try:
            for message in self.consumer:
                try:
                    event = message.value

                    # Process the event
                    if self.process_event(event):
                        processed_count += 1
                    else:
                        failed_count += 1

                    # Log progress every 10 messages
                    if (processed_count + failed_count) % 10 == 0:
                        logger.info(f"Progress: {processed_count} processed, {failed_count} failed")

                except json.JSONDecodeError as e:
                    logger.error(f"Invalid JSON in message: {e}")
                    failed_count += 1
                except Exception as e:
                    logger.error(f"Error processing message: {e}")
                    failed_count += 1

        except KeyboardInterrupt:
            logger.info("Consumer interrupted by user")
        except KafkaError as e:
            logger.error(f"Kafka error: {e}")
        finally:
            logger.info(f"Final stats: {processed_count} processed, {failed_count} failed")
            self.close()

    def close(self):
        """Close the consumer"""
        self.consumer.close()
        logger.info("Consumer closed")

def main():
    """Main execution function"""
    # Wait for Kafka and Loki to be ready
    logger.info("Starting consumer in 10 seconds to allow services to start...")
    time.sleep(10)

    consumer = LogIngestionConsumer()

    try:
        consumer.consume_and_process()
    except Exception as e:
        logger.error(f"Consumer failed: {e}")
    finally:
        consumer.close()

if __name__ == "__main__":
    main()