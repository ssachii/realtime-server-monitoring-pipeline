import csv
import json
from kafka import KafkaConsumer
import time

def create_consumer(topics, bootstrap_servers, group_id):
    return KafkaConsumer(
        *topics,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        consumer_timeout_ms=60000


def consume_net_disk(bootstrap_servers='', topic_prefix='topic'): #insert broker ip: with port
    topics = [f'{topic_prefix}-net', f'{topic_prefix}-disk']

    consumer = create_consumer(topics, bootstrap_servers, 'consumer-group-2') 

    net_file = open('net_data.csv', 'w', newline='')
    disk_file = open('disk_data.csv', 'w', newline='')

    net_writer = csv.writer(net_file)
    disk_writer = csv.writer(disk_file)

    net_writer.writerow(['ts', 'server_id', 'net_in', 'net_out'])
    disk_writer.writerow(['ts', 'server_id', 'disk_io'])

    print("Consumer-2 started. Listening for Network and Disk metrics...")

    eof_count = 0
    eof_topics = set()

    try:
        for message in consumer:
            topic = message.topic
            value = message.value

            if isinstance(value, dict) and value.get('type') == 'EOF':
                eof_topics.add(topic)
                print(f"Received EOF signal from {topic}")

                if len(eof_topics) >= 2:
                    print("EOF received from all topics. Stopping consumer...")
                    break
                continue

            if not isinstance(value, dict):
                print(f"Warning: Received non-dictionary message on topic {topic}: {value}")
                continue

            if 'net' in topic:
                ts = value.get('ts')
                server_id = value.get('server_id')
                net_in = value.get('net_in')
                net_out = value.get('net_out')
                if ts is not None and server_id is not None and net_in is not None and net_out is not None:
                    net_writer.writerow([ts, server_id, net_in, net_out])
                    net_file.flush()

            elif 'disk' in topic:
                ts = value.get('ts')
                server_id = value.get('server_id')
                disk_io = value.get('disk_io')
                if ts is not None and server_id is not None and disk_io is not None:
                    disk_writer.writerow([ts, server_id, disk_io])
                    disk_file.flush()

    except Exception as e:
        print(f"An error occurred during consumption: {e}")
    except KeyboardInterrupt:
        print("Consumer stopped manually.")

    finally:
        net_file.close()
        disk_file.close()
        consumer.close()
        print("Consumer-2 has been closed. Data saved to net_data.csv and disk_data.csv")


if __name__ == '__main__':
    BOOTSTRAP_SERVERS = '' #insert broker ip: with port
    TOPIC_PREFIX = 'topic'
    consume_net_disk(BOOTSTRAP_SERVERS, TOPIC_PREFIX)
