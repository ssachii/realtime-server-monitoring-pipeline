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
        consumer_timeout_ms=1500000
    )

def consume_cpu_mem(bootstrap_servers='', topic_prefix='topic'): #insert broker ip: with port
    topics = [f'{topic_prefix}-cpu', f'{topic_prefix}-mem']

    consumer = create_consumer(topics, bootstrap_servers, 'consumer-group-1')

    cpu_file = open('cpu_data.csv', 'w', newline='')
    mem_file = open('mem_data.csv', 'w', newline='')

    cpu_writer = csv.writer(cpu_file)
    mem_writer = csv.writer(mem_file)

    cpu_writer.writerow(['ts', 'server_id', 'cpu_pct'])
    mem_writer.writerow(['ts', 'server_id', 'mem_pct'])

    print("Consumer-1 started. Listening for CPU and Memory metrics...")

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

            if 'cpu' in topic:
                ts = value.get('ts')
                server_id = value.get('server_id')
                cpu_pct = value.get('cpu_pct')
                if ts is not None and server_id is not None and cpu_pct is not None:
                    cpu_writer.writerow([ts, server_id, cpu_pct])
                    cpu_file.flush()

            elif 'mem' in topic:
                ts = value.get('ts')
                server_id = value.get('server_id')
                mem_pct = value.get('mem_pct')
                if ts is not None and server_id is not None and mem_pct is not None:
                    mem_writer.writerow([ts, server_id, mem_pct])
                    mem_file.flush()

    except Exception as e:
        print(f"An error occurred during consumption: {e}")
    except KeyboardInterrupt:
        print("Consumer stopped manually.")

    finally:
        cpu_file.close()
        mem_file.close()
        consumer.close()
        print("Consumer-1 has been closed. Data saved to cpu_data.csv and mem_data.csv.")


if __name__ == '__main__':
    BOOTSTRAP_SERVERS = '' #insert broker ip: with port
    TOPIC_PREFIX = 'topic'
    consume_cpu_mem(BOOTSTRAP_SERVERS, TOPIC_PREFIX)
