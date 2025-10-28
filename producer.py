import csv
import json
from kafka import KafkaProducer
from kafka.errors import KafkaError
import sys

#---Configuration ---
DATA_SOURCE_FILE = '' #path to dataset
KAFKA_BROKER_LIST = [''] #insert broker ip: with port
DEFAULT_TOPIC_PREFIX = 'topic'

def initialize_kafka_sender(broker_addresses):
    print(f"Initializing Kafka sender connection to: {broker_addresses}")
    try:
        sender = KafkaProducer(
            bootstrap_servers=broker_addresses,
            value_serializer=lambda msg_value: json.dumps(msg_value).encode('utf-8'),
            key_serializer=lambda msg_key: msg_key.encode('utf-8') if isinstance(msg_key, str) else None,
            linger_ms=0,
            batch_size=16384
        )
        print("Kafka sender connected.")
        return sender
    except KafkaError as ke:
        print(f" Kafka connection error: {ke}")
        return None
    except Exception as e:
        print(f" Unexpected error during sender initialization: {e}")
        return None

def send_eof_signals(kafka_sender, topic_prefix):
    print("Sending EOF signals...")
    eof_payload = {'type': 'EOF'}
    topics_to_signal = [
        f'{topic_prefix}-cpu', f'{topic_prefix}-mem',
        f'{topic_prefix}-net', f'{topic_prefix}-disk'
    ]
    for target_topic in topics_to_signal:
        try:
            kafka_sender.send(target_topic, key='EOF_MARKER', value=eof_payload)
            print(f" -> Sent EOF to {target_topic}")
        except Exception as e:
            print(f"Warning: Failed to send EOF to {target_topic}: {e}")
    print("Finished sending EOF signals.")

def stream_csv_to_kafka(csv_filepath, broker_addresses, topic_prefix=DEFAULT_TOPIC_PREFIX):
    
    kafka_sender = initialize_kafka_sender(broker_addresses)
    if not kafka_sender:
        print("Cannot proceed without a Kafka sender connection.")
        sys.exit(1)

    print(f"Starting to stream data from: {csv_filepath}")
    records_processed = 0
    
    try:
        with open(csv_filepath, 'r', newline='') as csv_file:
            data_reader = csv.DictReader(csv_file)
            
            for data_row in data_reader:
                #extract common fields safely
                server_ident = data_row.get('server_id', f'unknown_{records_processed}')
                time_val = data_row.get('ts')

                if time_val is None or server_ident.startswith('unknown_'):
                    print(f"Warning: Skipping row {records_processed + 1} due to missing 'ts' or 'server_id': {data_row}")
                    continue

                common_data = {'ts': time_val, 'server_id': server_ident}

                if 'cpu_pct' in data_row:
                    cpu_payload = {**common_data, 'cpu_pct': data_row.get('cpu_pct')}
                    kafka_sender.send(f'{topic_prefix}-cpu', key=server_ident, value=cpu_payload)

                if 'mem_pct' in data_row:
                    mem_payload = {**common_data, 'mem_pct': data_row.get('mem_pct')}
                    kafka_sender.send(f'{topic_prefix}-mem', key=server_ident, value=mem_payload)

                if 'disk_io' in data_row:
                    disk_payload = {**common_data, 'disk_io': data_row.get('disk_io')}
                    kafka_sender.send(f'{topic_prefix}-disk', key=server_ident, value=disk_payload)

                if 'net_in' in data_row and 'net_out' in data_row:
                    net_payload = {**common_data, 'net_in': data_row.get('net_in'), 'net_out': data_row.get('net_out')}
                    kafka_sender.send(f'{topic_prefix}-net', key=server_ident, value=net_payload)

                records_processed += 1
                if records_processed % 1000 == 0:
                    print(f" -> Sent data for {records_processed} records...")

        print(f"\nFinished reading {records_processed} records from CSV.")
        
        send_eof_signals(kafka_sender, topic_prefix)

    except FileNotFoundError:
        print(f" Critical Error: The file '{csv_filepath}' was not found.")
    except KeyError as ke:
        print(f" Critical Error: Missing expected column in CSV header: {ke}")
    except Exception as e:
        print(f" An unexpected error occurred during streaming: {e}")
    finally:
        if kafka_sender:
            print("Flushing any remaining messages...")
            kafka_sender.flush()
            print("Closing Kafka sender connection.")
            kafka_sender.close()
            print(" Data streaming complete.")

if __name__ == '__main__':
    print("--- Kafka Data Producer Script ---")
    stream_csv_to_kafka(DATA_SOURCE_FILE, KAFKA_BROKER_LIST, DEFAULT_TOPIC_PREFIX)
    print("--- Producer script finished ---")
