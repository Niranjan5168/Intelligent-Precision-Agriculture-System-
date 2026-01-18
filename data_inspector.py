import json
import os
from confluent_kafka import Consumer

# ==========================================
#   AIVEN SSL CONFIGURATION
# ==========================================
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

KAFKA_CONF = {
    'bootstrap.servers': 'agri-cloud-sindhurniranjan-a83e.i.aivencloud.com:20381',
    'security.protocol': 'SSL',
    'ssl.ca.location': os.path.join(SCRIPT_DIR, 'certs', 'ca.pem'),
    'ssl.certificate.location': os.path.join(SCRIPT_DIR, 'certs', 'service.cert'),
    'ssl.key.location': os.path.join(SCRIPT_DIR, 'certs', 'service.key'),
    'group.id': 'inspector_gadget_v2', # Changed ID to ensure it reads fresh
    'auto.offset.reset': 'latest'
}

def main():
    consumer = Consumer(KAFKA_CONF)
    consumer.subscribe(['field_ops'])

    print("\n🔍 DATA INSPECTOR ONLINE. WAITING FOR RPI STREAM...\n")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue

            # Decode the Raw JSON
            raw_data = msg.value().decode('utf-8')
            json_data = json.loads(raw_data)

            # --- CLEANUP FOR DISPLAY ONLY ---
            # We copy the data so we don't delete the actual image from memory
            display_data = json_data.copy()
            
            if 'image' in display_data:
                # Replace the long string with a short summary
                img_len = len(display_data['image'])
                display_data['image'] = f"[IMAGE DATA HIDDEN - {img_len} characters]"

            # Pretty Print the CLEAN data
            print("------------------------------------------------")
            print(f" [📥] PACKET RECEIVED AT: {json_data.get('timestamp')}")
            print(json.dumps(display_data, indent=4)) 
            print("------------------------------------------------")

    except KeyboardInterrupt:
        print("\nInspector Closed.")
        consumer.close()

if __name__ == "__main__":
    main()