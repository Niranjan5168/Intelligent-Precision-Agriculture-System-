import json
import os
from confluent_kafka import Consumer, Producer

# ==========================================
#   CONFIGURATION
# ==========================================
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

# 1. SOURCE: Aiven Cloud (SSL Protected)
# ⚠️ PASTE YOUR AIVEN URI HERE
CLOUD_CONF = {
    'bootstrap.servers': 'agri-cloud-sindhurniranjan-a83e.i.aivencloud.com:20381',
    'security.protocol': 'SSL',
    'ssl.ca.location': os.path.join(SCRIPT_DIR, 'certs', 'ca.pem'),
    'ssl.certificate.location': os.path.join(SCRIPT_DIR, 'certs', 'service.cert'),
    'ssl.key.location': os.path.join(SCRIPT_DIR, 'certs', 'service.key'),
    'group.id': 'cloud_bridge_v1',
    'auto.offset.reset': 'latest'
}

# 2. DESTINATION: Docker Kafka (Localhost)
LOCAL_CONF = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': 'bridge_agent'
}

def main():
    print(" [🌉] BRIDGE SERVICE STARTED")
    print("      Connecting Cloud (Aiven) -> Local (Docker)...")
    
    cloud_consumer = Consumer(CLOUD_CONF)
    cloud_consumer.subscribe(['field_ops'])
    
    local_producer = Producer(LOCAL_CONF)

    count = 0
    try:
        while True:
            msg = cloud_consumer.poll(1.0)
            if msg is None: continue
            if msg.error(): continue

            # PASS-THROUGH: Take bytes from Cloud, push bytes to Docker
            local_producer.produce('field_ops', msg.value())
            local_producer.poll(0)
            
            count += 1
            print(f"\r [🔄] Packets Bridged: {count}", end="")

    except KeyboardInterrupt:
        print("\nBridge Stopped.")
        cloud_consumer.close()

if __name__ == "__main__":
    main()