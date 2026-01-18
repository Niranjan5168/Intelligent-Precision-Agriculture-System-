import json
import time
import requests
import random
import os
import base64
from confluent_kafka import Producer

# ==========================================
#   CONFIGURATION
# ==========================================
# ⚠️ PASTE YOUR AIVEN URI HERE
Aiven_URI = os.getenv("KAFKA_BOOTSTRAP_SERVER", "agri-cloud-sindhurniranjan-a83e.i.aivencloud.com:20381")
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

KAFKA_CONF = {
    'bootstrap.servers': AIVEN_URI,
    'security.protocol': 'SSL',
    'ssl.ca.location': os.path.join(SCRIPT_DIR, 'certs', 'ca.pem'),
    'ssl.certificate.location': os.path.join(SCRIPT_DIR, 'certs', 'service.cert'),
    'ssl.key.location': os.path.join(SCRIPT_DIR, 'certs', 'service.key'),
    'client.id': 'mock_robot_v1',
}

TEST_WEEDS = ["Nutsedge", "SpottedSpurge", "Morningglory"]

def get_ip_location():
    try:
        r = requests.get('http://ip-api.com/json/', timeout=5).json()
        if r['status'] == 'success':
            return {"lat": r['lat'], "lon": r['lon'], "city": r['city']}
    except: pass
    return {"lat": 12.9716, "lon": 77.5946, "city": "Bengaluru (Simulated)"}

def main():
    print(" [🤖] MOCK RASPBERRY PI ONLINE")
    print("      Connecting to Aiven Cloud...")
    producer = Producer(KAFKA_CONF)
    
    location = get_ip_location()
    print(f" [📍] GPS LOCKED: {location['city']} ({location['lat']}, {location['lon']})")

    try:
        while True:
            target = random.choice(TEST_WEEDS)
            print(f" [🚜] SENDING: {target}")

            # Fake Image Data
            img_b64 = base64.b64encode(b'fake_image_bytes').decode('utf-8')

            payload = {
                "timestamp": time.time(),
                "event": "ELIMINATION",
                "location": location,
                "data": {"target": target, "chemical_ml": 10.0},
                "image": img_b64
            }

            producer.produce("field_ops", json.dumps(payload).encode('utf-8'))
            producer.poll(0)
            
            time.sleep(5) # Send every 5 seconds

    except KeyboardInterrupt:
        producer.flush()

if __name__ == "__main__":
    main()