import json
import os
import datetime
import base64
import cv2
import numpy as np
from confluent_kafka import Consumer

# ==========================================
#   CONFIGURATION
# ==========================================
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPORTS_DIR = os.path.join(SCRIPT_DIR, "reports")
EVIDENCE_DIR = os.path.join(SCRIPT_DIR, "evidence_photos")

# Create folders if they don't exist
if not os.path.exists(REPORTS_DIR): os.makedirs(REPORTS_DIR)
if not os.path.exists(EVIDENCE_DIR): os.makedirs(EVIDENCE_DIR)

# CONNECTS TO: Local Docker Kafka
KAFKA_CONF = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'mission_control_v2',
    'auto.offset.reset': 'latest'
}

BATCH_SIZE = 3 

def save_evidence_photo(base64_string, weed_name):
    """Decodes the image string and saves it as a JPG file."""
    try:
        # Decode Base64 -> Bytes
        img_bytes = base64.b64decode(base64_string)
        # Bytes -> Numpy Array
        nparr = np.frombuffer(img_bytes, np.uint8)
        # Array -> Image
        img = cv2.imdecode(nparr, cv2.IMREAD_COLOR)
        
        timestamp = datetime.datetime.now().strftime('%H%M%S')
        filename = f"{weed_name}_{timestamp}.jpg"
        filepath = os.path.join(EVIDENCE_DIR, filename)
        
        cv2.imwrite(filepath, img)
        return filepath
    except Exception as e:
        print(f" [⚠️] Image Error: {e}")
        return None

def save_report(weeds, location):
    filename = f"field_report_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    filepath = os.path.join(REPORTS_DIR, filename)
    
    data = {
        "location": location,
        "weed_breakdown": weeds,
        "timestamp": str(datetime.datetime.now())
    }
    
    with open(filepath, 'w') as f:
        json.dump(data, f)
    print(f" [📄] REPORT SAVED: {filename}")

def main():
    print(" [📡] MISSION CONTROL ONLINE")
    print(f"      Watching Local Docker (localhost:9092)...")
    print(f"      Saving Photos to: {EVIDENCE_DIR}")
    
    consumer = Consumer(KAFKA_CONF)
    consumer.subscribe(['field_ops'])

    batch_weeds = []
    last_location = {}

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error(): continue

            packet = json.loads(msg.value().decode('utf-8'))
            
            if packet['event'] == 'ELIMINATION':
                target = packet['data']['target']
                print(f" [⬇️] DETECTED: {target}")
                
                # 1. SAVE THE PHOTO
                if 'image' in packet:
                    photo_path = save_evidence_photo(packet['image'], target)
                    if photo_path:
                        print(f"      -> Evidence saved: {os.path.basename(photo_path)}")

                # 2. BATCH DATA FOR BRAIN
                batch_weeds.append(target)
                if 'location' in packet:
                    last_location = packet['location']

                if len(batch_weeds) >= BATCH_SIZE:
                    save_report(batch_weeds, last_location)
                    batch_weeds = []

    except KeyboardInterrupt:
        consumer.close()

if __name__ == "__main__":
    main()