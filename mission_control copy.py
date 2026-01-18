import json
import os
import base64
import cv2
import numpy as np
import random
import datetime
from confluent_kafka import Consumer

# ==========================================
#   CONFIGURATION
# ==========================================
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
EVIDENCE_DIR = os.path.join(SCRIPT_DIR, "mission_evidence")

# Create the folder if it doesn't exist
if not os.path.exists(EVIDENCE_DIR):
    os.makedirs(EVIDENCE_DIR)

KAFKA_CONF = {
    # ⚠️ PASTE YOUR AIVEN URI HERE
    'bootstrap.servers': 'agri-cloud-sindhurniranjan-a83e.i.aivencloud.com:20381', 
    'security.protocol': 'SSL',
    'ssl.ca.location': os.path.join(SCRIPT_DIR, 'certs', 'ca.pem'),
    'ssl.certificate.location': os.path.join(SCRIPT_DIR, 'certs', 'service.cert'),
    'ssl.key.location': os.path.join(SCRIPT_DIR, 'certs', 'service.key'),
    'group.id': 'recorder_dashboard_v1',
    'auto.offset.reset': 'latest'
}

# ECONOMICS
COST_PER_LITER = 50.0 

TACTICAL_LOGS = [
    "Target neutralized. Evidence secured.",
    "Chemical pressure nominal.",
    "Weed density suggests high soil nitrogen.",
    "Efficiency within green parameters.",
    "Visual confirmation positive. Archiving frame.",
    "Patrol route continuing. Sensors active."
]

def main():
    consumer = Consumer(KAFKA_CONF)
    consumer.subscribe(['field_ops'])

    mission_stats = {
        "weeds_killed": 0,
        "total_chem_ml": 0.0,
        "total_cost": 0.0
    }

    print("\033[H\033[J") 
    print(f" [📂] ARCHIVE FOLDER READY: {EVIDENCE_DIR}")
    print(" [⏳] WAITING FOR TARGETS...")
    
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error():
                print(f"Connection Error: {msg.error()}")
                continue

            try:
                packet = json.loads(msg.value().decode('utf-8'))
            except:
                continue 
            
            if packet['event'] == 'ELIMINATION':
                target_name = packet['data']['target']
                chem_used = packet['data']['chemical_ml']
                
                # UPDATE STATS
                mission_stats["weeds_killed"] += 1
                mission_stats["total_chem_ml"] += chem_used
                mission_stats["total_cost"] = (mission_stats["total_chem_ml"] / 1000.0) * COST_PER_LITER

                # --- DASHBOARD ---
                print("\033[H\033[J") 
                print("==========================================")
                print("   🛰️  GLOBAL MISSION CONTROL CENTER      ")
                print("==========================================")
                print(f" [📡] CONNECTION:   SECURE (mTLS)")
                print(f" [💾] ARCHIVING:    ACTIVE")
                print("------------------------------------------")
                print(f" [🎯] TOTAL KILLS:  {mission_stats['weeds_killed']}")
                print(f" [💧] CHEM USED:    {mission_stats['total_chem_ml']:.1f} ml")
                print(f" [💰] COST EST:     ${mission_stats['total_cost']:.2f}")
                print("------------------------------------------")
                print(f" [📝] TACTICAL LOG: {random.choice(TACTICAL_LOGS)}")
                print("==========================================")

                # --- IMAGE PROCESSING ---
                if 'image' in packet:
                    img_bytes = base64.b64decode(packet['image'])
                    np_arr = np.frombuffer(img_bytes, dtype=np.uint8)
                    frame = cv2.imdecode(np_arr, cv2.IMREAD_COLOR)
                    
                    if frame is not None:
                        # 1. ADD TEXT OVERLAY (Target Name)
                        label = f"CONFIRMED: {target_name}"
                        cv2.putText(frame, label, (10, 30), cv2.FONT_HERSHEY_SIMPLEX, 
                                   0.7, (0, 0, 255), 2)
                        
                        # 2. GENERATE TIMESTAMP
                        now = datetime.datetime.now()
                        timestamp_str = now.strftime("%Y-%m-%d_%H-%M-%S")
                        
                        # 3. SAVE TO DISK
                        filename = f"{target_name}_{timestamp_str}.jpg"
                        filepath = os.path.join(EVIDENCE_DIR, filename)
                        cv2.imwrite(filepath, frame)
                        print(f" [📸] SAVED EVIDENCE: {filename}")

                        # 4. SHOW ON SCREEN (Flash [REC])
                        cv2.circle(frame, (20, 60), 10, (0, 0, 255), -1) # Red Dot
                        cv2.putText(frame, "REC", (40, 65), cv2.FONT_HERSHEY_SIMPLEX, 
                                   0.5, (0, 0, 255), 1)
                        
                        cv2.imshow("TACTICAL FEED (Recording)", frame)
                        cv2.waitKey(1)

    except KeyboardInterrupt:
        print("\n [🛑] MISSION CONTROL OFFLINE.")
        consumer.close()
        cv2.destroyAllWindows()

if __name__ == "__main__":
    main()