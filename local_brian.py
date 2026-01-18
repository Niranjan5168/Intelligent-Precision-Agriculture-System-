import json
import os
import requests
import time
from confluent_kafka import Consumer
from groq import Groq

# ==========================================
#   CONFIGURATION
# ==========================================
# ⚠️ PASTE YOUR GROQ API KEY HERE
os.environ["GROQ_API_KEY"] = "gsk_YOUR_REAL_GROQ_KEY_HERE"

# Connects to LOCALHOST (No SSL needed)
LOCAL_KAFKA_CONF = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'ai_brain_v1',
    'auto.offset.reset': 'latest'
}

BATCH_SIZE = 3  # Analyze after every 3 detected weeds
client = Groq(api_key=os.environ.get("GROQ_API_KEY"))

# ==========================================
#   TOOLS
# ==========================================
def get_env_context(lat, lon):
    """Fetches real-time Soil & Weather data from Open-Meteo (Free)"""
    try:
        url = f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&current=temperature_2m,rain,soil_temperature_0cm,soil_moisture_0_to_1cm"
        r = requests.get(url, timeout=3).json()['current']
        return {
            "air_temp": f"{r['temperature_2m']}°C",
            "soil_temp": f"{r['soil_temperature_0cm']}°C",
            "soil_moisture": f"{r['soil_moisture_0_to_1cm']} m³/m³",
            "condition": "Raining" if r['rain'] > 0 else "Dry"
        }
    except:
        return {"error": "Sensor Data Unavailable"}

def ask_groq_analyst(weeds, location):
    context = get_env_context(location['lat'], location['lon'])
    
    prompt = f"""
    SITREP:
    Location: {location.get('city', 'Unknown')} ({location['lat']}, {location['lon']})
    Environmental Data: {json.dumps(context)}
    Detected Weed Cluster: {json.dumps(weeds)}

    MISSION:
    1. Analyze the biological link between these weeds and the specific soil moisture/temp detected.
    2. Issue a tactical recommendation for the farmer.
    3. Output strictly in JSON format: {{ "diagnosis": "...", "action": "..." }}
    """
    
    try:
        completion = client.chat.completions.create(
            messages=[{"role": "user", "content": prompt}],
            model="llama3-8b-8192",
            response_format={"type": "json_object"}
        )
        return json.loads(completion.choices[0].message.content)
    except Exception as e:
        return {"diagnosis": f"AI Error: {e}", "action": "Manual Check"}

# ==========================================
#   MAIN LOOP
# ==========================================
def main():
    consumer = Consumer(LOCAL_KAFKA_CONF)
    consumer.subscribe(['field_ops'])

    print("==========================================")
    print("   🧠  LOCAL CORTEX (AI BRAIN) ONLINE    ")
    print("   📡  Source: localhost:9092            ")
    print("==========================================")

    batch_weeds = []
    last_location = {"lat": 12.9716, "lon": 77.5946, "city": "Bengaluru"}

    try:
        while True:
            msg = consumer.poll(1.0)
            
            if msg is not None and not msg.error():
                # Read from Local Kafka
                packet = json.loads(msg.value().decode('utf-8'))
                
                if packet['event'] == 'ELIMINATION':
                    target = packet['data']['target']
                    print(f" [📥] Ingested: {target}")
                    
                    batch_weeds.append(target)
                    if 'location' in packet:
                        last_location = packet['location']

            # Trigger AI Analysis
            if len(batch_weeds) >= BATCH_SIZE:
                print("\n [⚡] BATCH FULL. TRIGGERING NEURAL ANALYSIS...")
                
                analysis = ask_groq_analyst(batch_weeds, last_location)
                
                print("-" * 50)
                print(f" 📍 LOCATION:  {last_location.get('city')}")
                print(f" 🌱 SOIL CTX:  {analysis.get('diagnosis')}")
                print(f" 🛡️  ACTION:    {analysis.get('action')}")
                print("-" * 50 + "\n")
                
                batch_weeds = [] # Reset

    except KeyboardInterrupt:
        print("Brain Shutdown.")
        consumer.close()

if __name__ == "__main__":
    main()