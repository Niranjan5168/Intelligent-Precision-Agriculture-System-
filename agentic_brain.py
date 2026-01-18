import os
import json
import time
import glob
import requests
from crewai import Agent, Task, Crew, Process
from crewai.tools import tool

# ==========================================
#   CONFIGURATION
# ==========================================
# ⚠️ PASTE YOUR KEYS HERE
os.environ["GROQ_API_KEY"] = os.getenv("GROQ_API_KEY", "your_groq_api_key_here")
os.environ["OPENAI_API_KEY"] = "NA" # Prevents CrewAI from crashing if it looks for this
OPENWEATHER_API_KEY = "ec3a22920132cabb661e3cc45a0e4b24"

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPORTS_DIR = os.path.join(SCRIPT_DIR, "reports")

# ==========================================
#   1. DEFINE THE TOOLS
# ==========================================
class FieldTools:
    @tool("Fetch Soil Data")
    def get_soil_data(lat: float, lon: float):
        """Fetches sub-surface soil moisture and temperature from Open-Meteo Satellite data."""
        try:
            url = f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&current=soil_temperature_0cm,soil_moisture_0_to_1cm"
            r = requests.get(url, timeout=5).json()['current']
            return f"Soil Temp: {r['soil_temperature_0cm']}C, Moisture: {r['soil_moisture_0_to_1cm']} m3/m3"
        except Exception as e:
            return f"Soil Sensor Error: {e}"

    @tool("Fetch Atmospheric Data")
    def get_weather_data(lat: float, lon: float):
        """Fetches live humidity, pressure, and rain status from OpenWeatherMap."""
        try:
            url = f"https://api.openweathermap.org/data/2.5/weather?lat={lat}&lon={lon}&appid={OPENWEATHER_API_KEY}&units=metric"
            r = requests.get(url, timeout=5).json()
            if r.get('cod') != 200: return "Weather Sensor Offline"
            
            return (f"Temp: {r['main']['temp']}C, Humidity: {r['main']['humidity']}%, "
                    f"Condition: {r['weather'][0]['description']}, Wind: {r['wind']['speed']} m/s")
        except Exception as e:
            return f"Weather Sensor Error: {e}"

# ==========================================
#   2. DEFINE THE AGENT
# ==========================================
# We use the string format "groq/model-name" directly in the Agent.
# This bypasses the LangChain dependency conflict.
agronomist = Agent(
    role='Precision Agriculture Specialist',
    goal='Diagnose the root cause of weed infestations using sensor data',
    backstory="""You are an expert in soil chemistry and weed biology. 
    You do not guess; you use your tools to check soil moisture and weather. 
    You know that 'Nutsedge' loves wet soil, while 'Spurge' thrives in dry compaction.""",
    verbose=True,
    allow_delegation=False,
    llm="groq/llama-3.3-70b-versatile", # <--- FIXED HERE
    tools=[FieldTools.get_soil_data, FieldTools.get_weather_data]
)

# ==========================================
#   3. MAIN EXECUTION LOOP
# ==========================================
def run_crew():
    print(" [🧠] CREW AI AGENT ONLINE. WAITING FOR MISSIONS...")
    processed_files = set()

    while True:
        # Check for new report files
        files = glob.glob(os.path.join(REPORTS_DIR, "field_report_*.json"))
        if not files:
            time.sleep(2)
            continue
        
        latest_file = max(files, key=os.path.getctime)
        if latest_file in processed_files:
            time.sleep(1)
            continue

        # Read the file
        with open(latest_file, 'r') as f:
            data = json.load(f)

        location = data['location']
        weeds = data['weed_breakdown']
        city = location.get('city', 'Unknown Sector')
        lat = location['lat']
        lon = location['lon']

        print(f"\n [🚀] ACTIVATING AGENT FOR: {city}")

        # Define the Mission (Task)
        mission = Task(
            description=f"""
            We have detected the following weeds at GPS {lat}, {lon}: {json.dumps(weeds)}.
            
            1. Use your 'Fetch Soil Data' tool to check the ground conditions.
            2. Use your 'Fetch Atmospheric Data' tool to check the air conditions.
            3. Analyze why these specific weeds are growing here.
            4. Provide a tactical recommendation for the autonomous fleet.
            """,
            expected_output="A concise diagnosis of the field conditions and an action plan.",
            agent=agronomist
        )

        # Assemble the Crew
        crew = Crew(
            agents=[agronomist],
            tasks=[mission],
            process=Process.sequential,
            verbose=True
        )

        # KICKOFF
        result = crew.kickoff()

        print("\n" + "="*60)
        print("   🤖  CHIEF AGRONOMIST REPORT (CREW AI)")
        print("="*60)
        print(result)
        print("="*60 + "\n")

        processed_files.add(latest_file)

if __name__ == "__main__":
    run_crew()