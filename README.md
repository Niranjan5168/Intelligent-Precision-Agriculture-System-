# 🌱 Intelligent Precision Agriculture System (IPAS)

> **A Next-Generation AI-Driven Weed Detection & Management System**
>
> *Leveraging Edge Computing, Hybrid Cloud Kafka, and Agentic AI (CrewAI) for autonomous field diagnostics.*

---

## 📖 Table of Contents
1.  [Project Overview](#-project-overview)
2.  [System Architecture](#-system-architecture)
3.  [Directory Structure](#-directory-structure)
4.  [Component Deep Dive](#-component-deep-dive)
    *   [1. Mock Edge Device (`mock_rpi.py`)](#1-mock-edge-device-mock_rpipy)
    *   [2. The Bridge (`bridge_service.py`)](#2-the-bridge-bridge_servicepy)
    *   [3. Mission Control (`mission_control.py`)](#3-mission-control-mission_controlpy)
    *   [4. Agentic Brain (`agentic_brain.py`)](#4-agentic-brain-agentic_brainpy)
5.  [Data Specifications](#-data-specifications)
6.  [Installation & Setup](#-installation--setup)
7.  [Usage Guide](#-usage-guide)
8.  [Troubleshooting](#-troubleshooting)

---

## 🔭 Project Overview

The **Intelligent Precision Agriculture System (IPAS)** is a proof-of-concept architecture designed to simulate the future of autonomous farming. It solves the problem of efficient weed management by decoupling **detection** (which happens on the edge) from **diagnosis** (which happens in the data center/cloud).

**Key Features:**
*   **Real-time Telemetry**: Streams GPS-tagged weed detection events from the field.
*   **Hybrid Connectivity**: Bridges insecure/unstable edge networks (Cloud Kafka) to secure local operations (Local Docker Kafka).
*   **Visual Evidence**: Captures and archives evidence photos of detected weeds.
*   **Agentic Thinking**: Uses Large Language Models (LLMs) to act as an "Agronomist," analyzing multiple data points (soil, weather, weed type) to determine the *cause* of the infestation, not just the cure.

---

## 🏗 System Architecture

The system follows a linear **Producer-Consumer-Consumer** pipeline with a secure bridge in the middle.

```mermaid
graph TD
    subgraph "Field / Edge Layer"
        RPI[Mock Raspberry Pi] -->|SSL/TLS| CloudKafka[Aiven Cloud Kafka]
    end

    subgraph "Infrastructure Layer"
        CloudKafka -->|Consumer| Bridge[Bridge Service]
        Bridge -->|Producer| LocalKafka[Local Docker Kafka]
    end

    subgraph "Core Backend"
        LocalKafka -->|Topic: field_ops| MC[Mission Control]
        MC -->|Save| Evidence[Evidence Photos]
        MC -->|Batch JSON| Reports[Report Queue]
    end

    subgraph "AI Logic Layer"
        Reports -->|Watch| Brain[Agentic Brain]
        Brain -->|Tool Call| Weather[OpenWeatherMap API]
        Brain -->|Tool Call| Soil[Open-Meteo API]
        Brain -->|Inference| LLM[Groq Llama-3]
        LLM -->|Analysis| FinalReport[Action Plan]
    end
```

---

## 📂 Directory Structure

```text
.
├── agentic_brain.py       # Core AI logic using CrewAI and Groq
├── bridge_service.py      # Kafka Bridge (Cloud -> Local)
├── mission_control.py     # Backend service for data aggregation & storage
├── mock_rpi.py            # Simulator for field robots/drones
├── docker-compose.yml     # Local Kafka infrastructure definition
├── certs/                 # [PROTECTED] SSL Certificates for Aiven Cloud
├── evidence_photos/       # [GENERATED] Saved images of weeds
├── reports/               # [GENERATED] JSON batches for the AI Brain
├── requirements.txt       # (Implicit) Python dependencies
└── README.md              # This documentation
```

---

## 🔬 Component Deep Dive

### 1. Mock Edge Device (`mock_rpi.py`)
**Role**: Simulates a physical rover or drone traversing a field.
*   **Functionality**:
    *   Generates synthetic weed detection events (e.g., "Nutsedge", "Spurge").
    *   Encodes dummy image data into Base64 strings.
    *   Simulates realistic GPS movement (defaulting to simulated Bengaluru).
    *   Pushes data to the **Aiven Cloud Kafka** instance explicitly.
*   **Key Tech**: `confluent-kafka`, `requests` (for IP geolocation).

### 2. The Bridge (`bridge_service.py`)
**Role**: Security boundary and protocol translator.
*   **Functionality**:
    *   Connects to the public internet (Aiven Cloud) using SSL certificates.
    *   Connects to the private internal network (Local Docker Kafka).
    *   **Pass-through**: Moves messages byte-for-byte from Cloud to Local without modifying them, ensuring the internal system is never directly exposed to the internet.
*   **Key Tech**: Dual Kafka Consumers/Producers.

### 3. Mission Control (`mission_control.py`)
**Role**: The Operational Headquarters.
*   **Functionality**:
    *   Listens to the secure local Kafka stream.
    *   **Image Processing**: Decodes Base64 payloads and saves `result.jpg` files to `evidence_photos/`.
    *   **Aggregation**: Batches continuous streams of events into "Field Reports" (size: 3 events).
    *   Writes these reports to disk as JSON files for asynchronous processing by the AI.
*   **Key Tech**: `OpenCV` (for image reconstruction), `json`.

### 4. Agentic Brain (`agentic_brain.py`)
**Role**: The Intelligent Consultant.
*   **Functionality**:
    *   Observes the `reports/` directory for new files.
    *   **CrewAI Framework**: orchestrates a "Precision Agriculture Specialist" agent.
    *   **Tools**:
        *   `FieldTools.get_soil_data()`: Fetches soil temp/moisture via Open-Meteo.
        *   `FieldTools.get_weather_data()`: Fetches wind/rain data via OpenWeatherMap.
    *   **Reasoning**: The AI doesn't just treat the weed; it asks *why* the weed is there (e.g., "Nutsedge indicates waterlogging").
*   **Key Tech**: `CrewAI`, `Groq API` (Llama-3-70b), `LangChain` connections.

---

## 📊 Data Specifications

### Kafka Event Payload (Topic: `field_ops`)
Every message traveling through the pipeline adheres to this schema:

```json
{
  "timestamp": 1705592831.55,
  "event": "ELIMINATION",
  "location": {
    "lat": 12.9716,
    "lon": 77.5946,
    "city": "Bengaluru"
  },
  "data": {
    "target": "Nutsedge",
    "chemical_ml": 10.0
  },
  "image": "<base64_encoded_string>"
}
```

### Field Report File (`reports/field_report_*.json`)
The aggregated file consumed by the AI brain:

```json
{
  "location": { "lat": ..., "lon": ... },
  "weed_breakdown": ["Nutsedge", "SpottedSpurge", "Nutsedge"],
  "timestamp": "2026-01-18 20:30:00"
}
```

---

## ⚙️ Installation & Setup

### Prerequisites
*   **Python 3.10+**
*   **Docker Desktop** (for running local Kafka)
*   **Aiven Account** (for Cloud Kafka)
*   **API Keys**:
    *   Groq (`gsk_...`)
    *   OpenWeatherMap

### 1. Environment Configuration
Create a `.env` file (or set system variables) for security. *Note: Current code has some keys hardcoded for the demo. Ensure these are rotated before production.*

### 2. Install Dependencies
```bash
pip install crewai confluent-kafka requests opencv-python numpy
```

### 3. Start Infrastructure
Launch the local Redpanda/Kafka instance:
```bash
docker-compose up -d
```

---

## 🚀 Usage Guide

The system requires running four separate terminal processes to simulate the full distributed architecture.

**Terminal 1: The Bridge** (Connects Cloud to Local)
```bash
python bridge_service.py
```

**Terminal 2: Mission Control** (Backend Processor)
```bash
python mission_control.py
```

**Terminal 3: The Brain** (AI Analyst)
```bash
python agentic_brain.py
# You will see the CrewAI agent "Thinking" and printing detailed reports here.
```

**Terminal 4: The Edge Simulation** (Data Generator)
```bash
python mock_rpi.py
# You will see "[📍] GPS LOCKED" and "[🚜] SENDING..." messages.
```

---

## 🔧 Troubleshooting

| Error | Cause | Solution |
| :--- | :--- | :--- |
| `KafkaError: Connection refused` | Docker container not running | Run `docker-compose up -d` |
| `SSL Handshake Failed` | Aiven certs missing | Ensure `certs/` folder has `service.cert` and `service.key` |
| `ModuleNotFoundError` | Missing libraries | Run `pip install -r requirements.txt` (or install manually) |
| `Groq API Error` | Invalid/Missing Key | Update `agentic_brain.py` line 13 with a valid key |

---
*Created by [Your Name] - 2026*
