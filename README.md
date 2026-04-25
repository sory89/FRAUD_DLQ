# 🚀 Real-Time Fraud Detection Pipeline (Kafka + FastAPI + PostgreSQL)

> A real-time fraud detection system using Kafka, with DLQ handling, replay capabilities, and a monitoring-ready architecture.

---

## 🧠 Overview

This project simulates a **real-time payment processing system** that detects fraudulent transactions using rule-based logic.

It demonstrates:

- Event-driven architecture with Kafka
- Fraud detection in streaming pipelines
- DLQ (Dead Letter Queue) pattern
- Error handling and replay mechanisms
- Full-stack Data Platform (backend + UI)

---

## 🏗️ Architecture

<img width="242" height="211" alt="image" src="https://github.com/user-attachments/assets/dd12ec27-c35d-47d1-9f1f-b235c82b7200" />

---

## ⚙️ Tech Stack

- 🐍 Python 3.11
- 📨 Apache Kafka
- ⚡ FastAPI
- 🐘 PostgreSQL
- 🎨 Jinja2 (UI)
- 🐳 Docker / Docker Compose
- 📊 Prometheus (optional)

---

## ✨ Features

- ✅ Real-time transaction ingestion
- ✅ Fraud detection engine (rule-based)
- ✅ Kafka topics routing (valid / fraud / DLQ)
- ✅ DLQ handling and replay
- ✅ PostgreSQL storage
- ✅ Web UI for inspection and control
- ✅ REST API
- ✅ Metrics-ready architecture

---

## 📦 Installation

```bash
git clone https://github.com/your-repo/fraud-detection-kafka.git
cd fraud-detection-kafka
docker compose up -d
http://localhost:8000
```
<img width="940" height="475" alt="image" src="https://github.com/user-attachments/assets/597036b0-28f4-4728-bad7-e796088fb977" />
