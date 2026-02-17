# 🔴 Jio Streaming Data Quality Validator

**Reliance Jio Platforms Limited**  
Version 1.0.0 | Java 17 + Spring Boot 3.2 + Apache Kafka

---

## 📌 What Does This Application Do?

This application connects to Apache Kafka and monitors streaming events in real-time:

| Feature | Description |
|---|---|
| ✅ **Validates Events** | Every Kafka message is checked against a strict JSON Schema |
| ❌ **Detects Issues** | Missing fields, wrong data types, invalid enum values |
| 📬 **Tracks Bad Data** | Invalid events go to a Dead Letter Queue (DLQ) for review |
| 📊 **Metrics Dashboard** | Real-time stats via REST API and Prometheus |
| 🐳 **Docker Ready** | Full stack runs with one command |
| ☸️ **Kubernetes Ready** | Production deployment configs included |

---

## 🏗️ How It Works (Architecture)

```
                    ┌─────────────────────────────────────┐
                    │     Jio Streaming Validator App      │
                    │                                     │
Kafka Topic         │  ┌──────────┐    ┌──────────────┐  │   Output Topics
──────────────      │  │ Consumer │───▶│  Validator   │  │   ─────────────
jio.stream.events──▶│  └──────────┘    └──────┬───────┘  │
                    │                         │          │──▶ jio.stream.events.valid
                    │                   ┌─────▼──────┐   │──▶ jio.stream.events.dlq
                    │                   │JSON Schema │   │
                    │                   │Validation  │   │   REST API
                    │                   └────────────┘   │   ─────────
                    │  ┌──────────────────────────────┐  │──▶ GET /api/v1/health
                    │  │      MetricsService           │  │──▶ GET /api/v1/metrics
                    │  │  Total | Valid | Invalid | %  │  │──▶ POST /api/v1/validate
                    │  └──────────────────────────────┘  │
                    └─────────────────────────────────────┘
```

### Kafka Topics:
| Topic | Purpose |
|---|---|
| `jio.stream.events` | Raw incoming events (you produce to this) |
| `jio.stream.events.valid` | Events that passed validation |
| `jio.stream.events.dlq` | Bad events (Dead Letter Queue) |
| `jio.stream.metrics` | Metrics and alerts |

---

## ✅ Prerequisites — Install These First

| Tool | Version Needed | Download Link |
|---|---|---|
| **Java JDK** | 17 or higher | https://adoptium.net |
| **Apache Maven** | 3.8 or higher | https://maven.apache.org/download.cgi |
| **Docker Desktop** | Latest | https://www.docker.com/products/docker-desktop |
| **Git** | Any version | https://git-scm.com |

### How to verify your installation:
```bash
java -version      # Should show: openjdk 17.x.x
mvn -version       # Should show: Apache Maven 3.x.x
docker --version   # Should show: Docker version xx.x.x
```

---

## 🚀 Option 1: Run with Docker Compose (RECOMMENDED for beginners)

This is the easiest way — everything starts automatically.

### Step 1 — Download / unzip the project

If you downloaded a ZIP file, unzip it first:
```bash
unzip jio-streaming-validator.zip
cd jio-streaming-validator
```

### Step 2 — Start everything with one command

```bash
docker-compose up --build
```

**What this does:**
- Downloads Kafka, Zookeeper, and Kafka UI images (first time takes 2-5 minutes)
- Builds your Java application
- Starts all 4 services

**Wait for this log message:**
```
jio-streaming-validator | Jio Streaming Data Quality Validator — STARTED
```

### Step 3 — Verify it's working

Open your browser and visit these URLs:

| URL | What You'll See |
|---|---|
| http://localhost:8080/api/v1/health | `{"status":"UP","service":"Jio Streaming..."}` |
| http://localhost:8080/api/v1/metrics | Validation statistics |
| http://localhost:8090 | Kafka UI dashboard (view topics and messages) |
| http://localhost:8080/actuator/prometheus | Raw Prometheus metrics |

### Step 4 — Stop everything

```bash
# Stop (keeps data):
Ctrl + C

# Stop and remove containers:
docker-compose down
```

---

## 🧪 Test the Validator — Send Events via curl

Open a **new terminal window** while the app is running.

### Test 1: Send a VALID event ✅

```bash
curl -X POST http://localhost:8080/api/v1/validate \
  -H "Content-Type: application/json" \
  -d '{
    "eventId": "evt-001",
    "userId": "jio-user-12345",
    "eventType": "PLAY",
    "contentId": "content-RRR-2022",
    "contentTitle": "RRR - Rise Roar Revolt",
    "platform": "JIOCINEMA",
    "deviceType": "MOBILE",
    "timestamp": 1700000000000,
    "quality": "1080p",
    "bitrate": 5000,
    "playbackPosition": 0,
    "sessionId": "sess-abc-001",
    "region": "Maharashtra"
  }'
```

**Expected response (HTTP 200):**
```json
{
  "status": "VALID",
  "isValid": true,
  "violations": [],
  "violationCount": 0,
  "processingTimeMs": 3
}
```

---

### Test 2: Send an INVALID event (missing required fields) ❌

```bash
curl -X POST http://localhost:8080/api/v1/validate \
  -H "Content-Type: application/json" \
  -d '{
    "eventType": "PLAY",
    "contentId": "content-001"
  }'
```

**Expected response (HTTP 400):**
```json
{
  "status": "INVALID",
  "isValid": false,
  "violations": [
    "$.eventId: is missing but it is required",
    "$.userId: is missing but it is required",
    "$.platform: is missing but it is required",
    "$.timestamp: is missing but it is required",
    "$.sessionId: is missing but it is required"
  ],
  "violationCount": 5
}
```

---

### Test 3: Send NOT JSON (parse error) ❌

```bash
curl -X POST http://localhost:8080/api/v1/validate \
  -H "Content-Type: application/json" \
  -d 'this is not json'
```

**Expected response:** `{"status": "PARSE_ERROR", "isValid": false ...}`

---

### Test 4: Check metrics

```bash
curl http://localhost:8080/api/v1/metrics
```

**Expected response:**
```json
{
  "totalProcessed": 3,
  "validEvents": 1,
  "invalidEvents": 1,
  "parseErrors": 1,
  "validRatePercent": "33.33"
}
```

---

## 💻 Option 2: Run Locally (Without Docker for the App)

Use this if you want to develop and test quickly without rebuilding Docker images.

### Step 1 — Start only Kafka with Docker

```bash
docker-compose up zookeeper kafka kafka-ui -d
```

Wait 20 seconds for Kafka to be ready.

### Step 2 — Build the project

```bash
mvn clean package -DskipTests
```

You'll see: `BUILD SUCCESS`

### Step 3 — Run the app

```bash
java -jar target/streaming-validator-1.0.0.jar
```

The app starts on http://localhost:8080

---

## 🧪 Run Unit Tests

```bash
mvn test
```

Expected output:
```
Tests run: 8, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

---

## 🚀 Send Events to Kafka Directly

To test the Kafka consumer (not just the REST API), you can produce events:

### Using Kafka UI (easiest):
1. Open http://localhost:8090
2. Click **Topics** → **jio.stream.events**
3. Click **Produce Message**
4. Paste a valid JSON event in the **Value** field
5. Click **Produce**
6. Watch the app logs — you'll see validation happening!

### Using kafka-console-producer:
```bash
docker exec -it jio-kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic jio.stream.events
```
Then type/paste a JSON event and press Enter.

---

## ☸️ Option 3: Deploy to Kubernetes

### Step 1 — Build Docker image

```bash
docker build -f docker/Dockerfile -t jio/streaming-validator:1.0.0 .
```

### Step 2 — Create namespace

```bash
kubectl apply -f k8s/deployment.yaml
```

### Step 3 — Create Kafka secret

```bash
kubectl create secret generic jio-kafka-secret \
  --from-literal=bootstrap-servers=YOUR_KAFKA_HOST:9092 \
  -n jio-streaming
```

### Step 4 — Deploy Kafka (for local testing only)

```bash
kubectl apply -f k8s/kafka-deployment.yaml
```

### Step 5 — Apply all configs

```bash
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/service.yaml
```

### Step 6 — Check everything is running

```bash
# See all pods
kubectl get pods -n jio-streaming

# See services (to get external IP/port)
kubectl get services -n jio-streaming

# View live app logs
kubectl logs -f deployment/jio-streaming-validator -n jio-streaming

# Scale up (more replicas)
kubectl scale deployment jio-streaming-validator --replicas=5 -n jio-streaming
```

---

## 📁 Project Structure Explained

```
jio-streaming-validator/
│
├── src/main/java/com/jio/streamingvalidator/
│   │
│   ├── JioStreamingValidatorApplication.java   ← App entry point (main method)
│   │
│   ├── config/
│   │   └── KafkaConfig.java                    ← Kafka topics, consumer, producer setup
│   │
│   ├── consumer/
│   │   └── StreamEventConsumer.java            ← Listens to Kafka, receives messages
│   │
│   ├── producer/
│   │   └── DeadLetterProducer.java             ← Sends bad events to DLQ topic
│   │
│   ├── validator/
│   │   └── JsonSchemaValidator.java            ← JSON Schema validation logic
│   │
│   ├── model/
│   │   ├── StreamEvent.java                    ← Data class for streaming events
│   │   └── ValidationResult.java              ← Data class for validation outcome
│   │
│   ├── service/
│   │   ├── ValidationService.java             ← Core business logic
│   │   └── MetricsService.java                ← Tracking stats and counters
│   │
│   ├── exception/
│   │   └── SchemaValidationException.java     ← Custom exception class
│   │
│   └── controller/
│       └── ValidationController.java          ← REST API endpoints
│
├── src/main/resources/
│   ├── application.yml                        ← App configuration
│   └── schemas/
│       └── stream-event-schema.json           ← JSON Schema rules
│
├── src/test/
│   └── ValidationServiceTest.java             ← Unit tests (8 test cases)
│
├── docker/
│   └── Dockerfile                             ← How to build the Docker image
│
├── k8s/
│   ├── configmap.yaml                         ← K8s configuration
│   ├── deployment.yaml                        ← K8s pod deployment (3 replicas)
│   ├── service.yaml                           ← K8s networking
│   └── kafka-deployment.yaml                  ← K8s Kafka (dev only)
│
├── docker-compose.yml                         ← Start full stack locally
└── pom.xml                                    ← Maven dependencies
```

---

## 🔧 Configuration Reference

Edit `src/main/resources/application.yml` or set as environment variables:

| Setting | Environment Variable | Default | Description |
|---|---|---|---|
| Kafka server | `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Where Kafka is running |
| App port | `SERVER_PORT` | `8080` | HTTP port for REST API |
| Log level | `LOGGING_LEVEL_COM_JIO` | `INFO` | Application log verbosity |

---

## 📋 REST API Reference

| Method | URL | Description | Example Response |
|---|---|---|---|
| `GET` | `/api/v1/health` | App health check | `{"status":"UP"}` |
| `GET` | `/api/v1/metrics` | Validation statistics | `{"totalProcessed":100}` |
| `POST` | `/api/v1/validate` | Manually validate a JSON event | `{"status":"VALID"}` |
| `GET` | `/actuator/health` | Spring Boot health | `{"status":"UP"}` |
| `GET` | `/actuator/prometheus` | Prometheus metrics | Raw metrics text |

---

## 📊 Valid Event Schema (What Events Must Look Like)

| Field | Type | Required | Valid Values |
|---|---|---|---|
| `eventId` | string | ✅ Yes | Any non-empty string |
| `userId` | string | ✅ Yes | Any non-empty string |
| `eventType` | string | ✅ Yes | `PLAY`, `PAUSE`, `STOP`, `BUFFER`, `SEEK`, `ERROR`, `QUALITY_CHANGE`, `HEARTBEAT` |
| `contentId` | string | ✅ Yes | Any non-empty string |
| `platform` | string | ✅ Yes | `JIOCINEMA`, `JIOTV`, `JIOFIBER`, `JIOPHONE`, `JIOBOOKS`, `WEB` |
| `timestamp` | integer | ✅ Yes | Unix ms timestamp (e.g. 1700000000000) |
| `sessionId` | string | ✅ Yes | Any non-empty string |
| `contentTitle` | string | No | Any string |
| `deviceType` | string | No | `MOBILE`, `TV`, `DESKTOP`, `TABLET`, `STB` |
| `quality` | string | No | `144p`, `240p`, `360p`, `480p`, `720p`, `1080p`, `4K`, `AUTO` |
| `bitrate` | integer | No | 0 to 100000 (kbps) |
| `playbackPosition` | integer | No | 0 or higher (seconds) |
| `region` | string | No | e.g. `Maharashtra`, `Delhi` |

---

## 🐛 Troubleshooting Guide

### Problem: `docker-compose up` fails

**Solution:** Make sure Docker Desktop is running. Look for the Docker whale icon in your system tray.

---

### Problem: App shows "Connection refused" for Kafka

**Solution:** Wait 30 more seconds — Kafka takes time to start. Check Kafka is up:
```bash
docker-compose ps
```
All services should show `Up`.

---

### Problem: Port 8080 already in use

**Solution:** Change the port in `application.yml`:
```yaml
server:
  port: 8081
```
Or find and stop what's using 8080:
```bash
# Windows:
netstat -ano | findstr :8080

# Mac/Linux:
lsof -i :8080
```

---

### Problem: Maven build fails

**Solution:** Make sure you have Java 17:
```bash
java -version
```
If wrong version, download from https://adoptium.net

---

### Problem: Tests fail

**Solution:** Tests need the schema file. Make sure `src/main/resources/schemas/stream-event-schema.json` exists.

---

## 📞 Support & Contact

**Reliance Jio Platforms Limited**  
Internal Platform Engineering Team

For bugs and feature requests, raise a ticket in your internal project tracker.

---

## 📄 License

Internal use only — Reliance Jio Platforms Limited © 2024

---

*Built for Jio's 450M+ subscriber streaming infrastructure*  
*Powered by: Java 17 · Spring Boot 3.2 · Apache Kafka · Docker · Kubernetes*
