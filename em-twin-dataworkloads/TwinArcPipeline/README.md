# TwinArcPipeline Data Processing Workflow

This project implements an End-to-End (E2E) data processing pipeline for Turbine data Analysis. The pipeline consists of 5 main Flink jobs that handle data ingestion, storage, and routing to ML models.

## Technologies Used
*   **Apache Flink**: A powerful stream-processing framework for real-time and batch data processing.
*   **MQTT**: A lightweight messaging protocol designed for low-bandwidth, high-latency sensor networks.
*   **Apache Kafka**: A distributed event streaming platform for high-throughput data pipelines and integration.
*   **InfluxDB**: A high-performance time-series database optimized for storing and querying sensor metrics.
*   **MinIO**: A high-performance, S3-compatible object storage solution for data archiving and model exchange.
*   **Java**: The primary programming language used for developing the Flink jobs and pipeline logic.
*   **Maven**: The build automation tool used for dependency management and project compilation.

## E2E Workflow Overview

The pipeline follows this data flow:

1.  **Ingestion**: MQTT Sensor Data → Kafka and InfluxDB(raw data storage)
2.  **Storage**: Kafka → InfluxDB
3.  **Forecasting**: InfluxDB Polling → MinIO (for Forecast Model)
4.  **Causal Analysis**: InfluxDB Polling → MinIO (for Causal Model)
5.  **Rules Engine**: Kafka (Raw Data) → ML Model API

---

## Detailed Job Descriptions

### 1. MqttToKafka (Ingestion)
**Role:** Ingests raw sensor data from MQTT brokers and pushes it to a Kafka topic. It also handles broadcasting configuration updates.

*   **Source:** MQTT Topic (e.g., `/6824974f0f4d2a418ff2c6a441/assetid/*`)
*   **Sinks:** 
    *   Kafka Topic (e.g., `assetid_raw_input`)
    *   InfluxDB (Raw Data Storage)
*   **Broadcast Stream:** Listens for dynamic configuration updates (e.g., partitioning, active sensors).
*   **Class:** `com.eminds.MqttToKafkaConnectors`
*   **Configuration File:** `config/assetid-pipeline-config-raw.properties`

**Key Configuration Parameters:**
*   `mqtt.url`: MQTT Broker URL
*   `mqtt.topic`: Source MQTT topic
*   `kafka.url`: Kafka Bootstrap Servers
*   `kafka.topic`: Output Kafka topic
*   `asset.id`: Asset identifier (e.g., `assetid`)
*   `influxdb.url`: InfluxDB connection URL
*   `influxdb.bucket`: Target Bucket
*   `influxdb.measurement`: Measurement name
*   `influxdb.token`: Hashed InfluxDB Key (Token)
*   `client.id`: Unique client identifier

**Job Behavior & Data Handling:**
*   **Real-time Streaming**: This job operates in near real-time. As soon as a message arrives on the MQTT topic, it is ingests and pushes the raw data to Kafka and InfluxDB without complex processing or validation.
*   **Connection Management**: The job maintains a persistent connection to the MQTT broker and automatically attempts to reconnect (with exponential backoff) if the connection is lost.
*   **Deduplication**: It implements a source-level deduplication cache to prevent processing the same message twice within a 10-minute window (`DEDUP_CACHE_TTL_MS`).
*   **Resolved Issue (Connection Instability)**: Addressed MQTT connection drops caused by duplicate/default client IDs. The job now enforces a unique `client.id` (configured via properties), ensuring each asset pipeline maintains a stable, isolated connection to the broker.

**Sample Logs:**
```text
[INFO] === MQTT CONNECTED ===
[INFO] Broker: tcp://mqtt-service.local:1883, Topic: /assetid/*, QoS: 1
[INFO] Client ID: flink-mqtt-producer-assetid, Persistent: true
[INFO] === CHECKPOINT 1 SAVED === Messages: 1542, LastId: 1542
[INFO] Processed message 1543 (buffer: 0, cache: 1543)
```

### 2. KafkaToInfluxDB (Storage)
**Role:** Consumes raw sensor data from Kafka and persists it into InfluxDB for historical analysis and model polling.

*   **Source:** Kafka Topic (`assetid_raw_input`)
*   **Sink:** InfluxDB Bucket (e.g., `Forecast_Casual`)
*   **Broadcast Stream:** Listens for dynamic mapping updates (e.g., changing which JSON fields map to which columns).
*   **Class:** `com.eminds.KafkaToInfluxDBBroadcast`
*   **Configuration File:** `config/assetid-subassetid-pipeline-config-kafka-to-influx.properties` (e.g., `assetid-blade-pipeline-config-kafka-to-influx.properties`)

**Key Configuration Parameters:**
*   `kafka.input.topic`: Input Kafka topic (same as MqttToKafka output)
*   `influxdb.url`: InfluxDB URL
*   `influxdb.bucket`: Target Bucket (e.g., `Forecast_Casual`)
*   `influxdb.measurement`: Measurement name
*   `sensor.columns`: List of sensor fields to map

**Job Behavior & Data Handling:**
*   **Streaming Ingestion**: Consumes messages from Kafka as they arrive.
*   **Dynamic Data Mapping**: Uses configuration to map JSON fields from the Kafka message to InfluxDB columns (tags and fields).
*   **Output Trigger**: Writes are performed immediately (or in small Flink batches) to InfluxDB.

**Sample Logs:**
```text
[INFO] Starting Kafka to InfluxDB Sink
[INFO] Connected to InfluxDB: http://10.0.0.142:8086 (Bucket: Forecast_Casual)
[INFO] Processing record for asset: assetid, sensor: wrot_avg_TmpCpt_Bl1
[INFO] Successfully wrote batch of 50 records to InfluxDB
```

### 3. InfluxdbPollingJob (Forecast Model)
**Role:** Polls historical data from InfluxDB based on a configured interval and range, then uploads it to MinIO for the Forecasting Model to consume.

*   **Source:** InfluxDB Bucket (`Forecast_Casual`)
*   **Sink:** MinIO Bucket (`ml-windmill`)
*   **Broadcast Stream:** Listens for dynamic configuration updates (e.g., poll interval, data range).
*   **Class:** `com.eminds.InfluxDBPollingJob`
*   **Configuration File:** `config/assetid-subassetid-pipeline-config-forecasting.properties` (e.g., `assetid-blade-pipeline-config-forecasting.properties`)

**Key Configuration Parameters:**
*   `influx.bucket`: Source InfluxDB Bucket
*   `poll.interval.minutes`: How often to poll (Default: **15 minutes**)
*   `data.range.days`: Number of days of history to fetch (Default: **8 days**)
*   `minio.bucket`: MinIO Output Bucket
*   `minio.base.path`: MinIO Output Path (e.g., `event-data/blade-forecasting-data`)

**Job Behavior & Data Handling:**
*   **Windowing Strategy**: **Time-based Sliding Window**.
    *   **Window Size**: 8 Days (Config: `data.range.days`).
    *   **Slide Interval**: 15 Minutes (Config: `poll.interval.minutes`).
    *   **How it works**: Every 15 minutes, the job queries the *exact* last 8 days of data relative to the current time. This creates a moving window of history that shifts forward by 15 minutes in each execution.
*   **Range Validations & "Not Satisfied" State**:
    *   The job checks if the fetched data spans the full 8 days.
    *   **If Range NOT Satisfied**: Use case: A new deployment or data gap.
        *   **Action**: The job will **SKIP** the MinIO upload.
        *   **Log**: It prints a warning: `Data range NOT satisfied... waiting for 8 days of history`.
        *   **Retry**: It effectively waits for the next poll interval (15 mins) and checks again. It will continue this loop until the dataset grows large enough to cover 8 days.
*   **Data Interval**: The job expects 1 event every 5 minutes.

**Sample Logs:**
```text
[INFO] Poll #1 started
[INFO]    Configuration: Poll interval: 15 minutes, Data range: 8 days
[WARN] Data range NOT satisfied. Range found: [2023-10-25T10:00:00Z to 2023-10-26T10:00:00Z] (approx 1 days).
[WARN] Poll #1 skipped - Waiting for 8 days of history
... (after 7 days) ...
[INFO] Data range satisfied. Range found: [2023-10-25T10:00:00Z to 2023-11-02T10:00:00Z] (approx 8 days).
[INFO] Generated CSV with 2304 rows.
```

### 4. InfluxdbPollingCasualJob (Causal Model)
**Role:** Similar to the Forecast job, this polls InfluxDB for data required by the Causal Analysis model and uploads it to MinIO. It uses the same InfluxDB output bucket from Step 2 as its source.

*   **Source:** InfluxDB Bucket (`Forecast_Casual`)
*   **Sink:** MinIO Bucket (`ml-windmill`)
*   **Broadcast Stream:** Listens for dynamic configuration updates (e.g., threshold, slide step).
*   **Class:** `com.eminds.InfluxDBPollingCasualJob`
*   **Configuration File:** `config/assetid-subassetid-pipeline-config-casual.properties` (e.g., `assetid-blade-pipeline-config-casual.properties`)

**Key Configuration Parameters:**
*   `influx.bucket`: Source InfluxDB Bucket
*   `minio.base.path`: MinIO Output Path (e.g., `event-data/blade-casual-data`)
*   `slide.step`: Sliding window step
*   `record.threshold`: Threshold for processing (e.g., **20000 records**)

**Job Behavior & Data Handling:**
*   **Windowing Strategy**: **Count-based Sliding Window**.
    *   **Window Size**: 20,000 Records (Config: `record.threshold`).
    *   **Slide Step**: 1 Record (Config: `slide.step`).
    *   **How it works**: The job buffers incoming events in memory/state until the count reaches 20,000. Once full, it slides by removing the oldest N records (`slide.step`) and adding N new ones, emitting a new window each time the count is satisfied.
*   **"Not Satisfied" / Accumulation Phase**:
    *   **If Threshold NOT Met**: The job stays in a "Buffering" state. It will **not** produce any output files.
    *   **Log**: `Buffered X records. Waiting for window size 20000.`
*   **Time to First Output (Calculation)**:
    *   **Given**: 1 event every 5 minutes.
    *   **Target**: 20,000 events.
    *   **Math**: `20,000 records * 5 minutes = 100,000 minutes`.
    *   `100,000 / 60 = 1,666.67 hours`.
    *   `1,666.67 / 24 ≈ 69.44 days`.
    *   **Conclusion**: It will take approximately **69.5 days** of continuous data ingestion before this job triggers its *first* output.
*   **Steady State Behavior (Post-Threshold)**:
    *   Once the buffer fills (reaches 20,000), the job enters "Steady State".
    *   Since `slide.step` is configured to **1**, **EVERY new record** received (every 5 minutes) will trigger a new output file.
    *   **Logic**:
        1. New record arrives -> Buffer size becomes 20,001.
        2. Job emits window of oldest 20,000 records.
        3. Job removes oldest 1 record (`slide.step`).
        4. Buffer size returns to 20,000 (waiting for next).
    *   **Result**: You will get a new CSV file in MinIO every 5 minutes (matching the input frequency).

**Sample Logs:**
```text
[INFO] Starting continuous polling...
[INFO] Buffered 100 records. Waiting for window size 20000.
... (after ~69 days) ...
[INFO] Window full (20000 records). Emitting window.
[INFO] Slid window by 1. Remaining buffer size: 19999
```

### 5. MLModelRoutingJob (Rules Engine)
**Role:** Consumes the same raw MQTT data from Kafka (MqttToKafka Output) and applies routing rules to send data to various ML Model HTTP Endpoints.

*   **Source:** Kafka Topic (`assetid_raw_input`)
*   **Sink:** HTTP/REST (ML Model Endpoints)
*   **Broadcast Stream:** Listens for dynamic rule updates from a separate "Config Topic".
*   **Class:** `com.eminds.MLModelRoutingJob`
*   **Configuration File:** `config/assetid-pipeline-config-rules.properties`

**Key Configuration Parameters:**
*   `kafka.topic.sensor`: Input Kafka topic (same as MqttToKafka output)
*   `model.config.path`: Path to JSON file defining model endpoints (e.g., `initial-model-configs-80.json`)
*   `kafka.topic.config`: Topic for dynamic model config updates

**Job Behavior & Data Handling:**
*   **Real-time Routing**: Listens to the Kafka stream.
*   **Dynamic Rules**: Uses a Broadcast Pattern. It consumes a separate "Config Topic" where routing rules (JSON) can be updated at runtime.
*   **Parallel Execution**:
    *   The `ProcessFunction` evaluates rules for incoming data. If a set of sensor readings satisfies requirements for multiple models (e.g., Blade, Gearbox, Generator, and Nacelle), it generates multiple distinct HTTP requests.
    *   **Sink Parallelism**: The Sink operator is configured with **Parallelism: 4**. This allows the job to send HTTP requests to all 4 model endpoints **concurrently**. It does not block waiting for the Blade model to finish before calling the Gearbox model.
*   **Trigger**: For every sensor record, it checks the current active rules. If a rule matches (e.g., "if timestamp > X" or "always"), it routes the data to the configured ML Model Endpoint (HTTP POST).

**Sample Logs:**
```text
[INFO] Starting Wind Turbine ML Model Routing Job...
[INFO] Listening to topic: assetid_raw_input
[INFO] Broadcast Config Updated: Loaded 3 model routes
[INFO] Routing record [assetid:wrot_avg_TmpCpt_Bl1] to endpoint: http://ml-model-service/predict
[INFO] ✓ Successfully sent data to Blade Model (blade)
[INFO] ✓ Successfully sent data to Gearbox Model (gearbox)
[INFO] ✓ Sunk response to InfluxDB measurement '6824974f0f4d2a418ff2c6a4'
```

**Sample Model Response (Output):**
The Rules Engine receives a JSON response from the ML Model, which it then saves to InfluxDB. Below is an example response from the **Blade Model**:

```json
{
    "asset_id": "assetid",
    "project_id": "6824974f0f4d2a418ff2c6a4",
    "sub_asset_id": "blade",
    "Engine": "rules",
    "Mode": "json",
    "Prediction_start": "2012-01-03 00:15:00",
    "Prediction_end": "2012-01-03 00:15:00",
    "Engine_predictions": {
        "rules": {
            "records_received": 1,
            "duration_selected": "0.0min",
            "turbine_overall_status": "Normal",
            "turbine_summaries": [
                {
                    "asset_id": "assetid",
                    "project_id": "6824974f0f4d2a418ff2c6a4",
                    "date_time": "2012-01-03 00:15:00",
                    "blade_overall_status": "Normal",
                    "sensor_inference": {
                        "wrot_avg_TmpCpt_Bl1_status": "Normal",
                        "wrot_avg_TmpHtSinkPco_Bl1_status": "Normal",
                        "wrot_avg_RotSt_Bl1_PDU_status": "Normal",
                        "wrot_avg_TmpPwrSply_ValBl1_status": "Normal",
                        "wrot_avg_TmpCpt_Bl2_status": "Normal",
                        "wrot_avg_TmpHtSinkPco_Bl2_status": "Normal",
                        "wrot_avg_TmpPDU_ValBl2_status": "Normal",
                        "wrot_avg_TmpPwrSply_ValBl2_status": "Normal",
                        "wrot_avg_TmpCpt_Bl3_status": "Normal",
                        "wrot_avg_TmpHtSinkPco_Bl3_status": "Normal",
                        "wrot_avg_TmpPDU_ValBl3_status": "Normal",
                        "wrot_avg_TmpPwrSply_ValBl3_status": "Normal"
                    }
                }
            ]
        },
        "Forecasting": "NA"
    }
}
```

---

## Configuration Hierarchy

The project uses a mix of global and job-specific configurations located in the `config/` directory.

| Job | Propery File Pattern | Example File |
| :--- | :--- | :--- |
| **MqttToKafka** | `assetid-pipeline-config-raw.properties` | `assetid-pipeline-config-raw.properties` |
| **KafkaToInfluxDB** | `assetid-[subassetid]-pipeline-config-kafka-to-influx.properties` | `assetid-blade-pipeline-config-kafka-to-influx.properties` |
| **Forecasting** | `assetid-[subassetid]-pipeline-config-forecasting.properties` | `assetid-blade-pipeline-config-forecasting.properties` |
| **Causal** | `assetid-[subassetid]-pipeline-config-casual.properties` | `assetid-blade-pipeline-config-casual.properties` |
| **Rules** | `assetid-pipeline-config-rules.properties` | `assetid-pipeline-config-rules.properties` |

> **Note**: Properties files are further segmented by sub-asset (Blade, Gearbox, Generator, Nacelle). Ensure you are running the corresponding job for each sub-asset if required.

## Quick Start

1.  **Prerequisites**: Ensure MQTT, Kafka, InfluxDB, and MinIO services are up.
2.  **Build**: Run `mvn clean install` to build all modules.
3.  **Run Jobs**: Submit the jar files to your Flink cluster, passing the configuration file path as an argument if dynamic loading is supported (or ensure the properties are in the classpath/expected location).

```bash
# Example Command Structure
flink run -c com.eminds.MqttToKafkaConnectors \
  target/MqttToKafkaConnectors-1.0.jar \
  --config.file config/assetid-pipeline-config-raw.properties
```
