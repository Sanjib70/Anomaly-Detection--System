#!/usr/bin/env python3

import json
import os
from datetime import datetime
from cryptography.fernet import Fernet
import paho.mqtt.client as mqtt
import numpy as np
from sklearn.ensemble import IsolationForest
from collections import deque
import asyncio
import couchdb

try:
    import joblib
    JOBLIB_AVAILABLE = True
except ImportError:
    JOBLIB_AVAILABLE = False
    print("Warning: joblib not installed.")

try:
    from hfc.fabric import Client
    BLOCKCHAIN_AVAILABLE = True
except ImportError:
    BLOCKCHAIN_AVAILABLE = False
    print("Warning: hfc-fabric-sdk-py not installed. Blockchain fallback enabled.")

# ============================================================================
# CONFIGURATION
# ============================================================================

MQTT_BROKER = os.getenv("MQTT_BROKER", "127.0.0.1")
MQTT_PORT = int(os.getenv("MQTT_PORT", 1883))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "sensor/data")

ENCRYPTION_KEY_FILE = "encryption_key.key"

BLOCKCHAIN_CHANNEL = os.getenv("BLOCKCHAIN_CHANNEL", "mychannel")
BLOCKCHAIN_CHAINCODE = os.getenv("BLOCKCHAIN_CHAINCODE", "anomaly-detection")

PRETRAINED_MODEL_FILE = "anomaly_detector_model.joblib"

CUSTOM_ANOMALY_THRESHOLD = float(
    os.getenv("CUSTOM_ANOMALY_THRESHOLD", "-0.55")
)

# CouchDB Configuration
COUCHDB_URL = os.getenv(
    "COUCHDB_URL",
    "http://admin:admin123@localhost:5984/"
)

COUCHDB_DATABASE = os.getenv(
    "COUCHDB_DATABASE",
    "anomaly_data"
)

# ============================================================================
# ANOMALY DETECTOR
# ============================================================================

class AnomalyDetector:

    def __init__(self, contamination=0.2):

        self.model = None
        self.is_fitted = False
        self.training_data = deque(maxlen=100)

        if JOBLIB_AVAILABLE and os.path.exists(PRETRAINED_MODEL_FILE):
            try:
                print(f"Loading pretrained model from {PRETRAINED_MODEL_FILE}...")
                self.model = joblib.load(PRETRAINED_MODEL_FILE)
                self.is_fitted = True
                print("✓ Pretrained model loaded successfully!")

            except Exception as e:
                print(f"Failed to load pretrained model: {e}")
                self.initialize_model(contamination)

        else:
            self.initialize_model(contamination)

    def initialize_model(self, contamination):
        self.model = IsolationForest(
            contamination=contamination,
            random_state=42,
            n_estimators=100
        )

    def prepare_features(self, data):

        return np.array([
            [
                data['temperature'],
                data['humidity'],
                data['pressure']
            ]
        ])

    def detect_anomaly(self, data):

        features = self.prepare_features(data)

        self.training_data.append(data)

        if not self.is_fitted and len(self.training_data) >= 10:

            training_array = np.array([
                self.prepare_features(d)[0]
                for d in self.training_data
            ])

            self.model.fit(training_array)
            self.is_fitted = True

            print("✓ Anomaly detection model trained")

        if self.is_fitted:

            anomaly_score = self.model.score_samples(features)
            score_value = float(anomaly_score[0])

            is_anomaly = score_value < CUSTOM_ANOMALY_THRESHOLD

            return is_anomaly, score_value

        else:

            remaining = 10 - len(self.training_data)

            print(
                f"[Training {len(self.training_data)}/10] "
                f"{remaining} samples remaining"
            )

            return False, 0.0

# ============================================================================
# COUCHDB LOGGER
# ============================================================================

class CouchDBLogger:

    def __init__(self):

        self.db = None
        self.setup_couchdb()

    def setup_couchdb(self):

        try:

            couch = couchdb.Server(COUCHDB_URL)

            if COUCHDB_DATABASE in couch:
                self.db = couch[COUCHDB_DATABASE]
            else:
                self.db = couch.create(COUCHDB_DATABASE)

            print(f"✓ CouchDB connected ({COUCHDB_DATABASE})")

        except Exception as e:

            print(f"Error connecting CouchDB: {e}")
            self.db = None

    def save_data(self, data, is_anomaly, anomaly_score):

        if not self.db:
            print("CouchDB unavailable")
            return

        try:

            document = {
                "timestamp": data.get(
                    "timestamp",
                    datetime.now().isoformat()
                ),

                "sensor_id": data.get("sensor_id", "UNKNOWN"),

                "temperature": data.get("temperature", 0),

                "humidity": data.get("humidity", 0),

                "pressure": data.get("pressure", 0),

                "is_anomaly": is_anomaly,

                "anomaly_score": anomaly_score,

                "saved_at": datetime.now().isoformat()
            }

            self.db.save(document)

            print(
                f"✓ Saved to CouchDB -> "
                f"{document['sensor_id']}"
            )

        except Exception as e:

            print(f"Error saving to CouchDB: {e}")

# ============================================================================
# BLOCKCHAIN LOGGER
# ============================================================================

class BlockchainLogger:

    def __init__(self):

        self.client = None
        self.setup_blockchain()

    def setup_blockchain(self):

        if not BLOCKCHAIN_AVAILABLE:

            print("Blockchain fallback enabled.")
            return

        try:

            if os.path.exists("network.json"):

                self.client = Client(net_profile="network.json")
                print("✓ Blockchain client initialized")

            else:

                print("network.json not found")

        except Exception as e:

            print(f"Blockchain setup failed: {e}")

    async def log_to_blockchain(self, data, is_anomaly, anomaly_score):

        log_entry = {
            "timestamp": data.get(
                "timestamp",
                datetime.now().isoformat()
            ),

            "sensor_id": data.get("sensor_id", "UNKNOWN"),

            "temperature": data.get("temperature", 0),

            "humidity": data.get("humidity", 0),

            "pressure": data.get("pressure", 0),

            "is_anomaly": is_anomaly,

            "anomaly_score": anomaly_score,

            "detected_at": datetime.now().isoformat()
        }

        if self.client:

            try:

                org1_admin = self.client.get_user(
                    'org1.example.com',
                    'Admin'
                )

                args = [json.dumps(log_entry)]

                await self.client.chaincode_invoke(
                    requestor=org1_admin,
                    channel_name=BLOCKCHAIN_CHANNEL,
                    peers=['peer0.org1.example.com'],
                    args=args,
                    cc_name=BLOCKCHAIN_CHAINCODE,
                    fcn='createLogEntry'
                )

                print("✓ Logged to blockchain")

            except Exception as e:

                print(f"Blockchain logging failed: {e}")
                self.log_to_file(log_entry)

        else:

            self.log_to_file(log_entry)

    def log_to_file(self, log_entry):

        with open("blockchain_logs.jsonl", "a") as f:
            f.write(json.dumps(log_entry) + "\n")

        print("✓ Logged to local file")

# ============================================================================
# SUBSCRIBER
# ============================================================================

class DataSubscriber:

    def __init__(self):

        self.cipher = None

        self.detector = AnomalyDetector()

        self.blockchain_logger = BlockchainLogger()

        self.couchdb_logger = CouchDBLogger()

        self.setup_encryption()

        self.setup_mqtt()

    def setup_encryption(self):

        if os.path.exists(ENCRYPTION_KEY_FILE):

            with open(ENCRYPTION_KEY_FILE, "rb") as f:
                key = f.read()

            print("Loaded existing encryption key")

        else:

            key = Fernet.generate_key()

            with open(ENCRYPTION_KEY_FILE, "wb") as f:
                f.write(key)

            print("Generated new encryption key")

        self.cipher = Fernet(key)

        print("✓ Decryption ready")

    def setup_mqtt(self):

        self.client = mqtt.Client()

        self.client.on_connect = self.on_connect

        self.client.on_message = self.on_message

        try:

            print(f"[DEBUG] Broker -> {MQTT_BROKER}:{MQTT_PORT}")

            self.client.connect(MQTT_BROKER, MQTT_PORT, 60)

            self.client.subscribe(MQTT_TOPIC, qos=1)

            print(f"✓ Subscribed to topic: {MQTT_TOPIC}")

        except Exception as e:

            print(f"MQTT connection failed: {e}")
            raise

    def on_connect(self, client, userdata, flags, rc):

        if rc == 0:
            print("✓ Connected to MQTT broker")
        else:
            print(f"MQTT connection failed -> {rc}")

    def on_message(self, client, userdata, msg):

        try:

            decrypted_data = self.cipher.decrypt(msg.payload)

            data = json.loads(
                decrypted_data.decode('utf-8')
            )

            print(f"\nReceived: {data['sensor_id']}")

            print(
                f"Temp={data['temperature']}°C "
                f"Humidity={data['humidity']}% "
                f"Pressure={data['pressure']} hPa"
            )

            is_anomaly, anomaly_score = \
                self.detector.detect_anomaly(data)

            if is_anomaly:

                print(
                    f"⚠️ ANOMALY DETECTED "
                    f"(Score={anomaly_score:.4f})"
                )

            else:

                print(
                    f"✓ Normal "
                    f"(Score={anomaly_score:.4f})"
                )

            # Save to CouchDB
            self.couchdb_logger.save_data(
                data,
                is_anomaly,
                anomaly_score
            )

            # Log to blockchain
            asyncio.run(
                self.blockchain_logger.log_to_blockchain(
                    data,
                    is_anomaly,
                    anomaly_score
                )
            )

        except Exception as e:

            print(f"Error processing message: {e}")

    def run(self):

        print("Starting subscriber...")

        try:

            self.client.loop_forever()

        except KeyboardInterrupt:

            print("\nSubscriber stopped")

        finally:

            self.client.loop_stop()
            self.client.disconnect()

# ============================================================================
# MAIN
# ============================================================================

if __name__ == "__main__":

    subscriber = DataSubscriber()

    subscriber.run()