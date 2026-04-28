#!/usr/bin/env python3
"""
Query: Fetches logged anomalies and normal data from the blockchain.
"""

import json
import os
import asyncio
from datetime import datetime
try:
    from hfc.fabric import Client
    BLOCKCHAIN_AVAILABLE = True
except ImportError:
    BLOCKCHAIN_AVAILABLE = False
    print("Warning: hfc-fabric-sdk-py not installed. Query will use file-based fallback.")

# Configuration
BLOCKCHAIN_CHANNEL = os.getenv("BLOCKCHAIN_CHANNEL", "mychannel")
BLOCKCHAIN_CHAINCODE = os.getenv("BLOCKCHAIN_CHAINCODE", "anomaly-detection")

class BlockchainQuery:
    def __init__(self):
        """Initialize Hyperledger Fabric client."""
        self.client = None
        self.setup_blockchain()
    
    def setup_blockchain(self):
        """Setup Hyperledger Fabric connection."""
        if not BLOCKCHAIN_AVAILABLE:
            self.client = None
            print("Query will use file-based fallback (blockchain_logs.jsonl)")
            return
        
        try:
            if os.path.exists("network.json"):
                self.client = Client(net_profile="network.json")
                print("Blockchain client initialized")
            else:
                print("Warning: network.json not found. Using file-based query instead.")
                self.client = None
        except Exception as e:
            print(f"Warning: Could not initialize blockchain client: {e}")
            print("Falling back to file-based query (blockchain_logs.jsonl)")
            self.client = None
    
    async def query_all_anomalies(self):
        """Query all anomalies from blockchain."""
        if self.client:
            try:
                org1_admin = self.client.get_user('org1.example.com', 'Admin')
                response = await self.client.chaincode_query(
                    requestor=org1_admin,
                    channel_name=BLOCKCHAIN_CHANNEL,
                    peers=['peer0.org1.example.com'],
                    args=[],
                    cc_name=BLOCKCHAIN_CHAINCODE,
                    fcn='getAllAnomalies'
                )
                
                # Parse response
                anomalies = json.loads(response)
                return anomalies
            except Exception as e:
                print(f"Error querying blockchain: {e}")
                return self.query_file_anomalies()
        else:
            return self.query_file_anomalies()
    
    async def query_all_logs(self):
        """Query all logs (normal and anomalous) from blockchain."""
        if self.client:
            try:
                org1_admin = self.client.get_user('org1.example.com', 'Admin')
                response = await self.client.chaincode_query(
                    requestor=org1_admin,
                    channel_name=BLOCKCHAIN_CHANNEL,
                    peers=['peer0.org1.example.com'],
                    args=[],
                    cc_name=BLOCKCHAIN_CHAINCODE,
                    fcn='getAllLogs'
                )
                
                logs = json.loads(response)
                return logs
            except Exception as e:
                print(f"Error querying blockchain: {e}")
                return self.query_file_logs()
        else:
            return self.query_file_logs()
    
    async def query_by_sensor(self, sensor_id):
        """Query logs for a specific sensor."""
        if self.client:
            try:
                org1_admin = self.client.get_user('org1.example.com', 'Admin')
                response = await self.client.chaincode_query(
                    requestor=org1_admin,
                    channel_name=BLOCKCHAIN_CHANNEL,
                    peers=['peer0.org1.example.com'],
                    args=[sensor_id],
                    cc_name=BLOCKCHAIN_CHAINCODE,
                    fcn='getLogsBySensor'
                )
                
                logs = json.loads(response)
                return logs
            except Exception as e:
                print(f"Error querying blockchain: {e}")
                return self.query_file_by_sensor(sensor_id)
        else:
            return self.query_file_by_sensor(sensor_id)
    
    async def get_anomaly_count(self):
        """Get total count of anomalies."""
        if self.client:
            try:
                org1_admin = self.client.get_user('org1.example.com', 'Admin')
                response = await self.client.chaincode_query(
                    requestor=org1_admin,
                    channel_name=BLOCKCHAIN_CHANNEL,
                    peers=['peer0.org1.example.com'],
                    args=[],
                    cc_name=BLOCKCHAIN_CHAINCODE,
                    fcn='getAnomalyCount'
                )
                
                return int(response)
            except Exception as e:
                print(f"Error querying blockchain: {e}")
                return len(self.query_file_anomalies())
        else:
            return len(self.query_file_anomalies())
    
    def query_file_anomalies(self):
        """Fallback: Query anomalies from file."""
        anomalies = []
        log_file = "blockchain_logs.jsonl"
        
        if os.path.exists(log_file):
            with open(log_file, "r") as f:
                for line in f:
                    if line.strip():
                        entry = json.loads(line)
                        if entry.get("is_anomaly", False):
                            anomalies.append(entry)
        
        return anomalies
    
    def query_file_logs(self):
        """Fallback: Query all logs from file."""
        logs = []
        log_file = "blockchain_logs.jsonl"
        
        if os.path.exists(log_file):
            with open(log_file, "r") as f:
                for line in f:
                    if line.strip():
                        logs.append(json.loads(line))
        
        return logs
    
    def query_file_by_sensor(self, sensor_id):
        """Fallback: Query logs by sensor from file."""
        logs = []
        log_file = "blockchain_logs.jsonl"
        
        if os.path.exists(log_file):
            with open(log_file, "r") as f:
                for line in f:
                    if line.strip():
                        entry = json.loads(line)
                        if entry.get("sensor_id") == sensor_id:
                            logs.append(entry)
        
        return logs

def print_results(data, title="Results"):
    """Pretty print query results."""
    print(f"\n{'='*60}")
    print(f"{title}")
    print(f"{'='*60}")
    
    if not data:
        print("No data found.")
        return
    
    print(f"Total entries: {len(data)}\n")
    
    for entry in data:
        anomaly_marker = "⚠️  ANOMALY" if entry.get("is_anomaly", False) else "✓ Normal"
        print(f"{anomaly_marker}")
        print(f"  Sensor ID: {entry.get('sensor_id', 'N/A')}")
        print(f"  Timestamp: {entry.get('timestamp', 'N/A')}")
        print(f"  Temperature: {entry.get('temperature', 0):.2f}°C")
        print(f"  Humidity: {entry.get('humidity', 0):.2f}%")
        print(f"  Pressure: {entry.get('pressure', 0):.2f} hPa")
        if entry.get("is_anomaly", False):
            print(f"  Anomaly Score: {entry.get('anomaly_score', 0):.4f}")
        print()

async def main():
    """Main query interface."""
    query = BlockchainQuery()
    
    while True:
        print("\n" + "="*60)
        print("Blockchain Query Interface")
        print("="*60)
        print("1. Get all anomalies")
        print("2. Get all logs (normal + anomalous)")
        print("3. Get logs by sensor ID")
        print("4. Get anomaly count")
        print("5. Exit")
        print("="*60)
        
        choice = input("Enter your choice (1-5): ").strip()
        
        if choice == "1":
            anomalies = await query.query_all_anomalies()
            print_results(anomalies, "All Anomalies")
        
        elif choice == "2":
            logs = await query.query_all_logs()
            print_results(logs, "All Logs")
        
        elif choice == "3":
            sensor_id = input("Enter sensor ID: ").strip()
            logs = await query.query_by_sensor(sensor_id)
            print_results(logs, f"Logs for Sensor: {sensor_id}")
        
        elif choice == "4":
            count = await query.get_anomaly_count()
            print(f"\nTotal anomalies detected: {count}")
        
        elif choice == "5":
            print("Exiting...")
            break
        
        else:
            print("Invalid choice. Please try again.")

if __name__ == "__main__":
    asyncio.run(main())

