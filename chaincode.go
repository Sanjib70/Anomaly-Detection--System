package main

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/hyperledger/fabric-contract-api-go/contractapi"
)

// LogEntry represents a sensor data log entry
type LogEntry struct {
	Timestamp    string  `json:"timestamp"`
	SensorID     string  `json:"sensor_id"`
	Temperature  float64 `json:"temperature"`
	Humidity     float64 `json:"humidity"`
	Pressure     float64 `json:"pressure"`
	IsAnomaly    bool    `json:"is_anomaly"`
	AnomalyScore float64 `json:"anomaly_score"`
	DetectedAt   string  `json:"detected_at"`
}

// AnomalyDetectionContract provides functions for managing sensor data logs
type AnomalyDetectionContract struct {
	contractapi.Contract
}

// CreateLogEntry creates a new log entry in the blockchain
func (s *AnomalyDetectionContract) CreateLogEntry(ctx contractapi.TransactionContextInterface, logEntryJSON string) error {
	var logEntry LogEntry
	err := json.Unmarshal([]byte(logEntryJSON), &logEntry)
	if err != nil {
		return fmt.Errorf("failed to unmarshal log entry: %v", err)
	}

	// Create composite key: LOG~timestamp~sensor_id
	compositeKey, err := ctx.GetStub().CreateCompositeKey("LOG", []string{logEntry.Timestamp, logEntry.SensorID})
	if err != nil {
		return fmt.Errorf("failed to create composite key: %v", err)
	}

	logEntryBytes, err := json.Marshal(logEntry)
	if err != nil {
		return fmt.Errorf("failed to marshal log entry: %v", err)
	}

	return ctx.GetStub().PutState(compositeKey, logEntryBytes)
}

// GetLogEntry retrieves a specific log entry by timestamp and sensor ID
func (s *AnomalyDetectionContract) GetLogEntry(ctx contractapi.TransactionContextInterface, timestamp string, sensorID string) (*LogEntry, error) {
	compositeKey, err := ctx.GetStub().CreateCompositeKey("LOG", []string{timestamp, sensorID})
	if err != nil {
		return nil, fmt.Errorf("failed to create composite key: %v", err)
	}

	logEntryBytes, err := ctx.GetStub().GetState(compositeKey)
	if err != nil {
		return nil, fmt.Errorf("failed to read log entry: %v", err)
	}

	if logEntryBytes == nil {
		return nil, fmt.Errorf("log entry does not exist")
	}

	var logEntry LogEntry
	err = json.Unmarshal(logEntryBytes, &logEntry)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal log entry: %v", err)
	}

	return &logEntry, nil
}

// GetAllAnomalies retrieves all log entries marked as anomalies
func (s *AnomalyDetectionContract) GetAllAnomalies(ctx contractapi.TransactionContextInterface) ([]*LogEntry, error) {
	resultsIterator, err := ctx.GetStub().GetStateByPartialCompositeKey("LOG", []string{})
	if err != nil {
		return nil, fmt.Errorf("failed to get state by partial composite key: %v", err)
	}
	defer resultsIterator.Close()

	var anomalies []*LogEntry
	for resultsIterator.HasNext() {
		queryResponse, err := resultsIterator.Next()
		if err != nil {
			return nil, fmt.Errorf("failed to get next result: %v", err)
		}

		var logEntry LogEntry
		err = json.Unmarshal(queryResponse.Value, &logEntry)
		if err != nil {
			return nil, fmt.Errorf("failed to unmarshal log entry: %v", err)
		}

		if logEntry.IsAnomaly {
			anomalies = append(anomalies, &logEntry)
		}
	}

	return anomalies, nil
}

// GetAllLogs retrieves all log entries (both normal and anomalous)
func (s *AnomalyDetectionContract) GetAllLogs(ctx contractapi.TransactionContextInterface) ([]*LogEntry, error) {
	resultsIterator, err := ctx.GetStub().GetStateByPartialCompositeKey("LOG", []string{})
	if err != nil {
		return nil, fmt.Errorf("failed to get state by partial composite key: %v", err)
	}
	defer resultsIterator.Close()

	var logs []*LogEntry
	for resultsIterator.HasNext() {
		queryResponse, err := resultsIterator.Next()
		if err != nil {
			return nil, fmt.Errorf("failed to get next result: %v", err)
		}

		var logEntry LogEntry
		err = json.Unmarshal(queryResponse.Value, &logEntry)
		if err != nil {
			return nil, fmt.Errorf("failed to unmarshal log entry: %v", err)
		}

		logs = append(logs, &logEntry)
	}

	return logs, nil
}

// GetLogsBySensor retrieves all log entries for a specific sensor
func (s *AnomalyDetectionContract) GetLogsBySensor(ctx contractapi.TransactionContextInterface, sensorID string) ([]*LogEntry, error) {
	resultsIterator, err := ctx.GetStub().GetStateByPartialCompositeKey("LOG", []string{})
	if err != nil {
		return nil, fmt.Errorf("failed to get state by partial composite key: %v", err)
	}
	defer resultsIterator.Close()

	var logs []*LogEntry
	for resultsIterator.HasNext() {
		queryResponse, err := resultsIterator.Next()
		if err != nil {
			return nil, fmt.Errorf("failed to get next result: %v", err)
		}

		var logEntry LogEntry
		err = json.Unmarshal(queryResponse.Value, &logEntry)
		if err != nil {
			return nil, fmt.Errorf("failed to unmarshal log entry: %v", err)
		}

		if logEntry.SensorID == sensorID {
			logs = append(logs, &logEntry)
		}
	}

	return logs, nil
}

// GetAnomalyCount returns the total count of anomalies
func (s *AnomalyDetectionContract) GetAnomalyCount(ctx contractapi.TransactionContextInterface) (int, error) {
	anomalies, err := s.GetAllAnomalies(ctx)
	if err != nil {
		return 0, err
	}
	return len(anomalies), nil
}

func main() {
	anomalyDetectionContract, err := contractapi.NewChaincode(&AnomalyDetectionContract{})
	if err != nil {
		fmt.Printf("Error creating anomaly detection chaincode: %v", err)
		return
	}

	if err := anomalyDetectionContract.Start(); err != nil {
		fmt.Printf("Error starting anomaly detection chaincode: %v", err)
	}
}





