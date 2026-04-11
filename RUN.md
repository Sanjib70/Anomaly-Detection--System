Step 1: Activate virtual environment
In the terminal:
docker-compose up -d mosquitto

Step 2: Start MQTT broker (Terminal 1)
In the first terminal:
mosquitto
docker-compose up -d mosquitto
Or if Docker isn't running:
mosquitto -c mosquitto.conf -d

Step 3: Train the model (one-time, Terminal 2)
Open a new terminal (Terminal → New Terminal):
source venv/bin/activatepython3 train_model.py
Wait for: "Model training complete!"

Step 4: Start subscriber (Terminal 3)
Open another terminal:
python3 subscriber.py
source venv/bin/activatepython3 subscriber.py
You should see: "✓ Pretrained model loaded successfully!"

Step 5: Start publisher (Terminal 4)
Open another terminal:
python3 publisher.py
source venv/bin/activatepython3 publisher.py
You should see: "Published data: SENSOR_X..."

Step 6: View dashboard (optional, Terminal 5)
Open another terminal:
python3 dashboard.py
source venv/bin/activatepython3 dashboard.py
Then open: http://localhost:5001