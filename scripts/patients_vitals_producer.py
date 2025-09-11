import pandas as pd
import time
import paho.mqtt.client as mqtt
import json

# --configuration--
PATIENT_DATASET_FILE_PATH = "../data/Patient_Dataset.csv"
# UNSW_NB15_DATASET_FILE_PATH = "../data/UNSW_NB15_Dataset.csv"
MQTT_BROKER_HOST = 'localhost'
MQTT_BROKER_PORT = 1883
MQTT_TOPIC = 'patient/vitals'

# --Main Script--
print(f"Loading dataset from {PATIENT_DATASET_FILE_PATH}...")
df = pd.read_csv(PATIENT_DATASET_FILE_PATH)
print("Dataset loaded.")

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, 'patients_vitals_producer')

print(f"Connecting to MQTT Broker at {MQTT_BROKER_HOST}...")
client.connect(MQTT_BROKER_HOST,MQTT_BROKER_PORT,60)
print("Connected Successfully.")

client.loop_start()
print(f"Starting to stream data to topic '{MQTT_TOPIC}'...")

try:
    for index,row in df.iterrows():
        selected_columns = ['Patient ID', 'Timestamp', 'Heart Rate (bpm)', 'Temperature (°C)', 'Blood Pressure (mmHg)']
        payload = json.dumps(row[selected_columns].to_dict())
        client.publish(MQTT_TOPIC,payload)
        print(f"Published {payload}")
        time.sleep(2)
except KeyboardInterrupt:
    print("\nStreaming stopped.")
finally:
    client.loop_stop()
    client.disconnect()
    print("Disconnected from MQTT Broker.")
    

