import paho.mqtt.client as mqtt
import psycopg2
import json
import time

# --- Configuration ---
# MQTT Broker settings
MQTT_BROKER_HOST = 'localhost'
MQTT_BROKER_PORT = 1883
# List of topics to subscribe to
MQTT_TOPICS = [
    ("patient/vitals", 0),
    ("access/logs", 0),
    ("network/traffic", 0)
]

# TimescaleDB connection settings
DB_HOST = 'localhost'
DB_PORT = '5432'
DB_NAME = 'healthcaredt'
DB_USER = 'admin'
DB_PASSWORD = 'secret'

# --- Database Functions ---
def connect_to_db():
    """Establishes a connection to the TimescaleDB database."""
    while True:
        try:
            conn = psycopg2.connect(
                dbname=DB_NAME,
                user=DB_USER,
                password=DB_PASSWORD,
                host=DB_HOST,
                port=DB_PORT
            )
            print("✅ Successfully connected to TimescaleDB.")
            return conn
        except psycopg2.OperationalError as e:
            print(f"❌ Could not connect to database: {e}. Retrying in 5 seconds...")
            time.sleep(5)

def create_tables_if_not_exist(conn):
    """Creates all necessary tables and hypertables for the different data streams."""
    with conn.cursor() as cur:
        # Table 1: Patient Vitals
        cur.execute("""
            CREATE TABLE IF NOT EXISTS patient_vitals (
                timestamp           TIMESTAMPTZ     NOT NULL,
                patient_id          TEXT            NOT NULL,
                heart_rate_bpm      INTEGER,
                temperature_celsius REAL,
                blood_pressure      TEXT
            );
        """)
        cur.execute("SELECT create_hypertable('patient_vitals', 'timestamp', if_not_exists => TRUE);")

        # Table 2: Access Logs
        cur.execute("""
            CREATE TABLE IF NOT EXISTS access_logs (
                timestamp           TIMESTAMPTZ     NOT NULL,
                device_id           TEXT,
                ip_address          TEXT,
                access_type         TEXT,
                action              TEXT
            );
        """)
        cur.execute("SELECT create_hypertable('access_logs', 'timestamp', if_not_exists => TRUE);")

        # Table 3: Network Traffic
        cur.execute("""
            CREATE TABLE IF NOT EXISTS network_traffic (
                timestamp           TIMESTAMPTZ     NOT NULL,
                duration            REAL,
                protocol            TEXT,
                service             TEXT,
                source_bytes        INTEGER,
                destination_bytes   INTEGER,
                source_ttl          INTEGER,
                destination_ttl     INTEGER
            );
        """)
        cur.execute("SELECT create_hypertable('network_traffic', 'timestamp', if_not_exists => TRUE);")

        conn.commit()
        print("✅ All tables ('patient_vitals', 'access_logs', 'network_traffic') are ready.")

# --- MQTT Callback Function ---
def on_message(client, userdata, msg):
    """
    This function is called for every message received. It routes the data
    to the correct table based on the MQTT topic.
    """
    db_conn = userdata['db_conn']
    topic = msg.topic

    try:
        payload = json.loads(msg.payload.decode('utf-8'))
        print(f"Received message on topic '{topic}': {payload}")

        with db_conn.cursor() as cur:
            # Route data based on topic
            if topic == 'patient/vitals':
                cur.execute(
                    """
                    INSERT INTO patient_vitals (timestamp, patient_id, heart_rate_bpm, temperature_celsius, blood_pressure)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (payload['Timestamp'], payload['Patient ID'], payload['Heart Rate (bpm)'], payload['Temperature (°C)'], payload['Blood Pressure (mmHg)'])
                )
            elif topic == 'access/logs':
                cur.execute(
                    """
                    INSERT INTO access_logs (timestamp, device_id, ip_address, access_type, action)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (payload['Timestamp'], payload['Device ID'], payload['IP Address'], payload['Access Type'], payload['Action'])
                )
            elif topic == 'network/traffic':
                # Note: Assumes your producer for network traffic sends a timestamp field
                cur.execute(
                    """
                    INSERT INTO network_traffic (timestamp, duration, protocol, service, source_bytes, destination_bytes, source_ttl, destination_ttl)
                    VALUES (NOW(), %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (payload['dur'], payload['proto'], payload['service'], payload['sbytes'], payload['dbytes'], payload['sttl'], payload['dttl'])
                )
        
        db_conn.commit()
        print(f"Successfully inserted data from '{topic}' into TimescaleDB.")

    except (json.JSONDecodeError, KeyError) as e:
        print(f"Error processing message from topic '{topic}': {e}")
    except Exception as e:
        print(f"An unexpected error occurred: {e}")

# --- Main Script ---
if __name__ == "__main__":
    # 1. Connect to the database
    db_connection = connect_to_db()

    # 2. Ensure all tables exist
    create_tables_if_not_exist(db_connection)

    # 3. Set up the MQTT client
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, userdata={'db_conn': db_connection})
    client.on_message = on_message

    print(f"🔌 Connecting to MQTT Broker at {MQTT_BROKER_HOST}...")
    client.connect(MQTT_BROKER_HOST, MQTT_BROKER_PORT, 60)

    # 4. Subscribe to all topics in the list
    client.subscribe(MQTT_TOPICS)
    topic_names = [t[0] for t in MQTT_TOPICS]
    print(f"Subscribed to topics: {', '.join(topic_names)}. Waiting for messages...")

    # 5. Start listening for messages forever
    try:
        client.loop_forever()
    except KeyboardInterrupt:
        print("\nDisconnecting from MQTT and database.")
        client.disconnect()
        db_connection.close()