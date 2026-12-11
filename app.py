import os
from paho.mqtt import client as mqtt_client
import json
import random
import time
from supabase import create_client, Client, ClientOptions
from dotenv import load_dotenv
from datetime import datetime, timezone
from collections import deque
import uuid

load_dotenv()

MQTT_BROKER = "water-pi.local"
MQTT_PORT = 8883
MQTT_TOPIC = "livestock/water"
MQTT_STATUS_TOPIC = "livestock/status"
MQTT_USERNAME = "pi-water-user"
MQTT_PASSWORD = "b1zim>WZ*-@B"

client_id = f'subscribe-water-mqtt-{uuid.uuid4()}'

supabase: Client = create_client(
    os.environ.get("SUPABASE_URL"),
    os.environ.get("SUPABASE_PUBLISHABLE_KEY"),
    options=ClientOptions(
        headers={
            "pi_auth_key": "spBnf#Uw_,@=25."
        }
    )
)

def connect_mqtt():
    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code == 0:        
            client.subscribe(MQTT_TOPIC, qos=1)
            
            print(f"Connected to MQTT Broker, subscribed to {MQTT_TOPIC}")
        else:
            print(f"Failed to connect, return code {reason_code}")
            
    client = mqtt_client.Client(
        client_id=client_id,
        callback_api_version=mqtt_client.CallbackAPIVersion.VERSION2,
    )
    
    client.tls_set(ca_certs="/etc/mosquitto/certs/ca.crt")
    
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    
    client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
        
    client.on_connect = on_connect
        
    client.connect(MQTT_BROKER, MQTT_PORT, keepalive = 60)
        
    return client

# Queue for incoming data.
queue = deque()

# Flags that determine if status message was sent.
rls_status_sent = False
connection_status_sent = False

def on_message(client, userdata, msg):
    try:
        data = msg.payload.decode("utf-8")

        try:
            data = json.loads(data)
        except json.JSONDecodeError:
            publish_status_message(client, "Error", "JSON is not valid.")
            print("JSON is not valid")
            return
        
        queue.append(data)
        publish_status_message(client, "Status", "Data placed in queue.")
        print("Items in queue: ", len(queue))
    except Exception as e:
        publish_status_message(client, "Error", "Data could not be decoded.")
        print("Data could not be decoded: ", repr(e))
        return
     
def exec_queue(client):
    global rls_status_sent, connection_status_sent
    while queue:
        cur_data = queue[0]
        
        try:
            pos_drinking_event = False
            pos_refill_event = False
            s_id = str(cur_data.get('station_id'))
            measurement = int(cur_data.get('measurement'))
            battery = float(cur_data.get('battery'))
            time = str(cur_data.get('t'))
#           To avoid issues when various messages get published, this will apply the measurement_id to each set of incoming data
            prev_m_id = 0
            temp = supabase.table('measurement_history').select('measurement_id').order('measurement_id', desc=True).limit(1).maybe_single().execute()
            if temp == None:
                prev_m_id = 0
            else:
                prev_m_id = temp.data['measurement_id']
            m_id = int(prev_m_id) + 1
#           The following will be used to determine whether any possible drinking or refill event has ocurred. It will also be used to determine the change in the weight of the vase.
            temp1 = supabase.table("measurement_history").select("measurement").eq("station_id", s_id).order("measurement_id", desc=True).limit(1).maybe_single().execute()
            if temp1 == None:
                prev_measurement = 0
            else:
                prev_measurement = temp1.data["measurement"]
            weight_change = measurement - prev_measurement 
            percent = prev_measurement * 0.05
            if (weight_change < 0) and (abs(weight_change) >= percent):
                pos_drinking_event = True
            if (weight_change > 0) and (abs(weight_change) >= percent):
                pos_refill_event = True
            
#           Does not allow negative values for measurement or battery. Also does not allow non existing station_id or incorrect station_id such as 00x instead of 0000x.
            if (measurement < 0) or (battery < 0):
                publish_status_message(client, "Error", "battery or measurement can not be negative. Incorrect data removed from queue.")
                print("Battery or measurement can not be negative. Incorrect data removed from queue.")
                queue.popleft()
                continue
        
            temp2 = supabase.table("stations").select("station_id").eq("station_id", s_id).execute()
            if not temp2.data:
                publish_status_message(client, "Error", "Station does not exist or must be in the format of 0000x. Incorrect data removed from queue.")
                print("Station does not exist or must be in the format of 0000x. Incorrect data removed from queue.")
                queue.popleft()
                continue

#           Formats the timestamp from the json so that it gets sent to the corresponding column on the table 
            try:
                dtime = datetime.strptime(time, "%Y-%m-%d %H:%M:%S")
                utc_dtime = dtime.replace(tzinfo=timezone.utc)
                t_stamp = utc_dtime.isoformat()
            except Exception as e:
                publish_status_message(client, "Error", "Timestamp was formatted incorrectly. Incorrect data removed from queue.")
                print("The timestamp was formatted incorrectly on the json. Incorrect data removed from queue.:", repr(e))
                queue.popleft()
                continue

#           Sends the data to the corresponding columns on the measurement_history table
            supabase.table('measurement_history').insert({
                "measurement_id":f"{m_id:07d}",
                "station_id":s_id,
                "measurement":measurement,
                "battery":battery,
                "time":t_stamp,
                "weight_change": weight_change,
                "possible_drinking_event": pos_drinking_event,
                "possible_refill_event": pos_refill_event
            }).execute()
                
#           Sends the data to the corresponding column and row on the stations table
            supabase.table('stations').update({"battery_life":battery}).eq("station_id",s_id).execute()
        
            publish_status_message(client, "Success", "Data was successfully written onto mesurement_history and stations tables and removed from recovery queue.")
            print("Data was successfully written onto mesurement_history and stations tables and removed from recovery queue.")
            print("Item removed: ", queue.popleft())
            rls_status_sent = False
            connection_status_sent = False
        except Exception as e:
            error = str(e).lower()
#           If the error contains the string "row-level security", it gets sent only once.
            if ("row-level security" in error):
                if not rls_status_sent:
                    publish_status_message(client, "Error", "Database is not accessible due to RLS policy or another unknown error. Data remains in recovery queue until database is accessible.")
                    print("Database is not accessible due to RLS policy or other access error.")
                    rls_status_sent = True
#           If the error is not specific, it sends only one message indicating a connection error such as lack of internet connection or an unknown error.
            else:
                if not connection_status_sent:
                    publish_status_message(client, "Error", "Data could not be written onto tables due to connection error. Data remains in recovery queue until database is accessible.")
                    print("Data could not be written onto tablesdue to connection error.")
                    connection_status_sent = True
            return
        
def subscribe(client: mqtt_client.Client):
    client.on_message = on_message
    
# Used to publish status messages to the devices sending data.    
def publish_status_message(client, status, status_message):
    cur_status = {"status": status, "message": status_message, "timestamp": datetime.now().strftime("%d/%m/%y %H:%M:%S")}
    
    try:
        result = client.publish(MQTT_STATUS_TOPIC, json.dumps(cur_status), qos=1)
    except Exception as e:
        print(f"Failed to publish message to livestock/status topic: ", repr(e))
    
    print("Status message was successfully published to livestock/status. Result: ", result.rc)
    
def run():
    client = connect_mqtt()
    
    subscribe(client)
    
    while True:
        #client.loop_forever()
        client.loop(timeout=1.0)
        
        exec_queue(client)
    
if __name__ == '__main__':
    run()
