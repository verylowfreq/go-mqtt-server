import time
from paho.mqtt import client as mqtt_client

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("MQTTブローカーに接続しました！")
        client.on_subscribe = lambda c,d,f,rc: print(c,d,f,rc)
        print("Subscribe")
        client.subscribe("test")
        time.sleep(0.5)
        client.publish("test", "hello, world")
    else:
        print("接続に失敗しました、リターンコード %d\n", rc)

client = mqtt_client.Client(client_id='client-1')
client.username_pw_set('UserAlpha', "SECRET")
client.on_connect = on_connect
print("Connecting...")
client.connect('127.0.0.1', 1883)

try:
    client.loop_forever()
except KeyboardInterrupt:
    exit(0)
