"""Minimal fake of paho.mqtt.client (2.x API subset used by the BMW plugin)."""
import threading
MQTTv5 = 5
CLIENTS = []
class CallbackAPIVersion: VERSION2 = 2
class PacketTypes: CONNECT = 1
class Properties:
    def __init__(self, t): pass
class MQTTMessage:
    def __init__(self, topic, payload): self.topic = topic; self.payload = payload
class Client:
    def __init__(self, client_id='', protocol=None, callback_api_version=None):
        self.client_id = client_id; self._connected = False; self.loop_running = False
        self.subscribed = []; self.creds = None
        CLIENTS.append(self)
    def tls_set(self): self.tls = True
    def username_pw_set(self, u, p): self.creds = (u, p)
    def reconnect_delay_set(self, **kw): pass
    def disable_logger(self): pass
    def enable_logger(self, logger=None): pass
    def connect_async(self, host, port, **kw): self.target = (host, port)
    def loop_start(self): self.loop_running = True
    def loop_stop(self): self.loop_running = False
    def is_connected(self): return self._connected
    def disconnect(self):
        self._connected = False
    def subscribe(self, topic, qos=0): self.subscribed.append(topic)
    # --- test helpers: run callbacks in a separate thread like paho does ---
    def _in_thread(self, fn, *a):
        t = threading.Thread(target=fn, args=a); t.start(); t.join()
    def fake_connack(self, rc=0):
        class F: session_present = False
        if rc == 0: self._connected = True
        self._in_thread(self.on_connect, self, None, F(), rc, None)
    def fake_message(self, payload: bytes, topic='t'):
        self._in_thread(self.on_message, self, None, MQTTMessage(topic, payload))
    def fake_drop(self, rc=7):
        self._connected = False
        self._in_thread(self.on_disconnect, self, None, {}, rc, None)
