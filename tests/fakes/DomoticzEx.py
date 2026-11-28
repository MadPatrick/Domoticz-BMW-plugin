"""Minimal fake of the Domoticz Extended plugin framework for offline tests."""
import datetime
LOG = []
PLUGIN = None   # set by harness: the plugin module (holds Devices/Images globals)
def _log(level, msg): LOG.append((level, str(msg)))
def Debug(m): _log('D', m)
def Status(m): _log('S', m)
def Error(m): _log('E', m)
def Log(m): _log('L', m)
def Debugging(v): pass
class _Img:
    def __init__(self, f): self.f=f
    def Create(self):
        name=self.f.split('.')[0]
        PLUGIN.Images[name]=type('I',(),{'ID':100+len(PLUGIN.Images)})()
def Image(f): return _Img(f)
class _Device:
    def __init__(self, did): self.DeviceID=did; self.Units={}; self.TimedOut=0
class Unit:
    def __init__(self, Name='', DeviceID='', Unit=0, TypeName='', Type=0, Subtype=0, Switchtype=0, Image=0, Options=None, Used=0, **kw):
        self.Name=Name; self.DeviceID=DeviceID; self.Unit=Unit; self.TypeName=TypeName; self.Type=Type
        self.Subtype=Subtype; self.Switchtype=Switchtype; self.Image=Image; self.Options=Options or {}
        self.Used=Used; self.nValue=0; self.sValue=''; self.BatteryLevel=255; self.SignalLevel=12
        self.LastUpdate=datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S'); self.updates=0
    def Create(self):
        dev=PLUGIN.Devices.setdefault(self.DeviceID, _Device(self.DeviceID))
        assert self.Unit not in dev.Units, f'duplicate unit {self.DeviceID}/{self.Unit}'
        dev.Units[self.Unit]=self
    def Update(self, UpdateProperties=False, UpdateOptions=False, Log=False):
        self.updates+=1; self.LastUpdate=datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    def Touch(self): pass
    def Delete(self): del PLUGIN.Devices[self.DeviceID].Units[self.Unit]

# --- additions for the BMW plugin (legacy-style Connection, Configuration, Heartbeat) ---
CONFIG = {}
SENT = []          # (connection name, request dict)
def Configuration(value=None):
    global CONFIG
    if value is not None:
        CONFIG = dict(value)
    return dict(CONFIG)
def Heartbeat(v=None): return 10
class Connection:
    def __init__(self, Name='', Transport='', Protocol='', Address='', Port=''):
        self.Name = Name; self._connected = False
    def Connect(self):
        self._connected = True
        PLUGIN.onConnect(self, 0, 'ok')
    def Connected(self): return self._connected
    def Connecting(self): return False
    def Disconnect(self): self._connected = False
    def Send(self, req): SENT.append((self.Name, req))
