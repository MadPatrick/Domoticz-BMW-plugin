"""
Offline tests for the BMW CarData plugin.

The plugin runs against fakes of the Domoticz Extended plugin framework
(tests/fakes/DomoticzEx.py) and of paho-mqtt (tests/fakes/paho). The fake paho client
runs its callbacks in a separate thread, like the real paho network thread.
No BMW account or network is needed.

Run from the repository root:  python3 -m unittest discover -s tests -v
"""
import importlib
import json
import os
import shutil
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path[:0] = [os.path.join(HERE, 'fakes'), ROOT]
for name in [m for m in sys.modules if m == 'paho' or m.startswith('paho.')]:
    del sys.modules[name]

import DomoticzEx                      # noqa: E402  (fake)
import paho.mqtt.client as fakemqtt    # noqa: E402  (fake)

VIN = 'WBA00000000000001'
REFRESH = 'REFRESHSECRET-abcdefghijklmnop'
IDTOK = 'IDTOKENSECRET-abcdefghijklmnop'
LAT = 'vehicle.cabin.infotainment.navigation.currentLocation.latitude'
LON = 'vehicle.cabin.infotainment.navigation.currentLocation.longitude'
KEYS = {VIN: {"Mileage": "vehicle.travelledDistance",
              "Doors": ["vehicle.cabin.door.row1.driver.isOpen"],
              "Locked": "vehicle.cabin.door.status",
              "Location": [LAT, LON],
              "Driving": "vehicle.isMoving",
              "BatteryLevel": "vehicle.drivetrain.batteryManagement.header"}}


class PluginTestCase(unittest.TestCase):
    """Every test gets a freshly imported plugin (the plugin keeps class-level state)."""

    location = '52.0;5.0'
    keys = KEYS

    def setUp(self):
        self.home = tempfile.mkdtemp()
        with open(os.path.join(self.home, 'Bmw_keys_streaming.json'), 'w') as f:
            json.dump(self.keys, f)
        DomoticzEx.LOG.clear()
        DomoticzEx.SENT.clear()
        fakemqtt.CLIENTS.clear()
        DomoticzEx.CONFIG = {'tokens': {
            'client_id': 'cid', 'gcid': 'gcid1',
            'refresh_token': {'token': REFRESH, 'expires_at': (datetime.now() + timedelta(days=10)).isoformat()}}}
        for name in ('plugin', 'domoticzEx_tools'):
            sys.modules.pop(name, None)
        self.plugin = importlib.import_module('plugin')
        DomoticzEx.PLUGIN = self.plugin
        self.plugin.Devices = {}
        self.plugin.Images = {}
        self.plugin.Parameters = {'Mode1': 'cid', 'Mode2': VIN, 'Mode3': '100', 'Mode5': '30', 'Mode6': '62',
                                  'HomeFolder': self.home + '/', 'Name': 'BMW'}
        self.plugin.Settings = {'Location': self.location}
        self.P = self.plugin._plugin
        self.A = self.plugin.Authenticate
        self.U = self.plugin.UnitIdentifiers

    def tearDown(self):
        try:
            self.plugin.onStop()
        finally:
            shutil.rmtree(self.home, ignore_errors=True)

    # --- helpers ---
    def state(self):
        return self.plugin.AuthenticationData.state_machine

    def hb(self, n=1):
        for _ in range(n):
            self.plugin.onHeartbeat()

    def tokens_reply(self, status='200', data=None):
        if data is None:
            data = {'access_token': 'ACCESS-abcdefghijkl', 'refresh_token': REFRESH, 'id_token': IDTOK,
                    'expires_in': 3600, 'gcid': 'gcid1', 'scope': 'x'} if status == '200' else {'error': 'server_error'}
        self.plugin.onMessage(self.P.oauth2, {'Status': status, 'Data': json.dumps(data).encode()})

    def start_connected(self):
        """onStart, token refresh answered, MQTT CONNACK received."""
        self.plugin.onStart()
        self.tokens_reply('200')
        self.assertEqual(self.state(), self.A.DONE)
        client = fakemqtt.CLIENTS[-1]
        client.fake_connack(0)
        self.hb()
        return client

    @staticmethod
    def msg(data):
        return json.dumps({'vin': VIN, 'data': data}).encode()

    def unit(self, u):
        return self.plugin.Devices['BMW'].Units.get(u)

    def expire_id_token(self):
        self.P.tokens['id_token']['expires_at'] = datetime.now().isoformat()


class StartupTests(PluginTestCase):

    def test_refresh_at_start_and_mqtt_subscribe(self):
        self.plugin.onStart()
        self.assertTrue(DomoticzEx.SENT[-1][1]['URL'].endswith('/token'))
        self.tokens_reply('200')
        self.assertEqual(self.state(), self.A.DONE)
        client = fakemqtt.CLIENTS[-1]
        self.assertEqual(client.creds, ('gcid1', IDTOK))
        client.fake_connack(0)
        self.assertIn(f'gcid1/{VIN}', client.subscribed)

    def test_devices_created(self):
        self.plugin.onStart()
        units = self.plugin.Devices['BMW'].Units
        for u in (self.U.MILEAGE, self.U.DOORS, self.U.CAR, self.U.HOME, self.U.DRIVING, self.U.TIRE_PRESSURE_RR):
            self.assertIn(u, units)


class MqttDataTests(PluginTestCase):

    def test_message_updates_devices_on_next_heartbeat(self):
        client = self.start_connected()
        client.fake_message(self.msg({'vehicle.travelledDistance': {'value': 12345, 'unit': 'km'},
                                      'vehicle.cabin.door.status': {'value': 'LOCKED'}}))
        self.hb()
        self.assertEqual(self.unit(self.U.MILEAGE).sValue, '12345')
        self.assertEqual(self.unit(self.U.CAR).nValue, 0)

    def test_messages_during_device_updates_are_thread_safe(self):
        client = self.start_connected()
        stop = threading.Event()
        errors = []

        def flood():
            i = 0
            while not stop.is_set() and i < 20000:
                i += 1
                try:
                    client.on_message(client, None, fakemqtt.MQTTMessage('t', self.msg(
                        {f'vehicle.extra.k{i % 200}': {'value': i},
                         'vehicle.travelledDistance': {'value': 1000 + i, 'unit': 'km'}})))
                except Exception as e:      # pragma: no cover - reported below
                    errors.append(e)

        t = threading.Thread(target=flood)
        t.start()
        try:
            for _ in range(200):
                self.P.runAgainDeviceUpdate = 0
                self.hb()
        except Exception as e:
            errors.append(e)
        stop.set()
        t.join()
        self.assertEqual(errors, [])

    def test_unexpected_lock_value_does_not_crash(self):
        client = self.start_connected()
        client.fake_message(self.msg({'vehicle.cabin.door.status': {'value': 'PARTIALLY_SECURED'},
                                      'vehicle.travelledDistance': {'value': 777, 'unit': 'km'}}))
        self.hb()   # must not raise
        self.assertEqual(self.unit(self.U.MILEAGE).sValue, '777')

    def test_home_device(self):
        client = self.start_connected()
        client.fake_message(self.msg({LAT: {'value': 52.0}, LON: {'value': 5.0}}))
        self.hb()
        self.assertEqual(self.unit(self.U.HOME).nValue, 1)
        client.fake_message(self.msg({LAT: {'value': 52.5}, LON: {'value': 5.0}}))
        self.hb()
        self.assertEqual(self.unit(self.U.HOME).nValue, 0)

    def test_latitude_and_longitude_in_separate_messages(self):
        client = self.start_connected()
        client.fake_message(self.msg({LAT: {'value': 52.0}}))
        self.hb()
        client.fake_message(self.msg({LON: {'value': 5.0}}))
        self.hb()
        self.assertEqual(self.unit(self.U.HOME).nValue, 1)


    def test_arriving_home_switches_driving_off(self):
        client = self.start_connected()
        client.fake_message(self.msg({LAT: {'value': 52.5}, LON: {'value': 5.0},
                                      'vehicle.isMoving': {'value': True}}))
        self.hb()
        self.assertEqual(self.unit(self.U.HOME).nValue, 0)
        self.assertEqual(self.unit(self.U.DRIVING).nValue, 1)
        # Parked at home two minutes later: BMW sends the position, but no isMoving=false yet
        self.P.mov_handler.last_timestamp -= timedelta(minutes=2)
        client.fake_message(self.msg({LAT: {'value': 52.0}, LON: {'value': 5.0}}))
        self.P.runAgainDeviceUpdate = 0
        self.hb()
        self.assertEqual(self.unit(self.U.HOME).nValue, 1)
        self.assertEqual(self.unit(self.U.DRIVING).nValue, 0)

    def test_leaving_home_keeps_streamed_driving_on(self):
        client = self.start_connected()
        client.fake_message(self.msg({LAT: {'value': 52.0}, LON: {'value': 5.0}}))
        self.hb()
        client.fake_message(self.msg({LAT: {'value': 52.5}, LON: {'value': 5.0},
                                      'vehicle.isMoving': {'value': True}}))
        self.P.runAgainDeviceUpdate = 0
        self.hb()
        self.assertEqual(self.unit(self.U.HOME).nValue, 0)
        self.assertEqual(self.unit(self.U.DRIVING).nValue, 1)


    def test_location_without_is_moving_keeps_streamed_driving(self):
        client = self.start_connected()
        client.fake_message(self.msg({'vehicle.isMoving': {'value': True}}))
        self.hb()
        self.assertEqual(self.unit(self.U.DRIVING).nValue, 1)
        # Ten minutes later a position away from home, without a new isMoving value
        self.P.mov_handler.last_timestamp -= timedelta(minutes=10)
        client.fake_message(self.msg({LAT: {'value': 52.5}, LON: {'value': 5.0}}))
        self.P.runAgainDeviceUpdate = 0
        self.hb()
        self.assertEqual(self.unit(self.U.HOME).nValue, 0)
        self.assertEqual(self.unit(self.U.DRIVING).nValue, 1)

class MovementHandlerTests(PluginTestCase):

    def test_position_after_long_gap_is_not_moving(self):
        self.plugin.onStart()
        h = self.plugin.CarMovementHandler()
        t0 = datetime.now()
        h.process_new_data([52.5, 5.0], t0)
        # 20 km further, two hours later: the car has driven, but is parked now
        h.process_new_data([52.32, 5.0], t0 + timedelta(hours=2))
        self.assertFalse(h.is_currently_moving)

    def test_two_close_positions_with_speed_are_moving(self):
        self.plugin.onStart()
        h = self.plugin.CarMovementHandler()
        t0 = datetime.now()
        h.process_new_data([52.5, 5.0], t0)
        h.process_new_data([52.51, 5.0], t0 + timedelta(seconds=60))
        self.assertTrue(h.is_currently_moving)


class NoLocationTests(PluginTestCase):
    location = ''

    def test_missing_domoticz_location_does_not_crash(self):
        client = self.start_connected()
        client.fake_message(self.msg({LAT: {'value': 52.0}, LON: {'value': 5.0},
                                      'vehicle.travelledDistance': {'value': 5, 'unit': 'km'}}))
        self.hb()   # must not raise
        self.assertEqual(self.unit(self.U.MILEAGE).sValue, '5')
        self.assertTrue(any('No valid location' in m for l, m in DomoticzEx.LOG if l == 'E'))


class DrivingWorkaroundTests(PluginTestCase):
    keys = {VIN: {k: v for k, v in KEYS[VIN].items() if k != 'Driving'}}

    def test_driving_device_not_hidden_when_only_location_is_streamed(self):
        client = self.start_connected()
        client.fake_message(self.msg({LAT: {'value': 52.0}, LON: {'value': 5.0}}))
        self.hb()
        self.assertEqual(self.unit(self.U.DRIVING).Used, 1)


class TokenRefreshTests(PluginTestCase):

    def test_temporary_refresh_error_keeps_tokens(self):
        self.start_connected()
        self.expire_id_token()
        self.P.runAgainOAuth = 0
        self.hb()
        self.assertEqual(self.state(), self.A.REFRESH_TOKEN)
        self.tokens_reply('503')
        self.assertNotIn(self.state(), (self.A.OAUTH2, self.A.USER_INTERACTION))
        # retried a minute later
        sent = len(DomoticzEx.SENT)
        self.P.runAgainOAuth = 0
        self.hb()
        self.assertGreater(len(DomoticzEx.SENT), sent)

    def test_rejected_refresh_token_restarts_login(self):
        self.start_connected()
        self.expire_id_token()
        self.P.runAgainOAuth = 0
        self.hb()
        self.tokens_reply('400', {'error': 'invalid_grant'})
        self.assertIn(self.state(), (self.A.OAUTH2, self.A.USER_INTERACTION))
        self.assertTrue(DomoticzEx.SENT[-1][1]['URL'].endswith('/device/code'))

    def test_refresh_without_answer_is_retried(self):
        self.start_connected()
        self.plugin._OAUTH_PENDING_TIMEOUT_SEC = 0
        self.expire_id_token()
        self.P.runAgainOAuth = 0
        self.hb()                    # refresh sent, never answered
        sent = len(DomoticzEx.SENT)
        for _ in range(3):
            self.P.runAgainOAuth = 0
            self.hb()
        self.assertGreater(len(DomoticzEx.SENT), sent)
        self.tokens_reply('200')
        self.assertEqual(self.state(), self.A.DONE)


    def test_connection_error_during_refresh_keeps_mqtt(self):
        self.start_connected()
        self.assertTrue(self.P.mqtt_handler.is_mqtt_connected())
        self.expire_id_token()
        oauth2 = self.P.oauth2
        oauth2._connected = False
        oauth2.Connect = lambda: self.plugin.onConnect(oauth2, 1, 'DNS failure')
        for _ in range(2):
            self.P.runAgainOAuth = 0
            self.hb()
        self.assertTrue(self.P.mqtt_handler.is_mqtt_connected())
        self.assertNotIn(self.state(), (self.A.OAUTH2, self.A.USER_INTERACTION))

class MqttReconnectTests(PluginTestCase):

    def test_drop_reconnects_and_late_callback_keeps_new_client(self):
        old = self.start_connected()
        old.fake_drop(7)
        self.hb()
        self.P.runAgainOAuth = 0
        self.hb()
        new = fakemqtt.CLIENTS[-1]
        self.assertIsNot(new, old)
        self.assertIs(self.P.mqtt_handler.mqtt_client, new)
        old.fake_drop(7)             # late callback of the old client
        self.hb()
        self.assertIs(self.P.mqtt_handler.mqtt_client, new)

    def test_broker_refusal_waits_before_reconnect(self):
        self.plugin.onStart()
        self.tokens_reply('200')
        client = fakemqtt.CLIENTS[-1]
        client.fake_connack(131)
        self.hb()
        self.assertIsNone(self.P.mqtt_handler.mqtt_client)
        self.P.runAgainOAuth = 0
        self.hb()
        self.assertEqual(len(fakemqtt.CLIENTS), 1, 'no new connection during the back-off pause')

    def test_stuck_first_connection_is_restarted(self):
        self.plugin.onStart()
        self.tokens_reply('200')
        first = fakemqtt.CLIENTS[-1]          # never gets a CONNACK (eg. no network)
        self.P.mqtt_handler.connect_started_at = datetime.now() - timedelta(minutes=5)
        self.P.runAgainOAuth = 0
        self.hb()
        self.assertIsNot(fakemqtt.CLIENTS[-1], first)


    def _refuse_for(self, rc, minutes):
        """Refuse every new connection with rc for the given number of minutes."""
        client = self.start_connected()
        client.fake_connack(rc)
        refused = {id(client)}
        for _ in range(minutes):
            self.hb(6)
            if self.state() == self.A.REFRESH_TOKEN:
                self.tokens_reply('200')
            newest = fakemqtt.CLIENTS[-1]
            if id(newest) not in refused:
                refused.add(id(newest))
                newest.fake_connack(rc)
        return client

    def test_repeated_auth_refusal_backs_off(self):
        self._refuse_for(135, 10)
        # Without back-off this was a token refresh and a new connection every minute
        self.assertLessEqual(len(fakemqtt.CLIENTS), 2)

    def test_repeated_quota_refusal_backs_off(self):
        self._refuse_for(151, 10)
        self.assertLessEqual(len(fakemqtt.CLIENTS), 2)

    def test_refusal_is_handled_on_the_main_thread(self):
        client = self.start_connected()
        client.fake_connack(135)
        self.assertEqual(self.state(), self.A.DONE, 'paho thread must not change the state')
        self.hb()
        self.assertEqual(self.state(), self.A.ERROR)

class ApiTests(PluginTestCase):

    def test_quota_error_during_container_creation_does_not_hang(self):
        self.start_connected()
        self.plugin.APIData.state_machine = self.plugin.API.CREATE_CONTAINER
        self.plugin.onMessage(self.P.api, {'Status': '429', 'Data': json.dumps({'exveErrorId': 'CU-429'}).encode()})
        self.assertEqual(self.plugin.APIData.state_machine, self.plugin.API.ERROR)

    def test_unhandled_error_does_not_hang(self):
        self.start_connected()
        self.plugin.APIData.state_machine = self.plugin.API.DELETE_CONTAINER
        self.plugin.onMessage(self.P.api, {'Status': '500', 'Data': b'{}'})
        self.assertEqual(self.plugin.APIData.state_machine, self.plugin.API.ERROR)

    def test_unanswered_container_request_times_out(self):
        self.start_connected()
        self.plugin._API_PENDING_TIMEOUT_SEC = 0
        self.plugin.APIData.state_machine = self.plugin.API.CREATE_CONTAINER
        for _ in range(2):
            self.P.runAgainAPI = 0
            self.hb()
        self.assertNotEqual(self.plugin.APIData.state_machine, self.plugin.API.CREATE_CONTAINER)

    def test_container_creation_then_telematic_data(self):
        self.start_connected()
        self.P.api_handler._create_container()
        self.plugin.onMessage(self.P.api, {'Status': '201', 'Data': json.dumps({'containerId': 'c1'}).encode()})
        self.assertTrue(DomoticzEx.SENT[-1][1]['URL'].startswith(f'/customers/vehicles/{VIN}/telematicData'))


class LoggingTests(PluginTestCase):

    def test_no_secrets_in_debug_log(self):
        client = self.start_connected()
        client.fake_drop(135)
        self.hb()
        log = '\n'.join(m for l, m in DomoticzEx.LOG)
        self.assertNotIn(REFRESH, log)
        self.assertNotIn(IDTOK, log)


class PollingHandlerTests(PluginTestCase):

    def test_quota_spreads_calls_and_respects_minimum_interval(self):
        ph = self.plugin.PollingHandler(self.P)
        self.plugin.Parameters['Mode5'] = '30'
        for _ in range(10):
            ph.register_api_call()
        self.assertEqual(ph.used_quota, 10)
        self.assertGreaterEqual((ph.next_call_time - datetime.now()).total_seconds(), 30 * 60 - 5)

    def test_quota_exhausted(self):
        ph = self.plugin.PollingHandler(self.P)
        ph.set_quota_exhausted()
        self.assertEqual(ph.used_quota, ph.DAILY_QUOTA)
        self.assertGreater(ph.next_call_time, datetime.now() + timedelta(hours=20))


    def test_quota_history_saved_on_every_call(self):
        ph = self.plugin.PollingHandler(self.P)
        ph.register_api_call()
        ph.register_api_call()
        self.assertEqual(len(DomoticzEx.CONFIG['polling_handler']['timestamps']), 2)


class LowFindingsTests(PluginTestCase):

    def test_unused_device_hidden_once_and_can_be_switched_on_again(self):
        client = self.start_connected()
        windows = self.unit(self.U.WINDOWS)
        client.fake_message(self.msg({'vehicle.travelledDistance': {'value': 1, 'unit': 'km'}}))
        self.hb()
        self.assertEqual(windows.Used, 0)
        windows.Used = 1                 # user switches it on in Domoticz
        updates = windows.updates
        for i in range(3):
            client.fake_message(self.msg({'vehicle.travelledDistance': {'value': 2 + i, 'unit': 'km'}}))
            self.hb()
        self.assertEqual(windows.Used, 1)
        self.assertEqual(windows.updates, updates)

    def test_heartbeats_follow_the_domoticz_heartbeat(self):
        orig = DomoticzEx.Heartbeat
        try:
            DomoticzEx.Heartbeat = lambda v=None: 30
            self.assertEqual(self.plugin._heartbeats(5), 1)
            self.assertEqual(self.plugin._heartbeats(60), 2)
            self.assertEqual(self.plugin._heartbeats(61), 3)
            DomoticzEx.Heartbeat = lambda v=None: 10
            self.assertEqual(self.plugin._heartbeats(5), 1)
            self.assertEqual(self.plugin._heartbeats(60), 6)
        finally:
            DomoticzEx.Heartbeat = orig


class ToolsTests(unittest.TestCase):

    def test_dump_config_masks_secrets(self):
        import domoticzEx_tools
        DomoticzEx.LOG.clear()
        domoticzEx_tools.dump_config_to_log({'Password': 'pw123', 'Mode1': 'x'}, {})
        log = '\n'.join(m for l, m in DomoticzEx.LOG)
        self.assertNotIn('pw123', log)
        self.assertIn('Mode1: x', log)

    def test_smart_convert_string(self):
        from domoticzEx_tools import smart_convert_string
        self.assertEqual(smart_convert_string('3'), 3)
        self.assertEqual(smart_convert_string('3.5'), 3.5)
        self.assertIs(smart_convert_string('true'), True)
        self.assertEqual(smart_convert_string('LOCKED'), 'LOCKED')

    def test_get_distance(self):
        from domoticzEx_tools import get_distance
        self.assertAlmostEqual(get_distance((52.0, 5.0), (52.0, 5.0), 'm'), 0)
        self.assertAlmostEqual(get_distance((52.0, 5.0), (53.0, 5.0)), 111.2, delta=0.5)


if __name__ == '__main__':
    unittest.main()
