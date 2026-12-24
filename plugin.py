#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
BMW Python Plugin for Domoticz

This plugin integrates BMW vehicles with Domoticz home automation system.
It uses the offical BMW's API (CarData) and creates
corresponding devices in Domoticz.

Author: Filip Demaertelaere
Version: 5.4.1
License: MIT
"""
"""
<plugin key="Bmw" name="BMW CarData" author="Filip Demaertelaere" version="5.4.1" externallink="https://github.com/FilipDem/Domoticz-BMW-plugin">
    <description>
        <h2>BMW CarData Plugin</h2>
        <p>Version 5.4.1</p>
        <br/>
        <h2>Introduction</h2>
        <p>The BMW CarData plugin provides a robust and seamless integration of your BMW vehicle with the Domoticz home automation system, essentially transforming Domoticz into a comprehensive command center for your car.</p>
        <p>Upon successful configuration, the plugin automatically creates a suite of virtual devices within Domoticz. These devices represent key aspects of your BMW's status, including mileage, door and window lock states, fuel and electric range, charging status, tire pressure, climatization status, and the vehicle's real-time location and movement.</p>
        <p>To ensure optimal performance and security, this plugin requires a valid MyBMW account with corresponding credentials.</p>
        <p>It is important to note that this plugin is entirely dependent on the data made available by the BMW Open Data Platform. The BMW CarData plugin utilizes the Streaming API (MQTT-based) to retrieve vehicle information, meaning there is no periodic polling by the Domoticz API towards the BMW Open Data Platform. For detailed information, please refer to the official resource: <a href="https://bmw-cardata.bmwgroup.com/thirdparty/public/car-data/overview">https://bmw-cardata.bmwgroup.com/thirdparty/public/car-data/overview</a>.</p>
        <p>Keep in mind that no data is sent by the BMW Open Data Platform in streaming mode when not any event happens at car level.</p>
        <br/>
        <h2>= Activation of BMW CarData =</h2>
        <br/>
        <p style="color: yellow;">Read carefully the README file and follow each step carefully</p>
        <a href="https://github.com/FilipDem/Domoticz-BMW-plugin" target="_blank">via the GitHub-page og this plugin</a>
        <br/>
        <br/><h2>Configuration Parameters</h2>
        <p>The following parameters are required for initial plugin setup:</p>
        <ul>
            <li><b>BMW CarData Client_id</b>: The unique value obtained from the MyBMW portal after creating the CarData Client.</li>
            <li><b>Vehicle Identification Number (VIN)</b>: The full, 17-character VIN of your BMW vehicle, used to identify the specific car to monitor.</li>
            <li><b>Home radius (meters)</b>: The car counts as "home" when it is within this distance of the location set in Domoticz (Setup - Settings). Default 100.</li>
            <li><b>Update Interval (Minutes)</b>: Defines the maximum frequency (in minutes) at which the plugin will check for new data, provided information is made available by the BMW CarData service.</li>
            <li><b>Debug Level</b>: Sets the logging verbosity. Higher levels provide more diagnostic information for troubleshooting purposes.</li>
        </ul>
        <br/>
    </description>
    <params>
        <param field="Mode1" label="BMW CarData Client_id" width="200px" required="true" default=""/>
        <param field="Mode2" label="Vehicle Identification Number (VIN)" width="200px" required="true" default=""/>
        <param field="Mode3" label="Home radius (meters)" width="120px" required="false" default="100"/>
        <param field="Mode5" label="Min. Update Interval (Minutes)" width="120px" required="true" default="30"/>
        <param field="Mode6" label="Debug Level" width="120px">
            <options>
                <option label="None" value="0" default="true"/>
                <option label="Python Only" value="2"/>
                <option label="Basic Debugging" value="62"/>
                <option label="Basic+Messages" value="126"/>
                <option label="Queue" value="128"/>
                <option label="Connections Only" value="16"/>
                <option label="Connections+Queue" value="144"/>
                <option label="All" value="-1"/>
            </options>
        </param>
    </params>
</plugin>"""

import sys, os
sys.path.append(os.path.dirname(os.path.dirname(os.path.realpath(__file__))))
from enum import IntEnum, Enum, auto
import base64
import hashlib
import secrets
import urllib.parse
import json
import time
import queue
from typing import Any, Dict, List, Type, Union, Tuple
from datetime import datetime, timedelta
import paho.mqtt.client as mqtt

import DomoticzEx as Domoticz
from domoticzEx_tools import (
    DomoticzConstants, dump_config_to_log, update_device, get_unit,
    get_config_item_db, set_config_item_db, erase_config_item_db,
    get_device_n_value, smart_convert_string, timeout_device,
    get_distance, check_activity_units_and_timeout, touch_device
)

class UnitIdentifiers(IntEnum):
    """Enum defining unit identifiers for various BMW data points in Domoticz"""
    MILEAGE = auto()
    DOORS = auto()
    WINDOWS = auto()
    REMAIN_RANGE_TOTAL = auto()
    REMAIN_RANGE_ELEC = auto()
    CHARGING = auto()
    CHARGING_REMAINING = auto()
    BAT_LEVEL = auto()
    REMOTE_SERVICES = auto()
    CAR = auto()
    MILEAGE_COUNTER = auto()
    DRIVING = auto()
    HOME = auto()
    AC_LIMITS = auto()
    CHARGING_MODE = auto()
    CLIMATE = auto()
    TIRE_PRESSURE_FL = auto()
    TIRE_PRESSURE_FR = auto()
    TIRE_PRESSURE_RL = auto()
    TIRE_PRESSURE_RR = auto()

class Authenticate(IntEnum):
    """State machine during authentication"""
    INIT = auto()
    OAUTH2 = auto()
    USER_INTERACTION = auto()
    DONE = auto()
    ERROR = auto()
    REFRESH_TOKEN = auto()

class CarDataURLs(str, Enum):
    """Enum defining various BMW url points"""
    MQTT_HOST = 'customer.streaming-cardata.bmwgroup.com'
    MQTT_PORT = '9000'
    BMW_HOST = 'customer.bmwgroup.com'
    BMW_PORT = '443'
    API_HOST = 'api-cardata.bmwgroup.com'
    API_PORT = '443'
    API_VERSION = 'v1'
    DEVICE_CODE_URI = '/gcdm/oauth/device/code'
    TOKEN_URI = '/gcdm/oauth/token'
    CONTAINER_URI = '/customers/containers'
    GET_TELEMATICDATA_URI = '/customers/vehicles/{vin}/telematicData'

class AuthenticationData:
    """Store Authentication data (shared state)"""
    state_machine: int = Authenticate.INIT
    client_id: str = None
    vin: str = None
    code_verifier: str = None
    device_code: str = None
    expires_in: int = None
    interval: int = 10

class API(IntEnum):
    """State machine during authentication"""
    CREATE_CONTAINER = auto()
    DELETE_CONTAINER = auto()
    GET_CONTAINER = auto()
    ERROR = auto()

class APIData:
    """Store API data (shared state)"""
    state_machine: int = API.GET_CONTAINER
    container_id: Dict[str, Any] = None

# Default image for devices
_IMAGE = 'Bmw'

# Streaming key filename
_STREAMING_KEY_FILE = 'Bmw_keys_streaming.json'

# Filename to indicate to reset quota
_RESET_FILE = 'hardware_reset.txt'

# Time (seconds) an authentication or container request may stay unanswered
_OAUTH_PENDING_TIMEOUT_SEC = 120
_API_PENDING_TIMEOUT_SEC = 600

def _mask(secret: Any) -> str:
    """Show only the last 6 characters of a token/password for the log."""
    if isinstance(secret, dict):
        return str({k: (_mask(v) if k == 'token' else v) for k, v in secret.items()})
    text = str(secret or '')
    return f'...{text[-6:]}' if len(text) > 6 else '***'

def _heartbeats(seconds: float) -> int:
    """Number of heartbeats (at least 1) that covers the given number of seconds,
    whatever heartbeat interval Domoticz uses."""
    heartbeat = Domoticz.Heartbeat() or 10
    return max(1, -(-int(seconds) // int(heartbeat)))

class CarMovementHandler:
    """Detects if the car is currently moving based on location and time stamps."""
    VELOCITY_THRESHOLD_MPS = 2
    STOP_TIME_THRESHOLD_SEC = 360
  
    def __init__(self) -> None:
        # State variables to store the last known coordinates and time
        self.last_coord: Union[List[float], None] = None
        self.last_timestamp: datetime = datetime.now()
        
        # State variables for the "Time-in-Stop" filter
        self.stop_start_time: Union[datetime, None] = datetime.now()
        self.is_currently_moving: bool = False # True/False state for final output
        self.velocity: float = 0.0

    def process_new_data(self, location: List[float], current_timestamp_sec: datetime) -> str:
        """
        Main function to process a new set of coordinates.
        Determines movement status using a velocity and stop-time threshold.
        """
        
        # Calculate Delta Distance and Delta Time
        delta_t: float = (current_timestamp_sec - self.last_timestamp).total_seconds()
        
        # Skip if no new coordinates
        if len(location) != 2:
            if delta_t >= self.STOP_TIME_THRESHOLD_SEC:
                self.is_currently_moving = False
            return f"NO UPDATE (since {delta_t}s)"

        # Initialize the first point if it doesn't exist
        if self.last_coord is None:
            self.last_coord = location
            self.last_timestamp = current_timestamp_sec
            return "INITIALIZING" # Assume moving or unknown initially

        # Prevent division by zero if timestamps are identical (or too close)
        if delta_t < 2: 
            return "MOVEMENT_STATUS_SAME" # Not enough time passed to measure movement

        # A position after a long silence says nothing about the speed now: BMW often only
        # sends a position when the car is parked. Averaging over hours would report
        # "moving" for a car that just parked, so treat it as a stop instead.
        if delta_t >= self.STOP_TIME_THRESHOLD_SEC:
            self.last_coord = location
            self.last_timestamp = current_timestamp_sec
            self.mark_parked(current_timestamp_sec)
            return "STOPPED (New position after a long gap)"
        Domoticz.Debug(f'Calculate distance with last location {self.last_coord} and current location {location}')
        delta_d: float = get_distance(self.last_coord, location, unit='m')

        # Calculate Velocity
        self.velocity = delta_d / delta_t # Meters per second (MPS)
        Domoticz.Debug(f'delta_t={delta_t}; delta_d={delta_d}; self.velocity={self.velocity}')

        # Update state for the next cycle
        self.last_coord = location
        self.last_timestamp = current_timestamp_sec

        # Apply the Movement Logic and Time-in-Stop Filter
        if self.velocity > self.VELOCITY_THRESHOLD_MPS:
            # Car is actively moving (e.g., driving on a road)
            self.stop_start_time = None  # Reset the stop timer
            self.is_currently_moving = True
            return "MOVING (Active Driving)"
        else:
            # Car is not moving fast enough (stopped at light, traffic, or parked)
            if self.stop_start_time is None:
                # First time detecting a stop - start the timer
                self.stop_start_time = current_timestamp_sec
                self.is_currently_moving = True # Still considered 'moving' in the sense of being in traffic/a temporary stop
                return "MOVING (Traffic/Red Light - Timer Started)"
            else:
                # Check how long the car has been "stopped" (below threshold)
                time_in_stop: float = (current_timestamp_sec - self.stop_start_time).total_seconds()
                if time_in_stop >= self.STOP_TIME_THRESHOLD_SEC:
                    # Car has been stationary long enough to be considered NOT MOVING/PARKED
                    self.is_currently_moving = False
                    return "STOPPED (Final Destination/Parked)"
                else:
                    # Still within the temporary stop window (Red light/Traffic Jam)
                    # For the user, this should still be considered "Moving" or "In Transit"
                    self.is_currently_moving = True
                    return "MOVING (Traffic Jam/Long Red Light)"

    def mark_parked(self, timestamp: datetime) -> None:
        """Mark the car as parked, e.g. when it arrives home."""
        self.is_currently_moving = False
        self.velocity = 0.0
        self.stop_start_time = timestamp - timedelta(seconds=self.STOP_TIME_THRESHOLD_SEC)

class PollingHandler:
    """Manages the API polling quota using a sliding 24-hour window."""
    DAILY_QUOTA = 50
    RESERVED_CALLS = 5
    # The sliding window duration in seconds (24 hours)
    WINDOW_SIZE_SEC = 86400 

    def __init__(self, parent_plugin: Any) -> None:
        """Initializes the Polling Manager."""
        self.parent = parent_plugin
        # Store timestamps of calls made in the last 24 hours
        self._timestamps: List[float] = []
        self._next_api_call_time: datetime = datetime.now()
        
    def load_state(self) -> None:
        """Loads persistent state. If empty, estimates today's usage to prevent API bans."""

        state = get_config_item_db(key='polling_handler', default={})
        self._timestamps = state.get('timestamps', [])

        if not self._timestamps:
            # COLD START: We have no history. Let's estimate usage to be safe.
            # We assume we already used the 'fair share' for the time passed today.
            now = time.time()
            seconds_since_midnight = (datetime.now() - datetime.now().replace(hour=0, minute=0, second=0)).total_seconds()
            
            # Calculate how many calls 'should' have been made by now
            fair_share_count = int((seconds_since_midnight / 86400) * (self.DAILY_QUOTA - self.RESERVED_CALLS))
            
            # Generate dummy timestamps spread over the past hours of today
            for i in range(fair_share_count):
                # Spread them backwards from now
                offset = (i + 1) * (seconds_since_midnight / max(1, fair_share_count))
                self._timestamps.append(now - offset)
            
            Domoticz.Status(f"Cold plugin start: estimated {fair_share_count} API calls already made today to stay safe.")

        self._prune_old_timestamps()
        self._calculate_next_time_call(force_update=True)

        if len(self._timestamps):
            oldest_str = datetime.fromtimestamp(self._timestamps[0]).strftime('%Y-%m-%d %H:%M')
            newest_str = datetime.fromtimestamp(self._timestamps[-1]).strftime('%Y-%m-%d %H:%M')
            next_call_str = self._next_api_call_time.strftime('%Y-%m-%d %H:%M')
            Domoticz.Status(f'Quota information restored from database: {len(self._timestamps)} API calls registered (oldest at {oldest_str} - newest at {newest_str}); next telematic API call scheduled at {next_call_str}.')
        else:
            next_call_str = self._next_api_call_time.strftime('%Y-%m-%d %H:%M')
            Domoticz.Status(f'Quota information restored from database: no API calls registered; next telematic API call scheduled at {next_call_str}.')

    def _save_state(self) -> None:
        """Internal method to save timestamps to the Domoticz database."""
        set_config_item_db(key='polling_handler', value={'timestamps': self._timestamps})

    def save_state(self) -> None:
        """Public method to save state on plugin stop."""
        self._save_state()

    def set_quota_exhausted(self) -> None:
        """
        Force the internal state to 'exhausted' if the BMW API returns a quota error.
        This syncs our plugin with the actual server state.
        """
        now = time.time()
        current_count = len(self._timestamps)
        needed_to_fill = self.DAILY_QUOTA - current_count
        
        if needed_to_fill > 0:
            # Fill the list with timestamps from 'now'
            # This ensures we wait until these dummy timestamps start dropping out of the 24h window
            for _ in range(needed_to_fill):
                self._timestamps.append(now)
            self._timestamps.sort() # Ensure they are in order
            self._calculate_next_time_call(force_update=True)
            self._save_state()

            Domoticz.Debug("BMW API reported quota exhausted. Internal state synchronized to MAX. "
                           f"Next call attempt at: {self._next_api_call_time}")

    def _prune_old_timestamps(self) -> None:
        """Removes timestamps that are older than the 24-hour window."""
        cutoff = time.time() - self.WINDOW_SIZE_SEC
        self._timestamps = sorted([ts for ts in self._timestamps if ts > cutoff])

    def register_api_call(self) -> None:
        """Registers a new API call and updates the schedule."""
        self._prune_old_timestamps()
        self._timestamps.append(time.time())
        self._calculate_next_time_call(force_update=True)
        # Saved straight away so a crash or kill does not lose the quota history
        self._save_state()

        Domoticz.Debug(f"API call registered. {len(self._timestamps)} calls in window. "
                       f"Next call: {self._next_api_call_time}")

    def register_mqtt_update(self) -> None:
        """Postpones the next call because fresh data was received via MQTT."""
        self._prune_old_timestamps()
        self._calculate_next_time_call(force_update=True)

        Domoticz.Debug(f"MQTT update received. Next API call postponed to {self._next_api_call_time}")

    @property
    def next_call_time(self) -> datetime:
        """Returns the scheduled next call time without recalculating."""
        return self._next_api_call_time

    @property
    def used_quota(self) -> int:
        """Returns the number of calls made in the last 24 hours."""
        self._prune_old_timestamps()
        return len(self._timestamps)

    @property
    def get_quota_list(self) -> List[str]:
        """Returns the list of registered API timestamps."""
        return [datetime.fromtimestamp(apiDatim).strftime('%Y-%m-%d %H:%M') for apiDatim in self._timestamps]

    def update_possible_budget(self) -> None:
        self._prune_old_timestamps()
        self._calculate_next_time_call(force_update= False)       

    def _calculate_next_time_call(self, force_update: bool = False) -> None:
        """
        Calculates the next polling time. 
        If we have quota left, we spread the REMAINING calls over the REMAINING time 
        until the 'oldest' calls start dropping out of the 24h window.
        force_update=True: Always resets the timer (use after API call or MQTT).
        force_update=False: Only updates if a new slot opens up earlier (use in Heartbeat).
        """
        now_ts = time.time()

        # --- SAFETY LOCK ---
        # If we are in a regular update (not forced) and the timer has already 
        # expired, we stop calculating. This prevents the "race condition" where 
        # the timer keeps moving forward just as the heartbeat wants to trigger it.
        if not force_update and self._next_api_call_time <= datetime.fromtimestamp(now_ts):
            return
        
        # --- BUDGET CALCULATION ---
        used = len(self._timestamps)
        available = self.DAILY_QUOTA - used
        to_spread = max(0, available - self.RESERVED_CALLS)

        # Minimum interval defined by user (e.g., 5 or 10 minutes)
        min_interval_sec = int(Parameters.get('Mode5', 60)) * 60
        
        if to_spread > 0:
            # 1. Determine the 'active' period. 
            # We look at the time until the oldest call in our list is 24h old.
            # This is the time we have to 'fill' with our remaining calls.
            if self._timestamps:
                # How long until the OLDEST call drops out
                time_until_reset = (self._timestamps[0] + self.WINDOW_SIZE_SEC) - now_ts
                
                # If we have a lot of budget left, don't cram it 
                # into a tiny window. Ensure we spread it over at least 
                # a fair portion of the day.
                # We calculate a 'fair' window: (remaining calls / total quota) * 24h
                min_spread_window = (to_spread / (self.DAILY_QUOTA - self.RESERVED_CALLS)) * self.WINDOW_SIZE_SEC
                
                # Use the LARGEST of the two windows to calculate interval
                effective_window = max(time_until_reset, min_spread_window)

            else:
                effective_window = self.WINDOW_SIZE_SEC

            # 2. Calculate dynamic interval
            dynamic_interval = effective_window // to_spread
            
            # 3. Apply constraints
            # This allows the interval to shrink (go faster) if we have many calls left,
            # but never faster than the user-defined min_interval_sec.
            interval_sec = max(min_interval_sec, dynamic_interval)
            potential_time = datetime.now() + timedelta(seconds=interval_sec)
        
        elif self._timestamps:
            # AUTOMATIC BUDGET EXHAUSTED: Even if available > 0, we are at the reserve limit.
            # We MUST wait until the oldest call drops out of the window to free up a non-reserved slot.
            reset_at_ts = self._timestamps[0] + self.WINDOW_SIZE_SEC
            potential_time = datetime.fromtimestamp(reset_at_ts)
            
            # Safety: If for some reason the reset time is in the past, don't stall
            if potential_time <= datetime.now():
                potential_time = datetime.now() + timedelta(seconds=min_interval_sec)            

        else:
            # Should not happen with sliding window, but as a safety fallback:
            interval_sec = max(min_interval_sec, 3600)
            potential_time = datetime.now() + timedelta(seconds=interval_sec)

        # Apply update logic to prevent time drifting
        if ( force_update or 
             self._next_api_call_time <= datetime.now() or 
             potential_time < self._next_api_call_time ):
            self._next_api_call_time = potential_time
        
class MqttClientHandler:
    """
    Handles all MQTT logic for connecting to the BMW CarData streaming service.
    Requires access to parent's state variables for tokens, data storage, and control flow.
    """
    CONNECT_STUCK_SEC = 120 # A connection attempt without result after this time is restarted
    MQTT_KEEP_ALIVE = 45 # I found out by testing that BMW disconnects after 60 seconds if no keep_alive received.
    THROTTLE_INTERVAL_SEC = 10 # Throttle timer from mqtt messages
    RECONNECTION_PAUSE_TIME_MIN = 15
    BROKER_ERROR_BACKOFF_MIN = (5, 10, 15) # Pause after 1st, 2nd and 3rd (and further) consecutive broker refusals
    BROKER_ERROR_HINT_COUNT = 8 # After this many consecutive refusals, suggest checking the client-ID in the portal
    MQTT_MAX_INTERVAL_EXPECTED_MESSAGES = 3600*24
    MQTT_LOG = {16:'DEBUG', 1:'INFO', 2:'NOTICE', 8:'ERROR', 4:'WARNING'}
    
    def __init__(
        self, 
        parent_plugin: Any
        ) -> None:
        """Initializes the MQTT handler with a reference to the main plugin."""
        self.parent = parent_plugin
        self.mqtt_client: Union[mqtt.Client, None] = None
        self.time_last_message_received: datetime = datetime(1, 1, 1, 0, 0, 0) # Used for throttling
        self.time_next_connect_after_critical_disconnect = None
        self.connection_errors: int = 0
        self.broker_errors: int = 0 # Consecutive CONNACK refusals by the BMW CarData broker
        self.connect_started_at: Union[datetime, None] = None
        # Paho callbacks run in the paho network thread. They never touch the plugin
        # state directly: messages and clean-up requests go through this queue and are
        # handled by process_events() in onHeartbeat (main thread).
        self.events: queue.Queue = queue.Queue()

    def is_mqtt_active(self) -> bool:
        """ Check if there was MQTT activity during the last time period """
        now: datetime = datetime.now()
        delta: int = (now - self.time_last_message_received).total_seconds()
        if delta < self.MQTT_MAX_INTERVAL_EXPECTED_MESSAGES:
            return True
        if 0 < delta % self.MQTT_MAX_INTERVAL_EXPECTED_MESSAGES < 60:
            if self.time_last_message_received > datetime(1, 1, 1, 0, 0, 0):
                Domoticz.Status(f'No BMW MQTT CarData information was received since {self.time_last_message_received} (OAUTH2 internal state={AuthenticationData.state_machine}; MQTT Connected: {self.is_mqtt_connected()})!')
        return False

    def is_mqtt_connected(self) -> bool:
        """Returns the status of the MQTT connection."""
        if self.mqtt_client and self.mqtt_client.is_connected():
            return True
        return False
        
    def connect_mqtt(
        self
        ) -> bool:
        """
        Connect to MQTT broker for streaming using the Paho client.
        Requires authenticated tokens from the parent plugin.
        """

        # Still connected; do nothing
        if self.is_mqtt_connected():
            return True

        # Check if there is already a connection in progress
        if self.mqtt_client is not None:
            if self.connect_started_at and (datetime.now() - self.connect_started_at).total_seconds() > self.CONNECT_STUCK_SEC:
                # Eg. no network at boot: paho would only retry after 10-30 minutes
                Domoticz.Debug(f"MQTT connection attempt without result since {self.connect_started_at}: restarting it.")
                self.disconnect_mqtt()
            else:
                Domoticz.Debug("MQTT connection attempt already in progress, skipping this heartbeat cycle.")
                return False

        # No MQTT credentials available; finish first authentication process
        if AuthenticationData.state_machine != Authenticate.DONE:
            Domoticz.Debug('MQTT cannot start because of none-complete authentication.')
            return False

        # Wait a period of time to make new connections if necessary.
        Domoticz.Debug(f'self.time_next_connect_after_critical_disconnect={self.time_next_connect_after_critical_disconnect}.')
        if self.time_next_connect_after_critical_disconnect:
            if datetime.now() < self.time_next_connect_after_critical_disconnect:
                Domoticz.Debug(f'Wait to connect to MQTT due to errors. Next connection at {self.time_next_connect_after_critical_disconnect}.')
                return False
            else:
                self.time_next_connect_after_critical_disconnect = None

        # Get username and password
        if 'id_token' not in self.parent.tokens:
            Domoticz.Debug('MQTT cannot start yet: no ID token available (refresh pending).')
            return False
        try:
            Domoticz.Debug(f"Getting mqtt password from id_token {_mask(self.parent.tokens['id_token'])}.")
            id_token: str = self.parent.tokens['id_token']['token']
            username: str = self.parent.auth_handler.mqtt_username
        except (ValueError, KeyError) as e:
            Domoticz.Error(f"Error getting BMW CarData MQTT credentials: {e}")
            return False

        # Start MQTT connection
        Domoticz.Debug('Starting MQTT...')
        self.mqtt_client = mqtt.Client(
            client_id=username,
            protocol=mqtt.MQTTv5,
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        )
        self.mqtt_client.on_connect = self.onMqttConnect
        self.mqtt_client.on_message = self.onMqttMessage
        self.mqtt_client.on_subscribe = self.onMqttSubscribe
        self.mqtt_client.on_disconnect = self.onMqttDisconnect
        self.mqtt_client.on_log = self.onMqttLog
        self.mqtt_client.on_connect_fail = self.onMqttConnectFail

        self.mqtt_client.tls_set()
        self.mqtt_client.username_pw_set(username, id_token)
        # Paho only retries by itself while the first connection is not yet made; after a
        # disconnect the loop is stopped and the heartbeat reconnects (see CONNECT_STUCK_SEC).
        self.mqtt_client.reconnect_delay_set(min_delay=600, max_delay=1800)

        if self.parent.loggingLevel == 0: 
            self.mqtt_client.disable_logger()
        else:
            self.mqtt_client.enable_logger(logger=None)
            Domoticz.Debug('MQTT Debug information activated.')

        try:
            connect_properties = mqtt.Properties(mqtt.PacketTypes.CONNECT)
            connect_properties.SessionExpiryInterval = 3600
            Domoticz.Debug(f'Set up connection to MQTT broker with username {username} and password {_mask(id_token)} (keep_alive={self.MQTT_KEEP_ALIVE}s)...')
            self.mqtt_client.connect_async(CarDataURLs.MQTT_HOST, int(CarDataURLs.MQTT_PORT), keepalive=self.MQTT_KEEP_ALIVE, clean_start=False, properties=connect_properties)
            Domoticz.Debug('Start MQTT client loop...')
            self.mqtt_client.loop_start()
            self.connect_started_at = datetime.now()
            return True

        except Exception as e:
            # The counter is only reset by a successful connection (onMqttConnect)
            self.connection_errors += 1
            self.disconnect_mqtt()
            if self.connection_errors > 3:
                self.time_next_connect_after_critical_disconnect = datetime.now() + timedelta(minutes=self.RECONNECTION_PAUSE_TIME_MIN)
                Domoticz.Error(f"Error #{self.connection_errors} connecting to BMW CarData MQTT broker: {e}. Waiting {self.RECONNECTION_PAUSE_TIME_MIN} minutes to reconnect until {self.time_next_connect_after_critical_disconnect}.")
            else:
                Domoticz.Debug(f"Error #{self.connection_errors} connecting to BMW CarData MQTT broker: {e}.")
            return False

    def disconnect_mqtt(
        self, 
        reconnect: bool=False
        ) -> None:
        """Disconnects from the MQTT broker and optionally attempts an immediate reconnect."""

        Domoticz.Debug(f'Call disconnect_mqtt() with reconnect={reconnect}...')

        # Create a local reference to the client object.
        # This prevents the object from becoming None mid-execution if another thread 
        # (like an error handler) clears self.mqtt_client.
        client = getattr(self, 'mqtt_client', None)
        
        if client is not None:
            try:
                # If the client is in a reconnection loop (e.g., bad credentials),
                # loop_stop() is mandatory to kill the background thread.
                if not client.is_connected():
                    Domoticz.Debug("MQTT not connected, forcing loop_stop to kill background threads.")
                    client.loop_stop()
                else:
                    # There is an active connection
                    client.disconnect()         # 1. Initiate disconnect first. This signals the network thread to send the DISCONNECT packet and start running the onMqttDisconnect callback.
                    time.sleep(0.2)             # 2. Wait briefly. This gives the background thread time to process the disconnect and fire the onMqttDisconnect callback
                    client.loop_stop()          # 3. Explicitly stop the background loop thread. This call blocks and waits for the thread to fully exit (join), ensuring synchronous cleanup and preventing the Python interpreter shutdown race condition.
                
                # Crucial: Give Python interpreter time to free up thread resources
                time.sleep(0.5)
            except Exception as e:
                Domoticz.Error(f"Error during MQTT disconnect: {e}")
            finally:
                # Only clear the reference if no newer client was created meanwhile
                if self.mqtt_client is client:
                    self.mqtt_client = None
                    self.connect_started_at = None

        if reconnect:
            # Short pause
            time.sleep(1.0)
            self.connect_mqtt()

    def _request_cleanup(self, client: mqtt.Client) -> None:
        """Called from the paho thread: stop that client's loop and let the main thread clean up."""
        try:
            client.loop_stop()   # From the paho thread this only flags the loop to end
        except Exception:
            pass
        self.events.put(('cleanup', client))

    def process_events(self) -> bool:
        """
        Main thread (onHeartbeat): apply what the paho thread queued.
        Returns True when new vehicle data was merged into bmwData.
        """
        new_data = False
        # Only what is queued now: a busy stream can never keep the heartbeat busy
        for _ in range(self.events.qsize()):
            try:
                event = self.events.get_nowait()
            except queue.Empty:
                break
            kind = event[0]
            if kind == 'data':
                _, vin, data = event
                self.parent.bmwData.setdefault(vin, {}).update(data)
                new_data = True
            elif kind == 'mqtt_update':
                self.parent.polling_handler.register_mqtt_update()
            elif kind == 'connected':
                self.connection_errors = 0
                self.connect_started_at = None
                if self.broker_errors:
                    Domoticz.Status(f'BMW CarData MQTT connection restored after {self.broker_errors} refused connection attempt(s).')
                    self.broker_errors = 0
            elif kind == 'refused':
                _, rc, reason_string = event
                self._handle_refusal(rc, reason_string)
            elif kind == 'cleanup':
                _, client = event
                if self.mqtt_client is client:
                    self.disconnect_mqtt()
        return new_data

    def onMqttConnectFail(self, client: mqtt.Client, userdata: Dict[str, Any]) -> None:
        """MQTT callback when the (first) connection attempt fails (eg. no network)."""
        Domoticz.Debug('MQTT connection attempt failed; will retry at the next heartbeat.')
        self._request_cleanup(client)

    def onMqttConnect(
        self, 
        client: mqtt.Client, 
        userdata: Dict[str, Any], 
        flags: Dict[str, int], 
        rc: int, 
        properties: mqtt.Properties
        ) -> None:
        """MQTT connection callback. Subscribes to necessary topics upon successful connection."""

        # Success
        if rc == 0:
            Domoticz.Debug(f'Connected to MQTT broker successfully with userdata: {userdata} - flags: {flags} - rc: {rc} - properties: {properties}')
            # Counters are reset on the main thread (process_events)
            self.events.put(('connected',))

            if hasattr(flags, 'session_present') and flags.session_present:
                Domoticz.Debug('Subscriptions were kept by BMW CarData MQTT broker: no need to resubscribe!')
            else:
                topic: str = f'{self.parent.auth_handler.mqtt_username}/{AuthenticationData.vin}'
                client.subscribe(topic, qos=1)
                Domoticz.Debug(f'Request to subscribe to topic: {topic} with QoS 1')

                wildcard_topic: str = f'{self.parent.auth_handler.mqtt_username}/+'
                client.subscribe(wildcard_topic, qos=1)
                Domoticz.Debug(f'Request to subscribe to wildcard topic: {wildcard_topic} with QoS 1')

            expires_at: datetime = datetime.fromisoformat(self.parent.tokens['id_token']['expires_at'])
            time_until_expiry: timedelta = expires_at - datetime.now()
            Domoticz.Debug(f'ID token expires in: {time_until_expiry}')

        else:
            # Refused by the broker. Handled on the main thread (process_events): the paho
            # thread never changes the plugin state. Then stop this client.
            reason_string = getattr(properties, 'ReasonString', None) if properties else None
            self.events.put(('refused', rc, reason_string))
            self._request_cleanup(client)

    def _handle_refusal(self, rc: Any, reason_string: Union[str, None]) -> None:
        """Main thread: the broker refused the connection. Always wait before reconnecting."""
        self.broker_errors += 1
        pause_min: int = self.BROKER_ERROR_BACKOFF_MIN[min(self.broker_errors, len(self.BROKER_ERROR_BACKOFF_MIN)) - 1]
        self.time_next_connect_after_critical_disconnect = datetime.now() + timedelta(minutes=pause_min)
        rc_value = getattr(rc, 'value', rc)
        until: str = f'{self.time_next_connect_after_critical_disconnect:%Y-%m-%d %H:%M:%S}'

        # Bad username/password or not authorized: get fresh tokens (once), then wait the pause
        if rc_value in (134, 135):
            Domoticz.Error(f'BMW CarData MQTT connection error ({rc}): refreshing tokens, reconnecting after {pause_min} minutes ({until}).')
            AuthenticationData.state_machine = Authenticate.ERROR
            return

        # Quota exceeded: new tokens do not help, only waiting does
        if rc_value == 151:
            Domoticz.Error(f'BMW CarData MQTT quota exceeded ({rc}): waiting {pause_min} minutes to reconnect until {until}.')
            return

        # Another reason (e.g. 131 'Implementation specific error'). This is mostly a
        # temporary problem at the BMW side: retry sooner and back off on repeated refusals.
        log_msg: str = (f"BMW CarData MQTT broker refused connection #{self.broker_errors} ({rc}, code {rc_value}"
                        f"{f' - {reason_string}' if reason_string else ''}). "
                        f"Waiting {pause_min} minutes to reconnect until {until}. "
                        f"Additional token information: {self.parent.auth_handler.tokens_expiry}.")
        if self.broker_errors == 1:
            # A single refusal is usually a temporary BMW server issue; only escalate when it repeats
            Domoticz.Status(f'{log_msg} Probably a temporary BMW server problem.')
        else:
            Domoticz.Error(log_msg)
        if self.broker_errors == self.BROKER_ERROR_HINT_COUNT:
            Domoticz.Error('BMW CarData MQTT broker keeps refusing the connection. If this persists for hours, create a new client-ID in the BMW/Mini CarData portal and update the plugin settings.')

    def onMqttMessage(self, 
        client: mqtt.Client,
        userdata: Dict[str, Any], 
        msg: mqtt.MQTTMessage
        ) -> None:
        """MQTT message callback. Parses and stores received data into the plugin's state."""

        try:
            data: Dict[str, Any] = json.loads(msg.payload.decode())
            Domoticz.Debug(f'Received message on {msg.topic}: {data}')
            
            # This callback runs in the paho thread: the data is handed to the main
            # thread (process_events in onHeartbeat), which merges it into bmwData
            # and updates the devices on that same heartbeat.
            vin: str = data.get('vin')
            if vin and data.get('data'):
                self.events.put(('data', vin, dict(data['data'])))

            # Throttled Registration of MQTT update
            now = datetime.now()
            if (now - self.time_last_message_received).total_seconds() > self.THROTTLE_INTERVAL_SEC:
                self.time_last_message_received = now
                self.events.put(('mqtt_update',))

        except json.JSONDecodeError:
            Domoticz.Debug(f'Received non-JSON message: {msg.payload.decode()}')
        except Exception as e:
            Domoticz.Debug(f'Error processing message: {e}')

    def onMqttSubscribe(
        self, 
        client: mqtt.Client, 
        userdata: Dict[str, Any], 
        mid: int, 
        reason_codes: List[int], 
        properties: mqtt.Properties
        ) -> None:
        """MQTT subscription callback. Logs the broker's acknowledgment of subscription request."""

        for i, rc in enumerate(reason_codes):
            Domoticz.Debug(f'Subscription confirmed - Topic {i}: {rc}')

    def onMqttDisconnect(
        self, 
        client: mqtt.Client, 
        userdata: Dict[str, Any], 
        flags: Dict[str, int], 
        rc: int, 
        properties: mqtt.Properties
        ) -> None:
        """MQTT disconnect callback. Handles clean disconnects and token expiration detection."""

        # Check for clean disconnect (rc=0) 
        if rc == 0:
            Domoticz.Debug(f'Normal disconnection from MQTT broker ({rc}).')
        # Disconnect due to keep alive timout
        elif rc == 141:
            Domoticz.Debug(f'Disconnection from MQTT broker due to keep-alive mechanism: {rc}.')
        # Bad username/password, Not authorized
        elif rc in (134, 135):
            Domoticz.Debug(f'Disconnection from MQTT broker ({rc}): possible token expiration - checking token validity...')
            if self.parent.auth_handler._is_token_expired('id_token'):
                Domoticz.Debug('ID token has expired, will refresh on next connection attempt')
        else:
            ReasonString = None
            ServerReference = None
            if properties:
                if hasattr(properties, 'ReasonString'):
                    ReasonString = properties.ReasonString
                if hasattr(properties, 'ServerReference'):
                    ServerReference = properties.ServerReference
            Domoticz.Debug(f'Unexpected disconnection from MQTT broker: {rc} ({ReasonString} - {ServerReference}).')

        # Clean up on the main thread (mqtt_client set to None) so the heartbeat reconnects
        self._request_cleanup(client)

    def onMqttLog(
        self,
        client: mqtt.Client,
        userdata: Dict[str, Any],
        level: int,
        buf: str
        ) -> None:
        """MQTT Log callback. Handles the logging at MQTT level."""

        Domoticz.Debug(f"*** MQTT-LOG - Level {self.MQTT_LOG.get(level, 'UNKNOWN')} *** - {buf}")

class OAuth2Handler:
    """Handles the entire OAuth2 Device Code Flow, token management, and authentication state."""

    def __init__(self, parent_plugin: Any) -> None:
        """Initializes the OAuth2 handler with a reference to the main plugin."""
        self.parent = parent_plugin
    
    def on_connect(self) -> None:
        """Callback from BasePlugin when the OAuth2 connection is established."""
        Domoticz.Debug('OAuth2 connection successful.')
        self.authenticate()

    def handle_message(self, data: Dict[str, Any]) -> None:
        """Routes message responses from the OAuth2 connection based on the current state machine."""
        
        status: Union[str, None] = data.get('Status', None)
        try:
            response_data: Dict[str, Any] = json.loads(data['Data'])
        except (KeyError, json.JSONDecodeError):
            if AuthenticationData.state_machine == Authenticate.REFRESH_TOKEN:
                # Eg. an HTML error page of a BMW gateway: the refresh token itself is fine
                self.refresh_failed_temporarily(f'invalid response ({status})')
                return
            Domoticz.Status(f"OAuth2 (internal state={AuthenticationData.state_machine}) response data invalid and neglected ({status}).")
            AuthenticationData.state_machine = Authenticate.ERROR
            return

        if AuthenticationData.state_machine == Authenticate.OAUTH2:
            if status == '200':
                AuthenticationData.state_machine = Authenticate.USER_INTERACTION
                self.authenticate(response_data)
            else:
                Domoticz.Error(f"Error during authentication ({status}): {response_data}.")
                AuthenticationData.state_machine = Authenticate.ERROR
                
        elif AuthenticationData.state_machine == Authenticate.USER_INTERACTION:
            if status == '200':
                self.parent.oauth2.Disconnect()
                self._store_tokens(response_data)
                AuthenticationData.state_machine = Authenticate.DONE
                Domoticz.Status('BMW CarData Authentication successful! Starting BMW CarData MQTT connection...')
                if self.parent.mqtt_handler.is_mqtt_connected():
                    Domoticz.Debug('Already connected to BMW CarData MQTT... Disconnect and reconnect!')
                    self.parent.mqtt_handler.disconnect_mqtt(reconnect=True)
                else:
                    Domoticz.Debug('Not yet connected to BMW CarData MQTT... Start new connection!')
                    self.parent.mqtt_handler.connect_mqtt()
                self.parent.runAgainOAuth = DomoticzConstants.MINUTE
            elif status in ['400', '401', '403']:
                error: str = response_data.get('error', '')
                if error == 'authorization_pending':
                    self.parent.runAgainOAuth = _heartbeats(AuthenticationData.interval)
                elif error == 'slow_down':
                    AuthenticationData.interval += Domoticz.Heartbeat()
                    Domoticz.Debug('Request to slow down polling!')
                    self.parent.runAgainOAuth = _heartbeats(AuthenticationData.interval)
                elif error == 'expired_token':
                    Domoticz.Error('BMW CarData Authentication was not completed in the browser in due time.')
                    AuthenticationData.state_machine = Authenticate.ERROR
                elif error == 'access_denied':
                    Domoticz.Error('BMW CarData Authentication was denied.')
                    AuthenticationData.state_machine = Authenticate.ERROR
                else:
                    Domoticz.Error(f'BMW CarData Authentication error ({status}): {error}')
                    AuthenticationData.state_machine = Authenticate.ERROR
            else:
                Domoticz.Error(f'BMW CarData Authentication Unexpected response ({status}): {response_data}')
                AuthenticationData.state_machine = Authenticate.ERROR

        elif AuthenticationData.state_machine == Authenticate.REFRESH_TOKEN:
            if status == '200':
                self.parent.oauth2.Disconnect()
                AuthenticationData.state_machine = Authenticate.DONE
                self._store_tokens(response_data)
                Domoticz.Debug(f'Tokens refreshed successfully; reconnect MQTT... - tokens info: {self.tokens_expiry}')
                if self.parent.mqtt_handler.is_mqtt_connected():
                    Domoticz.Debug('Already connected to BMW CarData MQTT... Disconnect and reconnect!')
                    self.parent.mqtt_handler.disconnect_mqtt(reconnect=True)
                else:
                    Domoticz.Debug('Not yet connected to BMW CarData MQTT... Start new connection!')
                    self.parent.mqtt_handler.connect_mqtt()
                self.parent.runAgainOAuth = DomoticzConstants.MINUTE
            elif status in ('400', '401'):
                # Refresh token rejected (eg. invalid_grant): a new login in the browser is required
                Domoticz.Status(f"BMW CarData refresh token rejected ({status}: {response_data.get('error', '')}). Restarting authentication...")
                AuthenticationData.state_machine = Authenticate.OAUTH2
                self.authenticate()
            else:
                # Temporary problem (5xx, rate limit, ...): keep the tokens and retry later
                self.refresh_failed_temporarily(f"{status}: {response_data.get('error', response_data)}")

    def refresh_failed_temporarily(self, reason: str) -> None:
        """A token refresh failed for a temporary reason: keep the refresh token and retry in a minute."""
        Domoticz.Status(f'BMW CarData token refresh failed temporarily ({reason}); retrying in 1 minute.')
        if self.parent.oauth2.Connected():
            self.parent.oauth2.Disconnect()
        # DONE with an expiring/missing id_token: the heartbeat calls _ensure_valid_id_token() again
        AuthenticationData.state_machine = Authenticate.DONE
        self.parent.runAgainOAuth = DomoticzConstants.MINUTE

    def authenticate(self, data: Dict[str, Any]=None) -> bool:
        """Perform OAuth2 Device Code Flow authentication based on current state."""

        if not ( self.parent.oauth2.Connected() or self.parent.oauth2.Connecting() ):
            Domoticz.Debug('Not connected to OAUTH2 authentication server: reconnecting...')
            self.parent.oauth2.Connect()
            return False

        if AuthenticationData.state_machine == Authenticate.INIT:
            # Check for existing refresh tokens on startup
            if self._load_tokens():
                Domoticz.Debug('Tokens found, checking validity and refreshing if needed.')
                self._ensure_valid_id_token(force_update=True)
                return True
            else:
                Domoticz.Debug('Token refresh failed, proceeding with new authentication...')
                AuthenticationData.state_machine = Authenticate.OAUTH2

        if AuthenticationData.state_machine == Authenticate.OAUTH2:
            Domoticz.Debug('Starting OAuth2 Device Code Flow authentication...')

            # Step 1: Generate PKCE pair
            AuthenticationData.code_verifier, code_challenge = self._generate_pkce_pair()

            # Step 2: Request device and user codes
            device_code_data: Dict[str, str] = {
                'client_id': AuthenticationData.client_id,
                'response_type': 'device_code',
                'scope': 'authenticate_user openid cardata:streaming:read cardata:api:read',
                'code_challenge': code_challenge,
                'code_challenge_method': 'S256'
            }
            headers: Dict[str, str] = {
                'Host': CarDataURLs.BMW_HOST,
                'Accept': 'application/json',
                'Content-Type': 'application/x-www-form-urlencoded'
            }
            self.parent.oauth2.Send( {'Verb':'POST', 'URL':CarDataURLs.DEVICE_CODE_URI, 'Data':urllib.parse.urlencode(device_code_data), 'Headers':headers} )

        if AuthenticationData.state_machine == Authenticate.USER_INTERACTION:
            if data:
                # Display user instructions (first time in this state)
                user_code: str = data['user_code']
                AuthenticationData.device_code = data['device_code']
                verification_uri_complete: str = data.get('verification_uri_complete', '')
                if not verification_uri_complete:
                    verification_uri_complete = f"{data['verification_uri']}?user_code={user_code}"
                AuthenticationData.expires_in = data['expires_in']
                AuthenticationData.interval = data.get('interval', Domoticz.Heartbeat())

                text: str = '\n' + '=' * 60
                text += '\nBMW CarData Authentication Required'
                text += '\n' + '=' * 60
                text += f'\nUser Code: {user_code}'
                text += f'\nPlease visit: {verification_uri_complete}'
                text += f"\nComplete the authentication in your browser before {(datetime.now() + timedelta(seconds=AuthenticationData.expires_in)).strftime('%H:%M:%S')}..."
                text += '\n' + '=' * 60

                Domoticz.Status(text)
                self.parent.runAgainOAuth = _heartbeats(AuthenticationData.interval)
            else:
                # Poll for tokens
                Domoticz.Debug('Polling for the user action to get the tokens.')
                token_data: Dict[str, str] = {
                    'client_id': AuthenticationData.client_id,
                    'device_code': AuthenticationData.device_code,
                    'grant_type': 'urn:ietf:params:oauth:grant-type:device_code',
                    'code_verifier': AuthenticationData.code_verifier
                }
                headers: Dict[str, str] = {
                    'Host': CarDataURLs.BMW_HOST,
                    'Accept': 'application/json',
                    'Content-Type': 'application/x-www-form-urlencoded'
                }
                self.parent.oauth2.Send( {'Verb':'POST', 'URL':CarDataURLs.TOKEN_URI, 'Data':urllib.parse.urlencode(token_data), 'Headers':headers} )
                self.parent.runAgainOAuth = _heartbeats(AuthenticationData.interval)

        if AuthenticationData.state_machine == Authenticate.REFRESH_TOKEN:
            # Request token refresh
            refresh_data: Dict[str, str] = {
                'grant_type': 'refresh_token',
                'refresh_token': self.parent.tokens['refresh_token']['token'],
                'client_id': AuthenticationData.client_id
            }
            headers: Dict[str, str] = {
                'Content-Type': 'application/x-www-form-urlencoded',
                'Host': CarDataURLs.BMW_HOST
            }
            self.parent.oauth2.Send( {'Verb':'POST', 'URL':CarDataURLs.TOKEN_URI, 'Data':urllib.parse.urlencode(refresh_data), 'Headers':headers} )

        return True

    def _generate_pkce_pair(self) -> Tuple[str, str]:
        """Generate PKCE code verifier and code challenge."""

        code_verifier: str = (
            base64.urlsafe_b64encode(secrets.token_bytes(32))
            .decode("utf-8")
            .rstrip("=")
        )

        code_challenge: str = (
            base64.urlsafe_b64encode(
                hashlib.sha256(code_verifier.encode("utf-8")).digest()
            )
            .decode("utf-8")
            .rstrip("=")
        )

        return code_verifier, code_challenge

    def _store_tokens(self, tokens: Dict[str, Any]) -> None:
        """Store tokens and calculate their expiration timestamps."""

        now: datetime = datetime.now()

        # Store access token (in memory only, not persisted)
        if 'access_token' in tokens:
            expires_in: int = tokens.get('expires_in', 3600)
            self.parent.tokens['access_token'] = {
                'token': tokens['access_token'],
                'expires_at': (now + timedelta(seconds=expires_in)).isoformat(),
                'type': tokens.get('token_type', 'Bearer')
            }

        # Store refresh token (persisted for future use)
        if 'refresh_token' in tokens:
            self.parent.tokens['refresh_token'] = {
                'token': tokens['refresh_token'],
                'expires_at': (now + timedelta(seconds=1209600)).isoformat()  # 2 weeks
            }

        # Store ID token (in memory only, not persisted)
        if 'id_token' in tokens:
            expires_in: int = tokens.get('expires_in', 3600)
            self.parent.tokens['id_token'] = {
                'token': tokens['id_token'],
                'expires_at': (now + timedelta(seconds=expires_in)).isoformat()
            }

        # Store other data
        if 'gcid' in tokens:
            self.parent.tokens['gcid'] = tokens['gcid']
        if "scope" in tokens:
            self.parent.tokens['scope'] = tokens['scope']

        self._save_tokens_selective()

    @property
    def tokens_expiry(self) -> str:
        """Get the token informaton (without secret values) as string for debug purpose."""
        tokens: str = (f"access_token expiry: {self.parent.tokens.get('access_token', {}).get('expires_at', None)} - "
                       f"refresh_token expiry: {self.parent.tokens.get('refresh_token', {}).get('expires_at', None)} - "
                       f"id_token expiry: {self.parent.tokens.get('id_token', {}).get('expires_at', None)}")
        return tokens

    def _check_refresh_token(self) -> bool:
        """Check the refresh token validity."""

        if 'refresh_token' not in self.parent.tokens:
            Domoticz.Debug('No refresh token available')
            return False
        else:
            if self._is_token_expired('refresh_token'):
                Domoticz.Debug('Refresh token available but expired')
                return False

        return True

    def _ensure_valid_id_token(self, force_update: bool=False) -> None:
        """Checks ID token validity and triggers refresh or re-authentication if necessary."""

        if self._is_token_expired('id_token') or force_update:
            if self._check_refresh_token():
                Domoticz.Debug(f'Forced update ({force_update}) and/or ID token expired, refreshing using refresh token...')
                AuthenticationData.state_machine = Authenticate.REFRESH_TOKEN
            else:
                Domoticz.Debug('ID token expired and cannot refresh, need new authentication')
                AuthenticationData.state_machine = Authenticate.OAUTH2
            self.authenticate()
        else:
            Domoticz.Debug(f"ID token still valid until {self.parent.tokens['id_token']['expires_at']}.")

    def _save_tokens_selective(self) -> None:
        """Saves only persistent tokens (refresh token, gcid) to the Domoticz database."""

        persistent_tokens: Dict[str, Any] = {}
        persistent_tokens['client_id'] = AuthenticationData.client_id
        if 'refresh_token' in self.parent.tokens:
            persistent_tokens['refresh_token'] = self.parent.tokens['refresh_token']
        if 'gcid' in self.parent.tokens:
            persistent_tokens['gcid'] = self.parent.tokens['gcid']
        if 'scope' in self.parent.tokens:
            persistent_tokens['scope'] = self.parent.tokens['scope']

        Domoticz.Debug(f"Tokens stored to database (refresh token {_mask(persistent_tokens.get('refresh_token'))}).")
        set_config_item_db(key='tokens', value=persistent_tokens)

    def _load_tokens(self) -> bool:
        """Loads persistent tokens from the Domoticz database."""

        self.parent.tokens = get_config_item_db(key='tokens', default={})
        if self.parent.tokens:
            Domoticz.Debug(f"Tokens loaded from database (refresh token {_mask(self.parent.tokens.get('refresh_token'))}).")
            if self.parent.tokens.get('client_id', '') != AuthenticationData.client_id:
                Domoticz.Debug('Client_id changed: tokens from database do not correspond and will be erased!')
                return False
            return True

        Domoticz.Debug('Tokens not loaded from database.')
        return False

    def _is_token_expired(self, token_key: str) -> bool:
        """Checks if a given token is expired or within the 8-minute pre-expiration window."""

        if token_key not in self.parent.tokens or 'expires_at' not in self.parent.tokens[token_key]:
            return True

        expires_at: datetime = datetime.fromisoformat(self.parent.tokens[token_key]['expires_at'])
        return datetime.now() + timedelta(minutes=10) >= expires_at

    @property
    def mqtt_username(self) -> str:
        """Get MQTT username (GCID) from stored tokens. Raises ValueError if not available."""

        if 'gcid' in self.parent.tokens:
            return self.parent.tokens['gcid']
        raise ValueError('GCID not available - authentication required')

class CarDataAPIHandler:
    """Handles communication for the BMW CarData API (container creation and telematic polling)."""

    def __init__(self, parent_plugin: Any) -> None:
        """Initializes the API handler with a reference to the main plugin."""
        self.parent = parent_plugin
        self.streaming_key_hash: str = '' # Stored when reading the JSON file...

    def handle_message(self, data: Dict[str, Any]) -> None:
        """Routes message responses from the API connection based on the response status."""
        
        status: Union[str, None] = data.get('Status', None)
        response_data: Dict[str, Any] = {}
        try:
            if 'Data' in data:
                response_data = json.loads(data['Data'])
        except (KeyError, json.JSONDecodeError):
            Domoticz.Debug(f"API response data invalid: {data}")

        # Correct answer on TelematicData
        if response_data and APIData.state_machine == API.GET_CONTAINER and status == '200':
            Domoticz.Debug(f"Telematic data received: {response_data}")
            telematicData: Dict[str, Any] = response_data.get('telematicData', {})
            
            # Merge received data into the plugin's main data structure
            vin: str = AuthenticationData.vin
            if vin in self.parent.bmwData:
                self.parent.bmwData[vin].update(telematicData)
            else:
                self.parent.bmwData[vin] = telematicData
            
            self.parent.api.Disconnect()

        # Successful container creation
        elif response_data and APIData.state_machine == API.CREATE_CONTAINER and status == '201':
            container: Dict[str, Any] = response_data
            container_keys: Dict[str] = container.pop('technicalDescriptors', None)
            container['hashContainerKeys'] = self.streaming_key_hash
            set_config_item_db(key='container', value=container)
            APIData.container_id = container
            Domoticz.Status(f'New container with BMW CarData keys created: {container} supporting the following CarData keys: {container_keys}.')
            # Get telematic data based on the new container
            self._get_telematic_data()

        # Correct answer on container deletion
        # status 208 and CU-122 is returned when containter is already set for deletion
        # Answer does not return any JSON data
        # status 404: container does not exist (anymore), so it counts as deleted
        elif APIData.state_machine == API.DELETE_CONTAINER and status in ('204', '208', '404'):
            erase_config_item_db(key='container')
            APIData.container_id = None
            # Create new container
            self._create_container()
    
        # Application error is raised when the daily rate limit has been reached
        # exveErrorId="CU-429"; exveErrorMsg="API rate limit reached"
        elif response_data and status == '429':
            if response_data.get('exveErrorId', None) == 'CU-429':
                Domoticz.Status(f'BMW CarData API messages received that quota is fully exhausted; overruling internal state ({self.parent.polling_handler.used_quota} API calls made last 24h).')
                self.parent.polling_handler.set_quota_exhausted()
            # Restart from the container check at the next allowed poll (also when
            # the quota error came during container creation/deletion)
            APIData.state_machine = API.ERROR

        # Application error is raised when there is no access to the container
        # exveErrorId="CU-105"; exveErrorMsg="No permission for specified containerId"; exveNote="This application error is raised when access to the containerId used is not permitted. Reasons are that the containerId is not allocated to the user or it does not exist. Use the GET /customers/containers endpoint to retrieve the identifier."
        elif response_data and status == '403':
            if response_data.get('exveErrorId', None) == 'CU-105':
                Domoticz.Status(f"BMW CarData API messages indicates problem with BMW CarData container access ({response_data.get('exveErrorMsg', None)}). Creating a new container...")
                # Create new container
                self._create_container()
            else:
                Domoticz.Error(f"BMW CarData API access denied (403): [{response_data.get('exveErrorId', '')}] {response_data.get('exveErrorMsg', '')}")
                APIData.state_machine = API.ERROR

        # Errors not specifically handled
        else:
            error_id  = response_data.get('exveErrorId',  status)  if response_data else status
            error_msg = response_data.get('exveErrorMsg', 'Unknown error') if response_data else 'Unknown error'
            error_note = response_data.get('exveNote', '') if response_data else ''
            log_msg = f"BMW CarData API Error (rc={status} - internal state={APIData.state_machine}): [{error_id}] {error_msg}"
            if error_note:
                log_msg += f" - {error_note}"
            # Server side errors (e.g. 502 Bad Gateway from the BMW gateway) are temporary; the next poll will retry
            if status in ('500', '502', '503', '504'):
                Domoticz.Status(f"{log_msg} - temporary BMW server error, will retry at next poll")
            else:
                Domoticz.Error(log_msg)
            # Never stay stuck in CREATE/DELETE_CONTAINER: the next allowed poll starts
            # again with the container check (poll_telematic_data)
            APIData.state_machine = API.ERROR

    def poll_telematic_data(self) -> bool:
        """Checks for the container ID and either creates it or requests telematic data."""
        
        # Load container ID if not in memory
        if not APIData.container_id:
            APIData.container_id = get_config_item_db(key='container', default={})
            if not APIData.container_id:
                # If still no ID, create the container
                self._create_container()
                return False

        # Verify if the streaming keys have changed and an update of the container is required
        Domoticz.Debug(f"self.streaming_key_hash={self.streaming_key_hash} - APIData.container_id.get('hashContainerKeys', 0)={APIData.container_id.get('hashContainerKeys', 0)}")
        if self.streaming_key_hash != APIData.container_id.get('hashContainerKeys', ''):
            self.parent.bmwData[AuthenticationData.vin] = {}
            Domoticz.Status(f"Information in configuration file {_STREAMING_KEY_FILE} (hash={self.streaming_key_hash}) does not match "
                            f"BMW CarData Container (ContainerId={APIData.container_id.get('containerId', None)}; "
                            f"hash={APIData.container_id.get('hashContainerKeys', None)}). A new BMW CarData Container will be created...")
            self._delete_container()
            return False

        # Request telematic data if container ID is available
        self._get_telematic_data()
        return True

    def get_all_streaming_keys(self) -> List[str]:
        """Reads all unique streaming keys from the configuration file for the API container."""
        
        container_keys: List[str] = []

        # Iterate over the values in the dictionary (parent.streamingKeys)
        for value in self.parent.streamingKeys.values():
            if isinstance(value, str):
                container_keys.append(value)
            elif isinstance(value, list):
                container_keys.extend(value)

        sorted_key_string: str = str(tuple(sorted(set(container_keys))))
        self.streaming_key_hash = hashlib.sha256(sorted_key_string.encode('utf-8')).hexdigest()
        Domoticz.Debug(f'Elements for the container are (hash={self.streaming_key_hash}): {sorted_key_string}')
        
        return container_keys

    def _create_container(self) -> None:
        """Sends an HTTP POST request to the BMW API to create a CarData container."""

        APIData.state_machine = API.CREATE_CONTAINER

        container_keys: List[str] = self.get_all_streaming_keys()
        if container_keys:

            container_data: Dict[str, Any] = {
                'name': AuthenticationData.vin,
                'purpose': 'Telemetry',
                'technicalDescriptors': container_keys
            }

            headers: Dict[str, str] = {
                'Host': CarDataURLs.API_HOST,
                'Authorization': f"Bearer {self.parent.tokens['access_token']['token']}",
                'x-version': CarDataURLs.API_VERSION,
                'Accept': 'application/json',
                'Content-Type': 'application/json'
            }

            Domoticz.Debug('Create container with all known streaming keys.')
            self.parent.api.Send( {'Verb':'POST', 'URL':CarDataURLs.CONTAINER_URI, 'Data':json.dumps(container_data), 'Headers':headers} )

            # Register this as a successful API call
            self.parent.polling_handler.register_api_call()
        else:
            Domoticz.Error(f'No BMW CarData keys found in {_STREAMING_KEY_FILE} for VIN {AuthenticationData.vin}: no container can be created.')
            APIData.state_machine = API.ERROR

    def _delete_container(self) -> None:
        """Sends an HTTP DELETE request to the BMW API to delete a CarData container."""

        APIData.state_machine = API.DELETE_CONTAINER

        del_container_id = APIData.container_id.get('containerId', None)

        if del_container_id:
            headers: Dict[str, str] = {
                'Host': CarDataURLs.API_HOST,
                'Authorization': f"Bearer {self.parent.tokens['access_token']['token']}",
                'x-version': CarDataURLs.API_VERSION,
                'Accept': 'application/json'
            }

            Domoticz.Debug(f'Delete container {del_container_id}.')
            self.parent.api.Send( {'Verb':'DELETE', 'URL':f"{CarDataURLs.CONTAINER_URI.value}/{del_container_id}", 'Headers':headers} )

            # Register this as a successful API call
            self.parent.polling_handler.register_api_call()
        else:
            # Nothing to delete: forget the stored container and create a new one
            erase_config_item_db(key='container')
            APIData.container_id = None
            self._create_container()

    def _get_telematic_data(self) -> None:
        """Sends an HTTP GET request to retrieve the latest telematic data for the vehicle."""

        APIData.state_machine = API.GET_CONTAINER

        headers: Dict[str, str] = {
            'Host': CarDataURLs.API_HOST,
            'Authorization': f"Bearer {self.parent.tokens['access_token']['token']}",
            'x-version': CarDataURLs.API_VERSION,
            'Accept': 'application/json'
        }

        Domoticz.Debug('Send request for telematic data.')
        self.parent.api.Send( {'Verb':'GET', 'URL':f"{CarDataURLs.GET_TELEMATICDATA_URI.format(vin=AuthenticationData.vin)}?containerId={APIData.container_id['containerId']}", 'Headers':headers} )

        # Register this as a successful API call
        self.parent.polling_handler.register_api_call()


################################################################################
# Start Plugin
################################################################################
class BasePlugin:
    """
    Main plugin class and orchestrator for the BMW Domoticz integration.
    Handles Domoticz callbacks and delegates tasks to handler classes.
    """

    def __init__(self):
        """Initializes plugin state and handler classes."""
        self.runAgainOAuth: int = 0
        self.runAgainAPI: int = 0
        self.runAgainDeviceUpdate: int = 0
        self.Stop: bool = False
        self.loggingLevel: int = 0
        self.tokens: Dict[str, Any] = {}
        self.bmwData: Dict[str, Any] = {}
        self.streamingKeys: Dict[str, Any] = {}
        self.streamingKeysDatim: float = 0.0
        self.home_point: Union[Tuple[float, float], None] = None
        # Units hidden by _hide_unused() during this run
        self._hidden_units: set = set()
        # Since when the OAuth2/API state machines wait for an answer (see onHeartbeat)
        self.oauth_pending: Tuple[Any, Union[datetime, None]] = (None, None)
        self.api_pending: Tuple[Any, Union[datetime, None]] = (None, None)

        # Initialize Handlers
        self.mov_handler: CarMovementHandler = CarMovementHandler()
        # Last known latitude/longitude. BMW can send them in separate messages,
        # so each half is kept until the other one arrives.
        self.location_cache: List[Union[float, None]] = [None, None]
        self.mqtt_handler: MqttClientHandler = MqttClientHandler(self) 
        self.auth_handler: OAuth2Handler = OAuth2Handler(self)
        self.api_handler: CarDataAPIHandler = CarDataAPIHandler(self)
        self.polling_handler: PollingHandler = PollingHandler(self)

        # Connection objects (initialized in onStart)
        self.oauth2: Union[Domoticz.Connection, None] = None
        self.api: Union[Domoticz.Connection, None] = None

    def onStart(self) -> None:
        """Called by Domoticz when the plugin starts. Initializes configuration and connections."""
        Domoticz.Debug('onStart called')

        # Debugging
        if Parameters["Mode6"] != '0':
            self.loggingLevel = int(Parameters["Mode6"])
            try:
                Domoticz.Debugging(self.loggingLevel)
                dump_config_to_log(Parameters, Devices)
            except:
                pass

        # Check if plugin hardware settings needs to be reset
        if os.path.exists(f"{Parameters['HomeFolder']}{_RESET_FILE}"):
            Domoticz.Status(f"File {_RESET_FILE} detected: resetting the following hardware settings of the plugin: {get_config_item_db()}")
            erase_config_item_db()
            os.remove(f"{Parameters['HomeFolder']}{_RESET_FILE}")
        
        # Create the BMW image if not present
        if _IMAGE not in Images:
            Domoticz.Image(f'{_IMAGE}.zip').Create()

        # Create devices
        self.create_devices()

        # Home location (Setup - Settings) for the Home device
        try:
            home_loc: List[str] = Settings['Location'].split(';')
            self.home_point = (float(home_loc[0]), float(home_loc[1]))
        except (KeyError, IndexError, ValueError):
            self.home_point = None
            Domoticz.Error('No valid location set in Domoticz (Setup - Settings - Location): the Home device is not updated.')

        # Get CarData client_id and vin
        AuthenticationData.client_id = Parameters["Mode1"]
        AuthenticationData.vin = Parameters["Mode2"]

        # Get Smart Polling info
        self.polling_handler.load_state()

        # Set up connections
        self.oauth2 = Domoticz.Connection(
                Name='OAuth2', 
                Transport='TCP/IP',
                Protocol='HTTPS', 
                Address=CarDataURLs.BMW_HOST, 
                Port=CarDataURLs.BMW_PORT
            )
        self.api = Domoticz.Connection(
                Name='API', 
                Transport='TCP/IP',
                Protocol='HTTPS', 
                Address=CarDataURLs.API_HOST, 
                Port=CarDataURLs.API_PORT
            )

        # Initial Authentication attempt
        AuthenticationData.state_machine = Authenticate.INIT
        self.auth_handler.authenticate()

        # Read key streaming file
        self._read_streaming_keys_file()

        # Update interval of devices
        self.runAgainDeviceUpdate = DomoticzConstants.MINUTE

        # Timeout devices
        timeout_device(Devices)

    def onStop(self) -> None:
        """Called by Domoticz when the plugin stops. Cleans up connections."""
        Domoticz.Debug('onStop called')
        self.Stop = True

        # Save the PollingHandler state only upon plugin stop
        polling = getattr(self, 'polling_handler', None)
        if polling is not None:
            try:
                polling.save_state()
            except Exception as e:
                Domoticz.Error(f"Error saving state during onStop: {e}")

        # Safely stop MQTT via the handler.
        # Using getattr ensures we don't crash if mqtt_handler wasn't initialized.
        handler = getattr(self, 'mqtt_handler', None)
        if handler is not None:
            try:
                handler.disconnect_mqtt(reconnect=False)
            except Exception as e:
                Domoticz.Error(f"Error calling disconnect_mqtt during onStop: {e}")

        # Disconnections
        oauth2 = getattr(self, 'oauth2', None)
        if oauth2 and oauth2.Connected():
            oauth2.Disconnect()
        api = getattr(self, 'api', None)
        if api and api.Connected():
            api.Disconnect()

        # Crash-safe waiting loop
        # We use a 5-second timeout instead of 20 (Domoticz shutdown is often faster than 20s)
        end_time = datetime.now() + timedelta(seconds=5)
        
        while datetime.now() < end_time:
            # Check all statuses safely using local references or getattr
            mqtt_connected = handler.is_mqtt_connected() if handler is not None else False
            oauth_connected = oauth2.Connected() if oauth2 else False
            api_connected = api.Connected() if api else False

            if not mqtt_connected and not oauth_connected and not api_connected:
                Domoticz.Debug("All connections closed successfully.")
                break
                
            Domoticz.Debug(f'Waiting for disconnections: MQTT:{mqtt_connected}, OAuth2:{oauth_connected}, API:{api_connected}')
            time.sleep(0.2)

    def onConnect(self, Connection: Domoticz.Connection, Status: int, Description: str) -> None:
        """Called when a connection attempt completes. Routes success to the relevant handler."""
        if self.Stop: return
        Domoticz.Debug(f'onConnect called with status {Status} - {Connection.Name}')

        if Connection == self.oauth2:
            if Status == 0:
                self.auth_handler.on_connect()
            elif AuthenticationData.state_machine == Authenticate.REFRESH_TOKEN:
                # Routine refresh: keep the tokens and a still working MQTT connection
                self.auth_handler.refresh_failed_temporarily(f'connection error: {Description}')
            else:
                Domoticz.Debug(f'OAuth2 connection error ({Description}). Trying again in 1 minute...')
                AuthenticationData.state_machine = Authenticate.ERROR
                self.runAgainOAuth = DomoticzConstants.MINUTE
        
        elif Connection == self.api:
            if Status == 0:
                self.api_handler.poll_telematic_data()
            else:
                Domoticz.Debug(f'API connection error ({Description}). Trying again in 5 minutes...')

    def onCommand(self, DeviceID: int, Unit: int, Command: str, Level: int, Color: str) -> None:
        """Called when a Domoticz device associated with the plugin is controlled."""
        if self.Stop: return
        Domoticz.Debug('onCommand called for DeviceID/Unit: {}/{} - Parameter: {} - Level: {}'.format(DeviceID, Unit, Command, Level))

    def onDisconnect(self, Connection: Domoticz.Connection) -> None:
        """Called when a connection is disconnected."""
        Domoticz.Debug(f'onDisconnect called {Connection.Name}')

    def onMessage(self, Connection: Domoticz.Connection, Data: Dict[str, Any]) -> None:
        """Called when data is received on a Domoticz connection. Routes messages to the correct handler."""
        if self.Stop: return

        if Connection == self.oauth2:
            self.auth_handler.handle_message(Data)
        elif Connection == self.api:
            self.api_handler.handle_message(Data)

    def onHeartbeat(self) -> None:
        """Called periodically by Domoticz. Handles scheduling and state machine progression."""
        if self.Stop: return

        # Apply what the paho (MQTT) thread received; new data updates the devices now
        if self.mqtt_handler.process_events():
            self.runAgainDeviceUpdate = 0

        self.runAgainOAuth -= 1
        if self.runAgainOAuth <= 0:
            if AuthenticationData.state_machine == Authenticate.USER_INTERACTION:
                # Polling waiting for user interaction
                self.auth_handler.authenticate()
            elif AuthenticationData.state_machine == Authenticate.ERROR:
                if self.mqtt_handler.is_mqtt_connected():
                    self.mqtt_handler.disconnect_mqtt()
                # Restart authentication in cause of error
                AuthenticationData.state_machine = Authenticate.INIT
                self.auth_handler.authenticate()
            elif AuthenticationData.state_machine == Authenticate.DONE:
                # Monitor and refresh tokens as needed.
                self.auth_handler._ensure_valid_id_token()
                # Ensure MQTT connection
                self.mqtt_handler.connect_mqtt()
                self.mqtt_handler.is_mqtt_active()
                self.runAgainOAuth = DomoticzConstants.MINUTE
            else:
                # INIT, OAUTH2 or REFRESH_TOKEN: a request is on its way. Without an answer
                # (connection closed, BMW outage) the state machine would wait forever.
                self._check_oauth_pending()
                self.runAgainOAuth = DomoticzConstants.MINUTE

        self.runAgainDeviceUpdate -= 1
        if self.runAgainDeviceUpdate <= 0:
            Domoticz.Debug(f'Status BMW(s): {self.bmwData}')

            # Read bmw keys streaming file if change was detected
            try:
                if self.streamingKeysDatim != os.path.getmtime(f"{Parameters['HomeFolder']}{_STREAMING_KEY_FILE}"):
                    Domoticz.Debug(f'Reading updated file {_STREAMING_KEY_FILE}.')
                    self._read_streaming_keys_file()
            except:
                pass
            new_location = self._consume_location()
            self.workaround_driving(new_location) # Workaround to deduct if vehicle is driving or not
            self.update_devices(new_location)
            check_activity_units_and_timeout(Devices, 7200)
            self.runAgainDeviceUpdate = DomoticzConstants.MINUTE

        if AuthenticationData.state_machine == Authenticate.DONE:
            self.runAgainAPI -= 1
            if self.runAgainAPI <= 0:
                self._check_api_pending()
                Domoticz.Debug(f'Total API calls last 24h: {self.polling_handler.used_quota}/{self.polling_handler.DAILY_QUOTA}. Next API call at {self.polling_handler.next_call_time}.')
                # Don't do anything if we are still busy with container management (creating/deleting)
                if APIData.state_machine == API.GET_CONTAINER or APIData.state_machine == API.ERROR:
                    # This will now safely check if budget opened up without pushing the time forward
                    self.polling_handler.update_possible_budget()
                    # Check if it is time to do an API call to get telematic data, taking into account the API quota...
                    Domoticz.Debug(f"Current time {datetime.now()} - used quota: {self.polling_handler.used_quota} - next api call at {self.polling_handler.next_call_time} - {self.polling_handler.get_quota_list}")
                    if datetime.now() >= self.polling_handler.next_call_time:
                        if not (self.api.Connected() or self.api.Connecting() ):
                            self.api.Connect()
                        else:
                            self.api_handler.poll_telematic_data()
                self.runAgainAPI = 5 * DomoticzConstants.MINUTE

    def _check_oauth_pending(self) -> None:
        """Move a hanging OAuth2 request (no answer within _OAUTH_PENDING_TIMEOUT_SEC) to a retry."""
        state = AuthenticationData.state_machine
        if state not in (Authenticate.INIT, Authenticate.OAUTH2, Authenticate.REFRESH_TOKEN):
            self.oauth_pending = (None, None)
            return
        if self.oauth_pending[0] != state:
            self.oauth_pending = (state, datetime.now())
            return
        if (datetime.now() - self.oauth_pending[1]).total_seconds() < _OAUTH_PENDING_TIMEOUT_SEC:
            return
        self.oauth_pending = (None, None)
        if state == Authenticate.REFRESH_TOKEN:
            # Keep the refresh token (and a still working MQTT connection)
            self.auth_handler.refresh_failed_temporarily('no answer from BMW')
        else:
            Domoticz.Status(f'BMW CarData authentication (state {state}) got no answer; restarting it.')
            if self.oauth2.Connected():
                self.oauth2.Disconnect()
            AuthenticationData.state_machine = Authenticate.ERROR

    def _check_api_pending(self) -> None:
        """Move a container request without answer (within _API_PENDING_TIMEOUT_SEC) to the ERROR state."""
        state = APIData.state_machine
        if state not in (API.CREATE_CONTAINER, API.DELETE_CONTAINER):
            self.api_pending = (None, None)
            return
        if self.api_pending[0] != state:
            self.api_pending = (state, datetime.now())
            return
        if (datetime.now() - self.api_pending[1]).total_seconds() >= _API_PENDING_TIMEOUT_SEC:
            Domoticz.Status(f'BMW CarData API container request (state {state}) got no answer; retrying at the next poll.')
            self.api_pending = (None, None)
            APIData.state_machine = API.ERROR

    def _consume_location(self) -> Union[List[float], None]:
        """
        Takes new latitude/longitude values out of the received data and returns the
        location when something changed and both halves are known; otherwise None.
        Latitude and longitude may arrive in separate messages, so a half that arrives
        alone is kept in self.location_cache instead of being thrown away.
        """
        streaming_keys = self.streamingKeys.get('Location', None)
        if not streaming_keys or isinstance(streaming_keys, str) or len(streaming_keys) != 2:
            return None
        changed = False
        for index, streaming_key in enumerate(streaming_keys):
            value = self._get_status_from_streaming_keys('Location', [streaming_key], float)
            if value:
                self.location_cache[index] = float(value[-1])
                changed = True
        if changed and None not in self.location_cache:
            return list(self.location_cache)
        return None

    def workaround_driving(self, current_location: Union[List[float], None] = None) -> None:
        """Applies a calculated driving status if the 'vehicle.isMoving' key is missing from the stream."""
        if self.streamingKeys.get('Location', None):
            # Workaround if key "vehicle.isMoving" is not supplied... calculate if vehicle is moving.
            # Also without a new location, so "moving" ends when no position arrives any more.
            current_time: datetime = datetime.now()
            result: str = self.mov_handler.process_new_data(list(current_location or []), current_time)
            Domoticz.Debug(f'Workaround for vehicle isMoving... isMoving={self.mov_handler.is_currently_moving}; last_location={self.mov_handler.last_coord}; current_location={current_location}; result={result}')
            # Only when 'Driving' (vehicle.isMoving) is not streamed: BMW sends isMoving only on
            # a change, so a calculated value would overwrite the streamed one until the next
            # change. Arriving home still switches Driving off (see update_devices).
            if not self.streamingKeys.get('Driving', None):
                update_device(False, Devices, Parameters['Name'], UnitIdentifiers.DRIVING,
                              1 if self.mov_handler.is_currently_moving else 0, 
                              100 if self.mov_handler.is_currently_moving else 0)

    def _hide_unused(self, unit: int) -> None:
        """Hide a device whose data is not streamed. Done once per plugin run, so it costs no
        database write every minute and the user can still switch the device on again."""
        if unit in self._hidden_units:
            return
        self._hidden_units.add(unit)
        update_device(False, Devices, Parameters['Name'], unit, Used=0)

    def update_devices(self, new_location: Union[List[float], None] = None) -> None:
        """Updates all virtual devices in Domoticz based on the latest BMW data."""
        if self.Stop:
            return
        
        # The location keys are already taken out of bmwData by _consume_location(),
        # so an update that only carries a location still has to go through.
        if AuthenticationData.vin not in self.bmwData:
            return
        if not self.bmwData[AuthenticationData.vin] and not new_location:
            return

        # Update Mileage
        if not ( streaming_keys := self.streamingKeys.get('Mileage', None) ):
            self._hide_unused(UnitIdentifiers.MILEAGE)
            self._hide_unused(UnitIdentifiers.MILEAGE_COUNTER)
        else:
            if status := self._get_status_from_streaming_keys('Mileage', [streaming_keys], int):
                unit: str = self.bmwData[AuthenticationData.vin].get(streaming_keys, {}).get('unit', 'km')
                update_device( False, Devices, Parameters['Name'], UnitIdentifiers.MILEAGE,
                               status[0], status[0], 
                               Options={'Custom': f"0;{unit}"}
                             )
                update_device( False, Devices, Parameters['Name'], UnitIdentifiers.MILEAGE_COUNTER,
                               0, status[0],
                               Options={'ValueUnits': unit, 'ValueQuantity': unit}
                             )

        # Update status of Doors
        if not ( streaming_keys := self.streamingKeys.get('Doors', None) ):
            self._hide_unused(UnitIdentifiers.DOORS)
        else:
            if status := self._get_status_from_streaming_keys('Doors', streaming_keys, ['OPEN', 'CLOSED', True, False]):
                update_device( False, Devices, Parameters['Name'], UnitIdentifiers.DOORS,
                               0 if all(x in ['CLOSED', False] for x in status) else 1, 0 )

        # Update status of Windows
        if not ( streaming_keys := self.streamingKeys.get('Windows', None) ):
            self._hide_unused(UnitIdentifiers.WINDOWS)
        else:
            if status := self._get_status_from_streaming_keys('Windows', streaming_keys, ['OPEN', 'INTERMEDIATE', 'CLOSED']):
                update_device( False, Devices, Parameters['Name'], UnitIdentifiers.WINDOWS,
                               0 if all(x == 'CLOSED' for x in status) else 1, 0 )

        # Update door lock status
        if not ( streaming_keys := self.streamingKeys.get('Locked', None) ):
            self._hide_unused(UnitIdentifiers.CAR)
        else:
            status = self._get_status_from_streaming_keys('Locked', [streaming_keys], ['SECURED', 'LOCKED', 'UNLOCKED', 'SELECTIVELOCKED'])
            if status:
                update_device( False, Devices, Parameters['Name'], UnitIdentifiers.CAR,
                               0 if status[0] in ['SECURED', 'LOCKED'] else 1, 0 )
            # The streaming documentation clearly indicates that this information is only sent sporadically...
            # We "touch" the device to avoid timed-out devices (status is None for an unexpected value)
            elif status is not None and len(status) == 0:
                touch_device(Devices, Parameters['Name'], UnitIdentifiers.CAR)

        # Location data is available 
        if not ( streaming_keys := self.streamingKeys.get('Location', None) ):
            self._hide_unused(UnitIdentifiers.HOME)
        else:
            if new_location and self.home_point:
                home_point: Tuple[float, float] = self.home_point
                try:
                    radius: float = float(Parameters.get('Mode3') or 100)
                except ValueError:
                    radius = 100.0
                if radius <= 0:
                    radius = 100.0
                # Calculate distance from home using the tracker
                distance: float = get_distance(new_location, home_point, 'm')
                Domoticz.Debug(f'Distance from home: {distance:.0f} m (radius {radius:.0f} m)')
                is_home: bool = distance <= radius
                home_unit = get_unit(Devices, Parameters['Name'], UnitIdentifiers.HOME)
                arrived_home: bool = is_home and home_unit is not None and home_unit.nValue == 0
                update_device(False, Devices, Parameters['Name'], UnitIdentifiers.HOME,
                              1 if is_home else 0, int(round(100 * (1 - distance / radius))) if is_home else 0)
                if arrived_home:
                    # BMW often reports "not moving" only much later (with the next API poll).
                    # A car that has just arrived home is parked, so switch Driving off now.
                    # A streamed isMoving value in the same update still wins below.
                    Domoticz.Debug('Car arrived home: Driving switched off.')
                    self.mov_handler.mark_parked(datetime.now())
                    update_device(False, Devices, Parameters['Name'], UnitIdentifiers.DRIVING, 0, 0)

        # Driving status
        if not ( streaming_keys := self.streamingKeys.get('Driving', None) ):
            # Driving status is calculated via the workaround (workaround_driving) when only
            # the location is streamed; hide the device only when neither key is available
            if not self.streamingKeys.get('Location', None):
                self._hide_unused(UnitIdentifiers.DRIVING)
        else:
            if status := self._get_status_from_streaming_keys('Driving', [streaming_keys], bool):
                update_device(False, Devices, Parameters['Name'], UnitIdentifiers.DRIVING,
                              1 if status[0] else 0, 100 if status[0] else 0)

        # Update Remaining fuel range
        if not ( streaming_keys := self.streamingKeys.get('RemainingRangeTotal', None) ):
            self._hide_unused(UnitIdentifiers.REMAIN_RANGE_TOTAL)
        else:
            if status := self._get_status_from_streaming_keys('RemainingRangeTotal', [streaming_keys], int):
                unit: str = self.bmwData[AuthenticationData.vin].get(streaming_keys, {}).get('unit', 'km')
                update_device( False, Devices, Parameters['Name'], UnitIdentifiers.REMAIN_RANGE_TOTAL,
                               status[0], status[0], 
                               Options={'Custom': f"0;{unit}"}
                             )

        # Update Remaining electric range
        if not ( streaming_keys := self.streamingKeys.get('RemainingRangeElec', None) ):
            self._hide_unused(UnitIdentifiers.REMAIN_RANGE_ELEC)
        else:
            if status := self._get_status_from_streaming_keys('RemainingRangeElec', [streaming_keys], int):
                unit: str = self.bmwData[AuthenticationData.vin].get(streaming_keys, {}).get('unit', 'km')
                update_device( False, Devices, Parameters['Name'], UnitIdentifiers.REMAIN_RANGE_ELEC,
                               status[0], status[0], 
                               Options={'Custom': f"0;{unit}"}
                             )

        # Update Battery Percentage
        if not ( streaming_keys := self.streamingKeys.get('BatteryLevel', None) ):
            self._hide_unused(UnitIdentifiers.BAT_LEVEL)
        else:
            if status := self._get_status_from_streaming_keys('BatteryLevel', [streaming_keys], int):
                update_device(False, Devices, Parameters['Name'], UnitIdentifiers.BAT_LEVEL,
                              status[0], status[0])

        # Update Electric charging status
        if not ( streaming_keys := self.streamingKeys.get('Charging', None) ):
            self._hide_unused(UnitIdentifiers.CHARGING)
        else:
            if status := self._get_status_from_streaming_keys('Charging', [streaming_keys], 
                                                               ['NOCHARGING', 'INITIALIZATION', 
                                                                'CHARGINGACTIVE', 'CHARGINGPAUSED', 
                                                                'CHARGINGENDED', 'CHARGINGERROR']
                                                             ):
                charging: bool = status[0]=='CHARGINGACTIVE'
                battery: int = get_device_n_value(Devices, Parameters['Name'], UnitIdentifiers.BAT_LEVEL) or 0
                update_device(False, Devices, Parameters['Name'], UnitIdentifiers.CHARGING,
                              1 if charging else 0, battery if charging else 0)

        # Update Charging Time (minutes)
        if not ( streaming_keys := self.streamingKeys.get('ChargingTime', None) ):
            self._hide_unused(UnitIdentifiers.CHARGING_REMAINING)
        else:
            if get_device_n_value(Devices, Parameters['Name'], UnitIdentifiers.CHARGING):
                if status := self._get_status_from_streaming_keys('ChargingTime', [streaming_keys], int):
                    update_device(False, Devices, Parameters['Name'], UnitIdentifiers.CHARGING_REMAINING,
                                  status[0], status[0])
            else:
                update_device(False, Devices, Parameters['Name'], UnitIdentifiers.CHARGING_REMAINING, 0, 0)

        # Update climatization (pre-heating/cooling) status
        if not ( streaming_keys := self.streamingKeys.get('Climatization', None) ):
            self._hide_unused(UnitIdentifiers.CLIMATE)
        else:
            if status := self._get_status_from_streaming_keys('Climatization', [streaming_keys], bool):
                update_device(False, Devices, Parameters['Name'], UnitIdentifiers.CLIMATE,
                              1 if status[0] else 0, 100 if status[0] else 0)

        # Update tire pressure (expects exactly 4 keys: front-left, front-right, rear-left, rear-right)
        tire_units = (
            UnitIdentifiers.TIRE_PRESSURE_FL, UnitIdentifiers.TIRE_PRESSURE_FR,
            UnitIdentifiers.TIRE_PRESSURE_RL, UnitIdentifiers.TIRE_PRESSURE_RR
        )
        if not ( streaming_keys := self.streamingKeys.get('TirePressure', None) ):
            for tire_unit in tire_units:
                self._hide_unused(tire_unit)
        else:
            if (status := self._get_status_from_streaming_keys('TirePressure', streaming_keys, (int, float))) and len(status) == len(streaming_keys) == len(tire_units):
                # BMW CarData reports tire pressure in kPa; convert to bar (1 bar = 100 kPa)
                for tire_unit, pressure in zip(tire_units, status):
                    pressure_bar = round(pressure / 100, 2)
                    update_device( False, Devices, Parameters['Name'], tire_unit, pressure_bar, pressure_bar )


    def _get_status_from_streaming_keys(
        self, 
        key_name: str, 
        streaming_keys: Union[str, List[str]], 
        expected_value: Union[List[Union[str, bool]], Type]
        ) -> Union[List[Any], None]:
        """
        Parses all requested streaming keys for the current VIN, validates their type/value, 
        and removes them from the main data structure.
        """
        
        # Ensure streaming_keys is a list for uniform processing
        if isinstance(streaming_keys, str):
            streaming_keys = [streaming_keys]
            
        # Parse to get explicit list of streaming keys
        keys: List[str] = [ 
            key for streaming_key in streaming_keys
            for key in self.bmwData.get(AuthenticationData.vin, {}).keys() 
                if '*' in streaming_key and key.startswith(streaming_key.split('*', 1)[0]) and key.endswith(streaming_key.split('*', 1)[1])
                or '*' not in streaming_key and key == streaming_key
        ]
        
        # Get status/return value back of all defined streaming keys for the specific key in the JSON configuration file
        status: List[Any] = [ 
            smart_convert_string(self.bmwData[AuthenticationData.vin][key].get('value', None)) 
            for key in keys 
            if self.bmwData[AuthenticationData.vin][key].get('value', None) is not None
        ]
        
        # Erase streaming keys from BMWStatus
        for key in keys:
            self.bmwData[AuthenticationData.vin].pop(key, None)
        
        # Check if all return values match expected types/values
        check: bool
        if isinstance(expected_value, List):
            check = all(x in expected_value for x in status)
        else:
            check = all(isinstance(x, expected_value) for x in status)
            
        if not check:
            Domoticz.Error(f'{AuthenticationData.vin}: Streaming keys are defined in {_STREAMING_KEY_FILE} for {key_name} that do not return {expected_value}. Key {streaming_keys} gives {status}.')
            return None
            
        return status

    def _read_streaming_keys_file(self) -> bool:
        """Reads and loads the Bmw_keys_streaming.json configuration file."""
        Domoticz.Debug(f"Looking for configuration file {Parameters['HomeFolder']}{_STREAMING_KEY_FILE}...")
        try:
            # Read parameters
            with open(f"{Parameters['HomeFolder']}{_STREAMING_KEY_FILE}") as json_file:
                self.streamingKeys = json.load(json_file).get(AuthenticationData.vin, {})
            self.streamingKeysDatim = os.path.getmtime(f"{Parameters['HomeFolder']}{_STREAMING_KEY_FILE}")
            Domoticz.Debug(f'{_STREAMING_KEY_FILE} read: {self.streamingKeys}.')
            if self.streamingKeys:
                self.api_handler.get_all_streaming_keys()
            return True
        except Exception as e:
            self.streamingKeys = {}
            Domoticz.Error(f"Problem BMW streaming keys file {Parameters['HomeFolder']}{_STREAMING_KEY_FILE} ({e})!")
            return False

    def create_devices(self) -> None:
        """Creates all required Domoticz devices if they don't exist yet."""
        # Create Mileage device
        if not get_unit(Devices, Parameters['Name'], UnitIdentifiers.MILEAGE):
            Domoticz.Unit(
                DeviceID=Parameters['Name'], Unit=UnitIdentifiers.MILEAGE, Name=f"{Parameters['Name']} - Mileage",
                TypeName='Custom', Options={'Custom': '0;km'}, Image=Images[_IMAGE].ID, Used=1
            ).Create()

        # Create Mileage Counter device
        if not get_unit(Devices, Parameters['Name'], UnitIdentifiers.MILEAGE_COUNTER):
            Domoticz.Unit(
                DeviceID=Parameters['Name'], Unit=UnitIdentifiers.MILEAGE_COUNTER, Name=f"{Parameters['Name']} - Mileage (Day)",
                Type=113, Subtype=0, Switchtype=3, Options={'ValueUnits': 'km'}, Image=Images[_IMAGE].ID, Used=1
            ).Create()

        # Legacy device (no longer used): hide it
        if get_unit(Devices, Parameters['Name'], UnitIdentifiers.REMOTE_SERVICES):
            update_device( False, Devices, Parameters['Name'], UnitIdentifiers.REMOTE_SERVICES, Used=0 )

        # Create doors status device
        if not get_unit(Devices, Parameters['Name'], UnitIdentifiers.DOORS):
            Domoticz.Unit(
                DeviceID=Parameters['Name'], Unit=UnitIdentifiers.DOORS, Name=f"{Parameters['Name']} - Doors",
                Type=244, Subtype=73, Switchtype=11, Image=Images[_IMAGE].ID, Used=1
            ).Create()

        # Create windows status device
        if not get_unit(Devices, Parameters['Name'], UnitIdentifiers.WINDOWS):
            Domoticz.Unit(
                DeviceID=Parameters['Name'], Unit=UnitIdentifiers.WINDOWS, Name=f"{Parameters['Name']} - Windows",
                Type=244, Subtype=73, Switchtype=11, Image=Images[_IMAGE].ID, Used=1
            ).Create()

        # Create remaining total (fuel+elec) range device
        if not get_unit(Devices, Parameters['Name'], UnitIdentifiers.REMAIN_RANGE_TOTAL):
            Domoticz.Unit(
                DeviceID=Parameters['Name'], Unit=UnitIdentifiers.REMAIN_RANGE_TOTAL, Name=f"{Parameters['Name']} - Remaining range (total)",
                TypeName='Custom', Options={'Custom': '0;km'}, Image=Images[_IMAGE].ID, Used=1
            ).Create()

        # Create remaining electric range device
        if not get_unit(Devices, Parameters['Name'], UnitIdentifiers.REMAIN_RANGE_ELEC):
            Domoticz.Unit(
                DeviceID=Parameters['Name'], Unit=UnitIdentifiers.REMAIN_RANGE_ELEC, Name=f"{Parameters['Name']} - Remaining range (elec)",
                TypeName='Custom', Options={'Custom': '0;km'}, Image=Images[_IMAGE].ID, Used=1
            ).Create()

        # Create charging status device
        if not get_unit(Devices, Parameters['Name'], UnitIdentifiers.CHARGING):
            Domoticz.Unit(
                DeviceID=Parameters['Name'], Unit=UnitIdentifiers.CHARGING, Name=f"{Parameters['Name']} - Charging",
                Type=244, Subtype=73, Switchtype=0, Image=Images[_IMAGE].ID, Used=1
            ).Create()

        # Create charging remaining time device
        if not get_unit(Devices, Parameters['Name'], UnitIdentifiers.CHARGING_REMAINING):
            Domoticz.Unit(
                DeviceID=Parameters['Name'], Unit=UnitIdentifiers.CHARGING_REMAINING, Name=f"{Parameters['Name']} - Charging time",
                TypeName='Custom', Options={'Custom': '0;min'}, Image=Images[_IMAGE].ID, Used=1
            ).Create()

        # Create battery level device
        if not get_unit(Devices, Parameters['Name'], UnitIdentifiers.BAT_LEVEL):
            Domoticz.Unit(
                DeviceID=Parameters['Name'], Unit=UnitIdentifiers.BAT_LEVEL, Name=f"{Parameters['Name']} - Battery Level",
                TypeName='Custom', Options={'Custom': '0;%'}, Image=Images[_IMAGE].ID, Used=1
            ).Create()

        # Create car status device (locked/unlocked)
        if not get_unit(Devices, Parameters['Name'], UnitIdentifiers.CAR):
            Domoticz.Unit(
                DeviceID=Parameters['Name'], Unit=UnitIdentifiers.CAR, Name=f"{Parameters['Name']} - Car",
                Type=244, Subtype=73, Switchtype=11, Image=Images[_IMAGE].ID, Used=1
            ).Create()

        # Create driving status device
        if not get_unit(Devices, Parameters['Name'], UnitIdentifiers.DRIVING):
            Domoticz.Unit(
                DeviceID=Parameters['Name'], Unit=UnitIdentifiers.DRIVING, Name=f"{Parameters['Name']} - Driving",
                Type=244, Subtype=73, Switchtype=0, Image=Images[_IMAGE].ID, Used=1
            ).Create()

        # Create home status device
        if not get_unit(Devices, Parameters['Name'], UnitIdentifiers.HOME):
            Domoticz.Unit(
                DeviceID=Parameters['Name'], Unit=UnitIdentifiers.HOME, Name=f"{Parameters['Name']} - Home",
                Type=244, Subtype=73, Switchtype=0, Image=Images[_IMAGE].ID, Used=1
            ).Create()

        # Legacy devices (no longer used): hide them
        if get_unit(Devices, Parameters['Name'], UnitIdentifiers.AC_LIMITS):
            update_device( False, Devices, Parameters['Name'], UnitIdentifiers.AC_LIMITS, Used=0 )
        if get_unit(Devices, Parameters['Name'], UnitIdentifiers.CHARGING_MODE):
            update_device( False, Devices, Parameters['Name'], UnitIdentifiers.CHARGING_MODE, Used=0 )

        # Create climatization (pre-heating/cooling) status device
        if not get_unit(Devices, Parameters['Name'], UnitIdentifiers.CLIMATE):
            Domoticz.Unit(
                DeviceID=Parameters['Name'], Unit=UnitIdentifiers.CLIMATE, Name=f"{Parameters['Name']} - Climatization",
                Type=244, Subtype=73, Switchtype=0, Image=Images[_IMAGE].ID, Used=1
            ).Create()

        # Create tire pressure devices (front left/right, rear left/right)
        for unit_id, label in (
            (UnitIdentifiers.TIRE_PRESSURE_FL, 'Tire pressure (front left)'),
            (UnitIdentifiers.TIRE_PRESSURE_FR, 'Tire pressure (front right)'),
            (UnitIdentifiers.TIRE_PRESSURE_RL, 'Tire pressure (rear left)'),
            (UnitIdentifiers.TIRE_PRESSURE_RR, 'Tire pressure (rear right)'),
        ):
            if not get_unit(Devices, Parameters['Name'], unit_id):
                Domoticz.Unit(
                    DeviceID=Parameters['Name'], Unit=unit_id, Name=f"{Parameters['Name']} - {label}",
                    TypeName='Custom', Options={'Custom': '0;bar'}, Image=Images[_IMAGE].ID, Used=1
                ).Create()

global _plugin
_plugin = BasePlugin()

def onStart():
    global _plugin
    _plugin.onStart()

def onStop():
    global _plugin
    _plugin.onStop()

def onConnect(Connection, Status, Description):
    global _plugin
    _plugin.onConnect(Connection, Status, Description)

def onDisconnect(Connection):
    global _plugin
    _plugin.onDisconnect(Connection)

def onMessage(Connection, Data):
    global _plugin
    _plugin.onMessage(Connection, Data)

def onCommand(DeviceID, Unit, Command, Level, Color):
    global _plugin
    _plugin.onCommand(DeviceID, Unit, Command, Level, Color)

def onHeartbeat():
    global _plugin
    _plugin.onHeartbeat()
    
################################################################################
# Specific helper functions
################################################################################
