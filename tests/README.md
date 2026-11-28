# Tests

Offline tests: the plugin runs against fakes of the Domoticz Extended plugin framework
(`fakes/DomoticzEx.py`) and of paho-mqtt (`fakes/paho`). The fake paho client runs its
callbacks in a separate thread, like the real paho network thread. No BMW account,
Domoticz or network is needed, and paho-mqtt does not have to be installed.

    python3 -m unittest discover -s tests -v

GitHub Actions runs the same command on every push and pull request.
