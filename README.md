# MotoLoom

MotoLoom is an independent, Linux-first Python library for discovering and
controlling LEGO, Circuit Cubes and Makerzoid Bluetooth hubs. This is an early prototype:
packet and simulated-connection tests pass, but **hardware support is not yet
verified across all hub families**.

## Install

Python 3.10 or later, Linux with BlueZ and a working Bluetooth adapter are
required. Install into a virtual environment:

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e .
```

Bluetooth permissions depend on the Linux installation. A hub normally cannot
be connected to this library and another application at the same time. The
distribution and import package are both named `motoloom`.

## Usage

```python
import asyncio

from motoloom import Hub, HubKind, discover


async def main():
    hubs = await discover(timeout=10)
    for hub in hubs:
        print(hub.name, hub.address, hub.kind)

    lego = next(hub for hub in hubs if hub.kind == HubKind.LEGO)
    async with Hub(lego) as hub:
        # Peripheral detection and sensor setup occur asynchronously.
        await asyncio.sleep(2)
        print(hub.peripherals)
        if hub.peripherals.get("A") == "motor":
            await hub.start_motor("A", 5)  # signed power: -10 to 10
            try:
                await asyncio.sleep(1)
            finally:
                await hub.stop_motor("A")

        async for reading in hub.readings():
            print(reading.port, reading.kind, reading.value)


asyncio.run(main())
```

`await hub.set_power("A", 3)` changes the magnitude of a running motor while
retaining its direction. Power settings are 0–10; zero stops the motor. Starting
uses signed power from -10 to 10, with nonzero levels mapped to speeds 40–100.
`hub.reading(port, kind)` returns the most recent `SensorReading`, or raises
`HubError` if none is available. `timestamp` is from `time.monotonic()`, so
callers can reject stale readings. The `readings()` iterator consumes one
shared, bounded event queue; if it overflows, the oldest event is dropped and
a warning is logged. Disconnects and sensor-setup errors are raised by the
iterator. Sensor data is cleared on detach and disconnect.

Each `Hub` is independent; keep multiple instances connected to control multiple
hubs. LEGO port attachment is asynchronous. Circuit Cube and Makerzoid motor
outputs are configured outputs, not proof that motors are attached.

### Event-driven reading waits

```python
reading = await hub.wait_for_reading(
    "C", "distance",
    predicate=lambda reading: isinstance(reading.value, int) and reading.value <= 5,
    timeout=5,
    max_age=2,
)
```

`wait_for_reading` checks the cached reading by default, then waits for BLE
notifications without polling. Set `include_cached=False` to require a new
notification. Each waiter receives its own matching event, independently of
other waiters and the existing `readings()` queue. A briefly matching value is
latched even if another notification arrives before the waiting task resumes.
Predicates must be fast, nonblocking functions; exceptions propagate to that
waiter without breaking other consumers.

`timeout` bounds the entire wait and raises `TimeoutError`. `max_age` raises
`StaleReadingError` (a `HubError`) if the cached reading is already stale or
notifications stop after a reading is received. Every subsequent notification
for that port/kind refreshes the freshness deadline, even when the predicate
does not match. With no reading yet (or `include_cached=False`), freshness
starts with the first new reading: use `timeout` to bound the initial wait.
Both limits must be positive finite seconds, or `None` to disable the limit.
Disconnection, a reported detach/replacement, and sensor-setup errors wake
pending waits with `HubError`. Stream errors remain visible to new waits until
reconnection. `await hub.wait_disconnected()` independently waits for connection
closure without consuming sensor events.

### Grouped motor commands

```python
await hub.start_motors({"A": 1, "B": -1})
try:
    # Your monitoring/controller runs here.
    await asyncio.sleep(0.5)
finally:
    await hub.stop_motors(("A", "B"), timeout=2)
```

`start_motors` validates all selected ports and powers before the first command.
If starting fails or is cancelled, it attempts to stop every selected port
before propagating the error. `stop_timeout` sets that rollback's per-port
timeout (default 2 seconds). `stop_motors` attempts every selected stop even
after a failure or timeout and raises `HubError` describing failures. Omit
`ports` to stop all motors this instance tracks as running or uncertain.
Commands remain sequential, not simultaneous or atomic; group methods do not
provide an on-hub watchdog, active braking, or protection against lost BLE
commands. Controllers must still monitor during startup and enforce time limits.

### Optional synchronous API

```python
from motoloom import SyncSession

with SyncSession() as session:
    devices = session.discover()
    selected = next(device for device in devices if device.address == "HUB_ADDRESS")
    with session.hub(selected) as hub:
        reading = hub.wait_for_reading("C", "distance", timeout=10)
        print(reading.value)
```

The synchronous facade adds blocking versions of connection, cached and
event-driven reading, individual/grouped motor, battery, light, and motor
position methods. `SyncSession.hub` accepts the same Makerzoid-layout and
Circuit Cube confirmation options as `Hub`. One persistent background event
loop runs discovery and all hubs in the session, so BLE notifications continue
while caller code blocks or sleeps. Several hubs can be nested in the same
session. The async API remains unchanged and is recommended for concurrent
controllers.

Use the synchronous API from ordinary foreground code. Predicates run on the
background event loop and cannot call the synchronous API (this raises
`RuntimeError`, rather than deadlocking). Calls propagate errors; interrupting
a blocking call cancels its operation and waits for cancellation cleanup.
Hub/session contexts stop tracked motors and disconnect on exit, with cleanup
failures reported. Sessions are single-use; wrappers cannot be used after their
session closes. Do not mix a synchronous wrapper's internal `Hub` with another
event loop. Like the async API, blocking calls cannot guarantee a physical stop.

## Example scripts

Run these from the project root after installation:

```sh
python examples/discover.py
python examples/discover.py --monitor
python examples/motor.py --address HUB_ADDRESS --port A
python examples/sensors.py --address HUB_ADDRESS
python examples/wait_for_distance.py --address HUB_ADDRESS --port C --threshold 5 --near-is lower
python examples/sync_sensor.py --address HUB_ADDRESS --port C
python examples/group_motors.py --address HUB_ADDRESS --power-a 1 --power-b -1
python examples/hub_status.py --address HUB_ADDRESS --rgb 255 0 0
python examples/angle_motor.py --address HUB_ADDRESS --port B
python examples/two_hubs.py --address HUB_ADDRESS --other-address OTHER_ADDRESS
```

The discovery example lists addresses and hub kinds. Use an exact address to
select a device. For Makerzoid, add `--makerzoid-layout single_internal`,
`two_external`, or `two_internal_one_external` to the relevant example.
For the second hub in `two_hubs.py`, use `--other-makerzoid-layout` or
`--other-confirm-circuit-cube` instead.
Only for a verified Circuit Cube classified as `POSSIBLE_CIRCUIT_CUBE`, add
`--confirm-circuit-cube`. Run each script with `--help` for its options.

The motor, grouped-motor and angle examples physically move motors: raise the
wheels and make the setup safe before running them. The grouped-motor example
runs A and B for one second after startup, with explicit powers, and attempts
to stop both in `finally`; commands are sequential and BLE failure can prevent
stopping. The distance-wait and synchronous examples do not move motors.
For the distance wait, calibrate the sensor's 0–10 scale and choose whether
readings go lower or higher when near; the threshold shown is only an example.
The wait times out after 10 seconds and reports a stale reading after 2 seconds
without updates; sensors that notify only on change may produce stale errors
while the distance is unchanged. The sensors example prints tilt, distance, color, remote-button
and hub-button readings until interrupted with Ctrl+C. Makerzoid distance
channels can be reported even without an attached sensor.
`hub_status.py` also prints button and safety readings; omit `--rgb` to leave
the light unchanged. Circuit Cubes do not support light control.

## Hub lights, battery and warnings

```python
async with Hub(lego_device) as hub:
    print(await hub.read_battery_level())  # percentage or None if unavailable
    await asyncio.sleep(2)  # wait for the LWP3 light's attachment report
    await hub.set_light(0, 0, 255)  # RGB components 0–255
    async for reading in hub.readings():
        if reading.kind in ("hub_button", "high_current", "over_power",
                            "high_load", "motor_stall"):
            print(reading.port, reading.kind, reading.value)
```

Battery uses the standard BLE Battery Level characteristic if readable; not
all hubs expose it. Reads are on demand and errors are reported. LEGO light
control uses the attached RGB port, including the remote's distinct port; it
raises `HubError` until the LWP3 attachment report arrives. WeDo selects RGB
mode before writing. Circuit Cube lights are not supported.

Makerzoid lights use the nearest of eight supported colors. By default
`set_light` sets all channels; specify `channels=(1, 3)` for individual
channels on the two-internal-motor layout (1–2 front, 3–4 back). Other layouts
have channels 1–2. Motor and light writes share a frame and preserve each
other's most recently written values. The initial light state is unknown, so
the first motor command sets the lights to off unless `set_light` was called
first; state set by another client cannot be recovered.
If a Makerzoid motor write has an uncertain outcome, light changes are rejected
until the affected motor has been successfully stopped.

Safety readings are transition events with value 1 for active and 0 for
cleared: `high_current` (WeDo/LWP3), `over_power` (LWP3), `high_load`
(WeDo current), and `motor_stall` (LWP3 encoder motors, on the motor port).
WeDo `current_ma` readings are also emitted. High load activates after current
exceeds 600 mA for 0.7 seconds and clears below 450 mA. Stall monitoring needs
enabled encoder feedback: less than 2 degrees of progress for one second
triggers a warning while moving, except near an angle target. If encoder data
is unavailable, the library logs a warning rather than reporting a stall.
Warnings do **not** stop motors; when possible, the LEGO light flashes red/off
and restores the latest requested color once all warnings clear. Hub firmware
may not report electrical alerts, and high load is not proof of a stalled motor.
These warnings are not a safety guarantee; stop the hub manually if necessary.

## Passive hub discovery and identification

`discover()` remains a timed, one-shot search. For continuous discovery and
advertisement-based identification without connecting:

```python
from motoloom import HubScanner

async with HubScanner() as scanner:
    async for event in scanner.advertisements():
        print(event.hub.address, event.hub.name, event.button_pressed)
```

`button_pressed` is `True` or `False` when a recognized button state is
present, and `None` when the advertisement does not contain one. It is not a
button-release event in that case. WeDo and BOOST broadcast their button state;
BOOST's held values 1 and 2 both mean pressed. If a pressed BOOST stops
advertising for two seconds, the scanner emits a release with `synthetic=True`.
All received advertisements from that hub restart the silence timer. The
scanner yields each recognized advertisement, not just changes, through one
bounded queue; overflow drops the oldest event with a log warning. It does
not connect or automatically reconnect. Advertisement ordering depends on
BlueZ delivery; controller timestamps are not available through this API.
Button broadcasts on other hub families are not verified.

Connected WeDo and LWP3 hubs publish `hub_button` readings on port `hub`;
availability depends on the hub and its firmware. Circuit Cubes do not expose
button state. The Powered Up Remote's side buttons remain separate readings.

For Makerzoid, specify the physical layout explicitly:

```python
from motoloom import Hub, MakerzoidLayout

hub = Hub(discovered_makerzoid, makerzoid_layout=MakerzoidLayout.TWO_EXTERNAL)
```

The other layouts are `SINGLE_INTERNAL` and `TWO_INTERNAL_ONE_EXTERNAL`.
Unknown Nordic UART devices are returned as `POSSIBLE_CIRCUIT_CUBE`; only after
verifying one is a Circuit Cube should it be opened with
`Hub(device, confirm_circuit_cube=True)`.

### Circuit Cube

Select a discovered `HubKind.CIRCUIT_CUBE` and use ports `A`, `B`, and `C`:

```python
cube = next(h for h in await discover() if h.kind == HubKind.CIRCUIT_CUBE)
async with Hub(cube) as hub:
    await hub.start_motor("A", 4)
    await hub.start_motor("B", -4)
    await hub.set_power("B", 6)  # keeps B's reverse direction
    await hub.stop_motor("B")     # does not stop A
    # Leaving the context also stops A.
```

The Cube does not report motor attachment or expose sensors. If a Cube or LEGO
connection times out, the library scans for a fresh advertisement and retries
once; this can take over 28 seconds and does not guarantee a connection.

### WeDo 2.0

WeDo uses LEGO discovery and reports attached motor and sensor ports
asynchronously. Tilt readings have kind `tilt` and contain two signed angles
in degrees. A detached sensor's cached reading is cleared; after reattachment,
wait for a fresh reading.

### LEGO motor angle

LWP3 motors reporting device types `0x26` or `0x27` support encoder position
control. Wait for attachment, then check `supports_motor_position(port)`.
Other motor types, WeDo, Circuit Cube and Makerzoid do not support this API.

```python
async with Hub(lego_device) as hub:
    await asyncio.sleep(2)  # attachment reports are asynchronous
    if hub.supports_motor_position("B"):
        await hub.set_motor_zero("B")  # current position becomes zero
        await hub.move_motor_to_angle("B", 90, speed=30)
        print(hub.reading("B", "motor_angle").value)  # signed degrees
        await hub.move_motor_to_angle("B", -90, speed=30)
        await hub.stop_motor("B")  # release any holding force
```

Angles are signed 32-bit degrees relative to the chosen zero, not relative
to the previous move. If no zero has been set, the first move sets it at the
current position. `set_motor_zero()` and `move_motor_to_angle()` wait for hub
feedback; only one position operation per hub may run at a time. Angle
notifications are available via `reading(port, "motor_angle")` and
`readings()` after zeroing; the latest reading may lag the completion event.
A cancelled or failed operation attempts to stop the motor. An explicit motor
command interrupts the position operation and applies the requested power;
normal disconnect attempts to stop it. Interruption, cancellation or failure
requires reconnection before further position commands, because delayed feedback
cannot safely be matched to a later command. Stop failures are reported;
Bluetooth loss cannot guarantee the motor stops.

### LEGO Powered Up Remote

Select the remote from `discover()` by its name or address and pass it to
`Hub`. Button events are delivered through the same readings iterator:

```python
from motoloom import Hub, RemoteButtonState

async with Hub(remote_device) as remote:
    async for reading in remote.readings():
        if reading.kind == "remote_button":
            if reading.value == RemoteButtonState.PLUS:
                print(reading.port, "plus pressed")
            elif reading.value == RemoteButtonState.RELEASED:
                print(reading.port, "released")
        elif reading.kind == "hub_button":
            print("center button pressed:", reading.value == 1)
```

Ports `A` and `B` are the left and right sides. Side-button readings use
`RemoteButtonState.PLUS`, `MINUS`, `RED`, and `RELEASED` (values 1, 2, 3,
and 0); repeated identical side-button notifications are suppressed.
The green center button uses port `hub`, kind `hub_button`, and integer values
1 (pressed) and 0 (released). A brief press is sufficient; holding the
center button can switch the remote off.

### Makerzoid Hub 1

Hub 1 has one internal motor on port `A` and no external sensor sockets.
Choose `SINGLE_INTERNAL` explicitly; the hub does not identify its layout.

```python
from motoloom import Hub, MakerzoidLayout

async with Hub(makerzoid_device, makerzoid_layout=MakerzoidLayout.SINGLE_INTERNAL) as hub:
    await hub.start_motor("A", 4)
    await hub.set_power("A", 10)
    await hub.stop_motor("A")
```

Nonzero power is mapped to the Makerzoid motor's usable range, so small
percentage changes may map to the same hardware speed.

### Makerzoid Hub 2

Hub 2 has two external motor outputs, `A` and `B`. Select `TWO_EXTERNAL`;
the library cannot detect which motor or sensor is physically connected.

```python
async with Hub(makerzoid_device, makerzoid_layout=MakerzoidLayout.TWO_EXTERNAL) as hub:
    async for reading in hub.readings():
        if reading.kind == "tilt" and reading.port == "makerzoid_tilt":
            print("tilt angles:", reading.value)
        elif reading.kind == "distance":
            print(reading.port, "distance:", reading.value)
```

Distance readings are reported on `distance_1` and `distance_2`, independent
of motor output letters. Unchanged Makerzoid readings are emitted at most
once per second; changes are emitted immediately. Continue consuming
`readings()` to avoid overflowing the bounded queue, including when values
fluctuate.

### Makerzoid Hub 3

Hub 3 has two internal motors and one external motor output. Select
`TWO_INTERNAL_ONE_EXTERNAL` to configure outputs `A`, `B` and `C`:

```python
async with Hub(makerzoid_device,
               makerzoid_layout=MakerzoidLayout.TWO_INTERNAL_ONE_EXTERNAL) as hub:
    await hub.start_motor("A", 4)
    await hub.start_motor("B", -4)
    await hub.stop_motor("A")  # B keeps running
    # Leaving the context also stops B.
```

Use the Hub 2 reading example above for its distance and tilt telemetry.
The physical output and sensor-channel mapping is not automatically detected.

## Supported protocol scope

| Family | Motor ports | Sensor readings |
| --- | --- | --- |
| WeDo 2.0 | A, B | tilt angles, motion/distance |
| LEGO LWP3: City, BOOST, Control+ | A–D where present | tilt angles, motion/distance, BOOST color/distance |
| LEGO Powered Up Remote | none | left, right and center buttons |
| Circuit Cubes | A, B, C | none |
| Makerzoid | A–C, depending on layout | tilt and two distance channels where supported |

Actual ports and sensors depend on the hardware. LEGO attachment reports
identify motors and sensors; Makerzoid layouts must be supplied by the caller.

Sensor readings are named `tilt`, `distance`, and `color`. Tilt is `(x, y)` in
degrees, with positive x right and positive y forward; Makerzoid uses
`makerzoid_tilt`, and the BOOST built-in sensor uses `hub_tilt`. LEGO motion
and combined color/distance values use a 0–10 scale, not a calibrated distance
in centimetres. Color is a LEGO index 0–10, or 255 for no color. Makerzoid
distance channels are `distance_1` and `distance_2` with values 0–6. Makerzoid
telemetry may retain old sensor values after a sensor is unplugged; a timestamp
does not prove physical attachment. Its single-internal-motor layout has no
sensor sockets, so the library does not publish tilt or distance for it.
Circuit Cubes and Makerzoid do not automatically detect motor
attachment.

Makerzoid motor power uses the app's tested mapping to its narrow 7–14 motor
magnitude range. Circuit Cube uses a 0–255 magnitude; LEGO uses signed
percentage power.

**Motor safety:** disconnecting normally attempts to stop every motor started
by this instance and reports failures. It also tries to stop a Cube, WeDo or
Makerzoid motor after a write whose outcome is uncertain. If Bluetooth is lost, the library cannot
guarantee a stop; switch the hub off manually if a motor keeps running.
Commands issued by other clients or before connecting are not tracked.

## Verification status

Automated tests cover protocol packets, simulated connections, motor control,
sensor decoding, BlueZ retry and connection-loss handling:

```sh
python -m unittest discover -s tests -v
```

On Linux, one Circuit Cube with three motors was tested on ports A, B and C:
forward, reverse, power changes, independent simultaneous operation and
automatic stopping on normal disconnect were confirmed by observation. Three
consecutive reconnections succeeded after timeout-triggered rediscovery, but
BlueZ has also produced connection aborts and timeouts; connection reliability
is not guaranteed.

One WeDo 2.0 hub with a motor and tilt sensor was tested on Linux. Motor
direction, power changes and stopping on normal disconnect were confirmed by
observation. Signed tilt readings changed on both axes, and unplugging and
reconnecting the sensor cleared its old reading and produced a new one. The
WeDo motion sensor was not tested. One connection attempt timed out; the
timeout-recovery path is covered by simulated tests but has not been verified
on this hardware.

On Linux, a City Hub with a BOOST medium motor on B was zeroed and moved to
90, -90 and 0 degrees; subsequent encoder readings were 92, -91 and 2 degrees.
A separate 90-degree move was confirmed visually. Other position-capable
motors and hubs have not yet been verified with this library.

On one Control+ hub, a BOOST color/distance sensor on port A reported changing
distance values and sometimes reported the expected white color index (10).
Its reported color also fluctuated between other indices and no color for that
white target; reliable color identification is not yet verified. The hub
disconnected unexpectedly during testing. The other ports, other colors and
Control+ motors were not verified on hardware.

One Powered Up Remote was tested on Linux. All six side-button presses and
releases, and a center-button press and release, produced the expected events.
The remote subsequently disconnected unexpectedly; it was discoverable again,
but the cause and connection reliability were not established.

One Makerzoid Hub 1 was tested on Linux. Its internal motor moved in both
directions, sped up after a power increase, stopped on command and stopped
automatically on normal disconnect, as confirmed by observation. Three
subsequent connections and normal disconnections succeeded.

One Makerzoid Hub 2 was tested on Linux with a motor on output A, a tilt
sensor and a distance sensor. Motor direction, power changes and both explicit
and normal-disconnect stopping were confirmed by observation. Tilt readings
changed on both axes. Distance channel 1 reported 0 with a hand close and 6
with it away; channel 2 remained 0 and was not independently verified. Motor
output B was not verified with a connected motor.

One Makerzoid Hub 3 was tested on Linux with a distance sensor. Outputs A and B
moved its left and right internal motors respectively; both changed speed,
reversed and stopped on command. They also ran independently, and B stopped
on normal disconnect. Distance channel 2 reported 0 close to a hand and 6
with it away; channel 1 remained 0 and was not independently verified. An
external motor on C and a tilt sensor were not tested.

Other City configurations and BOOST hubs have not yet been verified with this
library on hardware.
Passing simulated tests does not establish hardware compatibility.
The light, battery, warning and passive-monitor additions have simulated tests
but have not yet been verified on hardware.


# Note to self
## Add to PyPI
source moto/bin/activate
pip install build twine
python -m build
python -m twine check dist/motoloom-0.1.0*

python -m twine upload -u __token__ dist/motoloom-0.1.0*


