import atexit
import logging
import signal
import sys
import threading
import time

from configlib import find_and_load
import paho.mqtt.client as mqtt
import pyads
from pyads.pyads_ex import adsGetSymbolInfo

logger = logging.getLogger(__name__)
formatter = logging.Formatter("%(levelname)s: %(message)s")
stdout_handler = logging.StreamHandler()
stdout_handler.setLevel(logging.WARNING)
stdout_handler.setFormatter(formatter)
logger.addHandler(stdout_handler)
logger.setLevel(logging.WARNING)
logger.propagate = False  # Overwrite default handler

handles = []       # Filled for every notification configured
plc_host = ''      # Loaded from config later
symbol_cache = {}  # Cache for pyads Symbol objects
pulse_timers = {}  # Tracks active reset timers per ADS variable
debug_timer = None # Tracks active debug auto-reset timer
plc_lock = threading.Lock()      # Prevents concurrent ADS calls across threads
refresh_lock = threading.Lock()  # Prevents overlapping Home Assistant state refreshes


def get_symbol(item, sym_info=None):
    """Fetch and cache an AdsSymbol, resolving plc_type via pyads's built-in ads_type_to_ctype.

    Must be called while holding plc_lock.
    """
    if item not in symbol_cache:
        symbol = plc.get_symbol(item)
        if sym_info is None:
            sym_info = adsGetSymbolInfo(plc._port, plc._adr, item)
        # Prefer pyads's numeric ADS type map (handles TwinCAT 2 I/O links, aliases, STRING(N));
        # fall back to AdsSymbol's parsed plc_type for arrays/structs (ADST_BIGTYPE).
        symbol.plc_type = (
            pyads.constants.ads_type_to_ctype.get(sym_info.dataType)
            or symbol.plc_type
        )
        symbol_cache[item] = symbol
    return symbol_cache[item]


def cleanup():
    """Gracefully close MQTT and PLC connections and delete ADS notification handles."""
    logger.info("Exiting...")
    if debug_timer is not None:
        debug_timer.cancel()

    # Only stop MQTT if it was already initialized
    if 'mqttc' in globals() and mqttc is not None:
        try:
            mqttc.loop_stop()
            mqttc.disconnect()
        except Exception as e:
            logger.warning(f"Error closing MQTT connection: {e}")

    if 'plc' in globals() and plc is not None:
        with plc_lock:
            if plc.is_open:
                logger.debug(f"Resetting {len(pulse_timers)} timers")
                for timer in pulse_timers.values():
                    timer.cancel()
                pulse_timers.clear()

                logger.debug(f"Closing PLC handles: {handles}")
                for handle in handles:
                    try:
                        plc.del_device_notification(handle[0], handle[1])
                    except Exception as e:
                        logger.warning(f"Failed deleting notification handle: {e}")
                plc.close()
    logger.info("I'm done here. CU next time")


def sigHandler(signo, frame):
    """Exit cleanly when receiving termination OS signals."""
    sys.exit(0)


def set_log_level(new_level):
    """Update the log level on both the logger and all attached handlers."""
    logger.setLevel(new_level)
    for handler in logger.handlers:
        handler.setLevel(new_level)


def _reset_log_level():
    """Automatically revert the log level back to WARNING after timeout."""
    global debug_timer
    set_log_level(logging.WARNING)
    debug_timer = None
    logger.warning("Debug logging timer expired. Log level automatically reset to WARNING.")


def toggle_debug_logging(signum, frame):
    """Toggle between WARNING and DEBUG log levels at runtime via SIGUSR1."""
    global debug_timer
    if debug_timer is not None:
        debug_timer.cancel()
        debug_timer = None

    if logger.level == logging.DEBUG:
        set_log_level(logging.WARNING)
        logger.warning("Log level switched to WARNING")
    else:
        set_log_level(logging.DEBUG)
        logger.warning("Log level switched to DEBUG (auto-resets to WARNING in 10 minutes)")
        debug_timer = threading.Timer(600, _reset_log_level)
        debug_timer.daemon = True
        debug_timer.start()


def parse_payload(payload_bytes, plc_type):
    """Decode MQTT byte payloads and cast them to the target PLC data type."""
    text = payload_bytes.decode('utf-8').strip()
    if plc_type == 'BOOL':
        return text.lower() in ("true", "1", "on", "yes")
    elif plc_type in ('INT', 'DINT', 'SINT', 'USINT', 'UINT', 'UDINT', 'BYTE', 'WORD', 'DWORD'):
        return int(text)
    elif plc_type in ('REAL', 'LREAL'):
        return float(text)
    return text  # For STRING and other text types


def refresh_all_states():
    """Read all configured from_ads symbols from the PLC and publish them to MQTT."""
    if not refresh_lock.acquire(blocking=False):
        logger.info("State refresh already in progress, skipping duplicate trigger.")
        return

    try:
        logger.warning("Home Assistant came online. Refreshing all configured ADS states...")
        count = 0
        for item in config.get('from_ads'):
            try:
                with plc_lock:
                    if not plc.is_open:
                        logger.warning("PLC connection closed during refresh, aborting.")
                        return
                    symbol = get_symbol(item)
                    if symbol.plc_type is None:
                        logger.warning(f"Skipping refresh for {item}: unresolved PLC type ({symbol.symbol_type})")
                        continue
                    value = symbol.read()

                if isinstance(value, (bytes, bytearray)):
                    logger.warning(f"Refusing to publish raw bytes {value!r} for {item} during refresh")
                    continue
                mqttc.publish(topic=f"plc/{plc_host}/{item}", payload=value)
                count += 1
            except Exception as e:
                logger.warning(f"Failed refreshing symbol {item}: {e}")
        logger.warning(f"State refresh complete: published {count} variables.")
    finally:
        refresh_lock.release()


def hastatuscallback(client, userdata, message):
    """Trigger a full state refresh when Home Assistant publishes an online birth message."""
    status = message.payload.decode('utf-8').strip().lower()
    logger.info(f"Home Assistant status changed to: {status}")
    if status == "online":
        # Run in a separate thread so we don't block the MQTT network loop
        threading.Thread(target=refresh_all_states, daemon=True).start()


def mqttcallback(client, userdata, message):
    """Handle incoming MQTT set commands and write typed values to ADS symbols."""
    logger.info(f"Got message: {message.topic} with payload: {message.payload}")

    prefix = f"plc/{plc_host}/set/"
    if not message.topic.startswith(prefix):
        logger.warning(f"Failed extracting ADS variable name from topic {message.topic}")
        return  # Could not get the symbol name
    ads_var = message.topic[len(prefix):]

    with plc_lock:
        try:
            symbol = get_symbol(ads_var)
        except Exception as e:
            logger.warning(f"Failed reading symbol {ads_var}. Check if symbol exists. Error: {e}")
            return

        try:
            typed_value = parse_payload(message.payload, symbol.symbol_type)
            logger.debug(f"Writing {typed_value} ({type(typed_value).__name__}) to {ads_var} [{symbol.symbol_type}]")
            symbol.write(typed_value)
        except Exception as e:
            logger.warning(f"Failed ADS write of {message.payload} to {ads_var} with error: {e}")


def _reset_ads_bool(ads_var):
    """Reset a pulsed PLC BOOL variable back to False from a background timer."""
    with plc_lock:
        pulse_timers.pop(ads_var, None)
        if not plc.is_open:
            return
        try:
            symbol = symbol_cache.get(ads_var)
            if symbol:
                symbol.write(False)
                logger.debug(f"Reset {ads_var} -> False")
        except Exception as e:
            logger.warning(f"Failed resetting {ads_var} to False: {e}")


def pulse_ads_bool(ads_var):
    """Write True to a PLC BOOL variable and schedule a deferred reset to False after 500ms."""
    with plc_lock:
        try:
            symbol = get_symbol(ads_var)

            # Cancel any pending reset timer for this specific variable
            if ads_var in pulse_timers:
                pulse_timers[ads_var].cancel()

            symbol.write(True)
            logger.debug(f"Pulsed {ads_var} -> True (scheduling deferred reset)")

            timer = threading.Timer(0.5, _reset_ads_bool, args=(ads_var,))
            timer.daemon = True
            pulse_timers[ads_var] = timer
            timer.start()
        except Exception as e:
            logger.warning(f"Failed pulsing {ads_var} with error: {e}")


def lightcallback(client, userdata, message):
    """Handle Home Assistant light commands by pulsing FB_Light bOn/bOff inputs."""
    logger.info(f"Got light command: {message.topic} with payload: {message.payload}")

    prefix = f"plc/{plc_host}/setLight/"
    if not message.topic.startswith(prefix):
        logger.warning(f"Failed extracting FB_Light name from topic {message.topic}")
        return

    fb_name = message.topic[len(prefix):]
    cmd = message.payload.decode('utf-8').strip().upper()

    if cmd in ("ON", "TRUE", "1"):
        pulse_ads_bool(f"{fb_name}.bOn")
    elif cmd in ("OFF", "FALSE", "0"):
        pulse_ads_bool(f"{fb_name}.bOff")
    else:
        logger.warning(f"Unknown light command '{cmd}' for {fb_name}. Expected ON/OFF.")


def on_connect(client, userdata, flags, reason_code, properties):
    """Subscribe to command and status topics upon MQTT broker connection or reconnection."""
    if reason_code == 0:
        topics = [
            (f"plc/{plc_host}/set/#", 0),
            (f"plc/{plc_host}/setLight/#", 0),
            ("homeassistant/status", 0)
        ]
        client.subscribe(topics)
        logger.info(f"Connected to MQTT broker and subscribed to {topics}")
    else:
        logger.warning(f"MQTT connection failed with code: {reason_code}")


def adscallback(notification, item):
    """Extract updated variable values from ADS notifications and publish them to MQTT."""
    data_type = symbol_cache[item].plc_type
    handle, timestamp, value = plc.parse_notification(notification, data_type)
    if isinstance(value, (bytes, bytearray)):
        logger.warning(f"Refusing to publish raw bytes {value!r} for {item} (type={data_type})")
        return
    logger.debug(f"Got ADS message with symbol {item}, value: {value}, of type: {data_type}")
    try:
        mqttc.publish(topic=f"plc/{plc_host}/{item}", payload=value)
    except Exception as e:
        logger.warning(f"Publishing failed with error: {e}")


def setUpdate(item):
    """Register an ADS device notification using the symbol's real PLC type and byte size."""
    try:
        with plc_lock:
            sym_info = adsGetSymbolInfo(plc._port, plc._adr, item)
            symbol = get_symbol(item, sym_info)
            if symbol.plc_type is None:
                logger.warning(f"Unresolved PLC type for {item} ({symbol.symbol_type}, id={sym_info.dataType}); skipping.")
                return

            attr = pyads.NotificationAttrib(
                length=sym_info.size,
                trans_mode=getattr(pyads.constants, config.get('from_ads', item, 'trans_mode')),
                cycle_time=int(config.get('from_ads', item, 'cycle_time', fallback=config.get('main', 'cycle_time'))),
                max_delay=int(config.get('from_ads', item, 'max_delay', fallback=config.get('main', 'max_delay')))
            )
            handles.append(plc.add_device_notification(item, attr, adscallback))
            logger.debug(f"Subscribed to {item} ({symbol.symbol_type} -> {symbol.plc_type.__name__}, {sym_info.size} bytes)")
    except Exception as e:
        logger.warning(f"Creating notification for symbol {item} failed with error: {e}")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python script.py <config_file>")
        sys.exit(1)

    # Load config file and PLC host ADS ID
    config = find_and_load(sys.argv[1])
    plc_host = config.get('main', 'plc_host')

    # Setup and open PLC connection (TwinCAT 2 runtime #1 = Port 801)
    plc_port = int(config.get('main', 'plc_port', fallback=pyads.PORT_TC2PLC1))
    plc = pyads.Connection(plc_host + ".1.1", plc_port)
    plc.set_timeout(int(config.get('main', 'plc_timeout')))
    plc.open()

    # Tracking symbol version to prevent issues after ONLINE_CHANGE
    sym_version = plc.read(pyads.constants.ADSIGRP_SYM_VERSION, 0, pyads.PLCTYPE_BYTE)

    # Register cleanup and OS signals immediately after PLC opens
    atexit.register(cleanup)
    signal.signal(signal.SIGTERM, sigHandler)
    signal.signal(signal.SIGINT, sigHandler)
    if hasattr(signal, "SIGUSR1"):
        signal.signal(signal.SIGUSR1, toggle_debug_logging)

    # Setup MQTT client
    mqttc = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    mqttc.on_connect = on_connect
    mqttc.message_callback_add(f"plc/{plc_host}/set/#", mqttcallback)
    mqttc.message_callback_add(f"plc/{plc_host}/setLight/#", lightcallback)
    mqttc.message_callback_add("homeassistant/status", hastatuscallback)
    mqttc.connect(config.get('main', 'mqtt_host'), 1883, 60)

    # Register ADS notifications before starting MQTT loop
    for item in config.get('from_ads'):
        setUpdate(item)
        time.sleep(0.100)  # 100ms stagger to prevent simultaneous notification bursts

    # Start async MQTT network loop now that notifications are ready
    mqttc.loop_start()

    # Heartbeat check every 10 seconds to verify PLC runtime state
    ticker = threading.Event()
    while not ticker.wait(10):
        try:
            with plc_lock:
                if not plc.is_open:
                    raise Exception("PLC connection down, exiting")
                ads_state, device_state = plc.read_state()
                current_sym_version = plc.read(pyads.constants.ADSIGRP_SYM_VERSION, 0, pyads.PLCTYPE_BYTE)

            if (ads_state, device_state) != (pyads.ADSSTATE_RUN, 0):
                raise Exception(f"Invalid PLC state: {(ads_state, device_state)}")
            if current_sym_version != sym_version:
                raise Exception(f"PLC symbol version changed ({sym_version} -> {current_sym_version}) — restarting")
        except Exception as e:
            logger.error(f"Heartbeat test failed with error: {e}")
            sys.exit(1)
