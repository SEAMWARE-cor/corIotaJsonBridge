# corIotaJsonBridge

**Prototype - not released.** The FIWARE IoT Agent for JSON in the coraine NGSI-LD broker: its
**commands** as **Service Executions**, its **measures** as **DataChannel records** - `iotajson.so`, a
bridge plugin loaded with `--bridges iotajson`. The designs are coraine's `doc/iot-agent-executor.md`
and `doc/iot-agent-measures.md`.

## Commands

A device command is a Service Registration whose endpoint says how to reach the device; invoking the
service sends the device what iotagent-json sends it, and the device's answer completes the execution.

| Endpoint | The device gets | Its answer |
|---|---|---|
| `iota-json+mqtt://<apikey>/<deviceId>/<cmd>[?qos=0\|1\|2][&retain=true]` | `{"<cmd>": <value>}` on `/<apikey>/<deviceId>/cmd` | `{"<cmd>": <result>}` on `[/][json/]<apikey>/<deviceId>/cmdexe` |
| `iota-json+http[s]://<host>[:<port>]/<path>?cmd=<cmd>` | `POST` of `{"<cmd>": <value>}` to `http[s]://<host>/<path>` | the response, 200 or 201: `{"<cmd>": <result>}` |
| `iota-json+poll://<apikey>/<deviceId>/<cmd>` | nothing until it asks, on the southbound port: `GET /iot/json?k=<apikey>&i=<deviceId>&getCmd=1` answers `{"<cmd>": <value>, ...}` | `POST /iot/json/commands?k=<apikey>&i=<deviceId>`: `{"<cmd>": <result>}` |

- `<value>` is the execution input's `value` - the whole input without `id` and `type` when it has none.
- The execution ends `completed`, its `executionOutput` the device's `<result>`; `failed` when the
  device answers anything but 200/201 (HTTP), or not at all within the registration's
  `executionTimeout`.
- A pull command the device has asked for is still `executing`, with `executionProgress`
  `{"delivered": true}`. All the device's commands are handed over in one object, as iotagent-json hands
  them; a command stored twice, its later value.
- An answer completes the oldest execution of that command the device has been given and has not answered; one
  that has ended at its `executionTimeout` is passed over. An answer to a command that is stored and not asked
  for yet completes nothing.
- A pull command the device has not asked for yet can be cancelled; a command handed to a device cannot (409).

```json
{ "type": "ServiceRegistration",
  "entities": [ { "id": "urn:ngsi-ld:Lamp:lamp1", "type": "Lamp" } ],
  "serviceInformation": { "serviceName": "switch", "mode": "asynchronous" },
  "executionTimeout": "PT5M",
  "endpoint": "iota-json+mqtt://lamp-key/lamp1/switch" }
```

```
POST /ngsi-ld/v1/entities/urn:ngsi-ld:Lamp:lamp1/services/switch   { "value": "on" }
```

## Measures

A device's measure is handed to the broker as a record on a **DataChannel** - the device's own,
`<apikey>/<deviceId>`, else its group's, `<apikey>`. The DataChannel's mapping (coraine
`doc/bridge-channels.md`, DataChannels) makes the entities; the plugin maps nothing.

| From the device | |
|---|---|
| `POST /iot/json?k=<apikey>&i=<deviceId>[&t=<time>]` | the body: a measure object, or an array of them (a multi-measure) |
| `GET /iot/json?k=<apikey>&i=<deviceId>&d=<measure>[&t=<time>]` | `d`: the measure object |
| `POST /iot/json/attrs/<name>?k=<apikey>&i=<deviceId>[&t=<time>]` | one attribute: JSON; `text/plain` the text; `application/octet-stream` hex |
| MQTT `[/][json/]<apikey>/<deviceId>/attrs` | a measure object, or an array |
| MQTT `[/][json/]<apikey>/<deviceId>/attrs/<name>` | one attribute: JSON, else the bytes as hex |

- **The record**: the measure's keys, `id` and `type` renamed `measure_id` and `measure_type` (as
  iotagent-json does), plus `@deviceId` and `@apikey`.
- **Its time** (every attribute's `observedAt`): `TimeInstant` when it is ISO 8601 - taken out of the
  record - else `t`, else the arrival time.
- **A multi-measure** is one record per element, in ascending `TimeInstant` order. An element that is no
  object refuses it whole.
- **Errors**, as iotagent-json's, 404: `DEVICE_GROUP_NOT_FOUND` when the apikey has no DataChannel,
  `DEVICE_NOT_FOUND` when it has devices' DataChannels but not this device's; 400 `BAD_PAYLOAD` for a body
  that is no measure; 500 `INTERNAL_ERROR` when the broker wrote nothing of it - the device can send it again.
  Over MQTT a refused measure is logged and dropped.
- **Only DataChannels**: a broker of bridge ABI 15 says which channel type an endpoint is, and a Channel
  or an AssetChannel is refused (dormant, "carries DataChannels only"). An older broker cannot say: every
  channel is taken as a DataChannel.

```json
{ "iotajson": {
    "southbound": { "port": 7896 },
    "ngsild": {
      "otherColumns": "property",
      "dataChannels": {
        "th-key": { "entities": [ { "type": "Thermometer", "id": "urn:ngsi-ld:Thermometer:{@deviceId}",
                                    "attributes": { "temperature": { "column": "t", "as": "number", "unitCode": "CEL" } } } ] } } } } }
```

## Configuration

In the `--bridgeConfig` file: the MQTT server, and the southbound port - where a device is the client, as
iotagent-json's 7896. Without the server no MQTT commands, without the port no pull commands:

```json
{ "iotajson": { "server": { "uri": "mqtt://mosquitto:1883" }, "southbound": { "port": 7896 } } }
```

An MQTT server that is not there when the broker starts is no error: the bridge goes on trying, and connects
when it comes - as it does when the connection is lost.

The southbound port is served by the broker for the plugin (bridge ABI 16, `httpListen` - a broker
without it does not start when a port is configured), plain HTTP on every address, with no
NGSI-LD and no authentication: a device names itself with `k` and `i`, as it does to iotagent-json. Its
errors are iotagent-json's, `{"name": ..., "message": ...}`.

## Not built

The drop-in provisioning API (`/iot/groups`, `/iot/devices` - a DataChannel comes from the
configuration file), the configuration topic (`.../configuration/commands`), lazy attributes, JEXL
expressions, explicitAttrs, MQTT TLS and credentials.

## Building

    make                 # libmosquitto-dev, and the cor libs as siblings (corLibs: ./bootstrap.sh)
    make install

## Testing

    make unit            # the unit tests: no broker, no device - test/unitTests/, one file per source file
    make unit-san        # ... under the address and undefined-behaviour sanitizers
    make unit-valgrind   # ... under valgrind
    make test            # the functional tests: a broker with this plugin (mosquitto, python3-paho-mqtt)
    make coverage        # both, and the lines of each source file that they ran

The unit tests register and drive the plugin as the broker does, with corBridge's `bridgeTestBroker` on the
broker's side. The devices are played by `test/unitTests/iotaTest.c`: libmosquitto's functions are mocks, and
corRest's HTTP client is a double - no corRest is linked. What does not happen by itself - no memory, no
thread, an unreadable file - is a mock too (`test/unitTests/mocks.h`). Together the two reach every line.

The functional tests start `coraine` (from `PATH`) with ramDB - no database server - load the plugin by path,
and run `test/funcTests/cases/*.test` with corTest (`PATH`, or `CORTEST=`). `test/funcTests/device.py` plays
the devices, over a private mosquitto on port 11884; curl plays the ones that ask on the southbound port.
`IOTAJSON_BROKER`, `IOTAJSON_PORT`, `IOTAJSON_PLUGIN` and `IOTAJSON_TEST_DIR` override; the broker's log is
`/tmp/iotajson-bridge-test/broker.log`.
