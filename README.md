#### :warning: Actively in development and NOT a release version. :warning:

## Follows MQTT v3.1.1 Specifications.

The primary goal of this repository is to provide a robust MQTT Broker / Client ecosystem.

### Currently supports:

-   MQTT v3.1.1
-   TLS connections
-   Pub & Sub client QoS level downgrading.
    -   If a packet is only QoS1, the subscription can only be <= QoS1
    -   If a topic has a max QoS1, the subscription can only be <= QoS1
-   Session persistance in memory.

### Currently does not Support:

-   MQTT v5
-   MQTT-SN (v1.2)
-   Client authentication.
-   Client authoriziation.
-   Creating topics at program initialization (Client must Pub before other clients can Sub).
-   Broker bridging (I am delaying this until I decide on how to scale the broker network).

### Docker

Currently MQTrusT reads config from a config file built at the FIRST runtime. You can modify this file inside the docker container, OR build the container yourself and insert your own config file.

Configuring the broker from envirnment variables is planned, but not supported.

#### Run pre-built image

Plaintext

```bash
docker pull registry.gitlab.com/skmj421/mqtrust:latest
docker run -p 0.0.0.0:1883:1883 registry.gitlab.com/skmj421/mqtrust:latest
```

#### Build your own image

```bash
git clone git@gitlab.com:skmj421/mqtrust.git
```

Ensure the docker daemon is running, then:

```bash
docker build -t mqtrust:local
docker run mqtrust:local
```
