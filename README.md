# PubSubChk Server

**PubSubChk** is a research prototype for verifiable message delivery in
publish-subscribe systems. This repository contains the broker-side part of the
prototype: a PubSubChk-enabled MQTT broker built on top of the excellent
[Mochi MQTT server][mochi-mqtt] implementation in Go.

MQTT is popular because it keeps distributed messaging simple: publishers send
messages to topics, subscribers express interest in topics, and the broker takes
care of routing. PubSubChk keeps that familiar model, but adds cryptographic
checks that make message delivery auditable. Publishers can verify delivery to
the KTS-committed subscriber set, while subscribers can check that the stream
they receive is complete, ordered, unmodified, and consistent with the same
public system view.

This is an experimental research implementation, not a production MQTT broker.
It is designed to reproduce and extend the ideas described in
 (TODO: pending publication).

## What This Repository Contains

This codebase is a research fork of `github.com/mochi-mqtt/server/v2`. The core
Mochi MQTT broker is still here, including TCP and WebSocket listeners, sessions,
topic routing, QoS handling, retained messages, hooks, file-based configuration,
and the embeddable Go API.

On top of that baseline, we added the broker-side pieces needed by PubSubChk:

- support for PubSubChk-capable clients during MQTT connection setup;
- validation of signed publications and publisher sequencing metadata;
- collection and aggregation of subscriber acknowledgments;
- broker-side state for per-topic membership and multi-acknowledgment flows;
- integration with a key transparency service over HTTP;
- tracing and experiment-oriented switches for evaluating signature validation.

The prototype is implemented as an extension of MQTT v3.1.1 rather than a
replacement for MQTT. Standard MQTT functionality is preserved, and
PubSubChk-enabled and regular clients can coexist under the same broker.

## Protocol Idea

In a regular MQTT deployment, the broker is trusted to route every message
correctly. That trust assumption is convenient, but it makes failures and
misbehavior hard to audit. A publisher normally cannot prove that all intended
subscribers received a message, and a subscriber normally cannot prove that a
broker omitted, reordered, or modified part of its stream.

PubSubChk explores a friendly question for MQTT users: can we keep the lightweight
publish/subscribe experience and still make delivery verifiable?

At a high level:

1. A PubSubChk-enabled publisher signs each publication together with metadata
   such as its public key and logical clock.
2. Subscribers verify message signatures and check the clock sequence for each
   publisher/topic stream.
3. Subscribers acknowledge delivered messages with signatures.
4. The broker aggregates those acknowledgments into compact multi-acks that a
   publisher can verify against the aggregate public key for the relevant topic
   and epoch.
5. A key transparency service maintains per-topic epoch commitments to active
   subscriber keys, helping clients detect inconsistent broker views and
   split-view attacks.

The prototype uses BLS signatures through [`github.com/supranational/blst`][blst]
and Merkle-tree based membership proofs through
[`github.com/txaty/go-merkletree`][go-merkletree].
Clients register public keys with Proof-of-Possession material so aggregate
signatures remain robust against rogue-key attacks.

## System Components

PubSubChk is split across three repositories:

- **Broker:** [`Nokia-Bell-Labs/PubSubChk-Server`][pubsubchk-server], this
  repository, based on the Mochi MQTT server in Go.
- **Client:** [`Nokia-Bell-Labs/PubSubChk-Client`][pubsubchk-client], a
  PubSubChk-enabled MQTT client based on the Eclipse Paho MQTT Go client.
- **Key Manager / Transparency Service:**
  [`Nokia-Bell-Labs/PubSubChk-KeyManager`][pubsubchk-keymanager], a Go HTTP
  service that provides the key transparency functionality used by clients and
  the broker.

For end-to-end experiments, run all three components together. The server can
still accept standard MQTT clients, but PubSubChk delivery verification requires
PubSubChk-enabled clients and the key transparency service.

## Getting Started

You need Go 1.22 or newer. The repository currently keeps the original Mochi
module path:

```go
module github.com/mochi-mqtt/server/v2
```

For the local research setup, `go.mod` points the Eclipse Paho client dependency
at a sibling PubSubChk client checkout:

```go
replace github.com/eclipse/paho.mqtt.golang => ../PubSubChk-Client/
```

Clone the companion repositories side by side:

```sh
git clone https://github.com/Nokia-Bell-Labs/PubSubChk-Server.git
git clone https://github.com/Nokia-Bell-Labs/PubSubChk-Client.git
git clone https://github.com/Nokia-Bell-Labs/PubSubChk-KeyManager.git
```

Start the key transparency service first, then run the broker:

```sh
cd PubSubChk-Server
go run ./cmd -chk
```

By default the broker listens on:

- TCP MQTT: `:1883`
- WebSocket MQTT: `:1882`
- HTTP broker information dashboard: `:8080`

The default key transparency service address is `http://localhost:8443`. You can
adjust it in `cmd/config.yaml` or in a custom Mochi-style configuration file via
the `capabilities.ttp_address` option.

## Useful Runtime Flags

The `cmd` entry point keeps the normal broker shape but adds a few switches used
in the evaluation workflow:

```sh
go run ./cmd -chk
go run ./cmd -chk -async
go run ./cmd -chk -tls
```

- `-chk` enables the PubSubChk experiment path and labels trace output
  accordingly.
- `-async` enables the broker fast path that skips online signature validation,
  useful for evaluating protocol overhead separately from cryptographic cost.
- `-tls` serves the TCP listener over TLS on `:8883` using the bundled test
  certificate in `cmd/main.go`.
- `-tcp`, `-ws`, and `-info` override the default listener addresses.
- `-out`, `-filename`, and `-memfilename` control trace and memory log output.

For standard Go checks, use:

```sh
go test ./...
```

Some tests and experiments expect the PubSubChk client and key transparency
service to be available.

## Configuration

The repository includes example configuration in `config.yaml` and
`cmd/config.yaml`. The PubSubChk-specific server options live under
`options.capabilities`:

```yaml
options:
  inline_client: true
  capabilities:
    ttp_address: "http://localhost:8443"
    skip_sig_validation: false
```

Most of the original Mochi MQTT configuration model remains available, including
listener definitions, authentication hooks, storage hooks, and compatibility
options.

## Repository Map

- `cmd/main.go`: runnable broker used by the prototype experiments.
- `server.go`: core broker behavior, including PubSubChk connection handling,
  signed publication processing, multi-ack state, and KTS integration.
- `clients.go`, `clientstate.go`: client lifecycle and PubSubChk clock state.
- `packets/`: MQTT packet encoding/decoding plus PubSubChk packet extensions and
  BLS signature helpers.
- `config/`: file-based configuration parsing.
- `listeners/`: TCP, WebSocket, HTTP stats, and health-check listeners inherited
  from Mochi MQTT.
- `hooks/`: Mochi MQTT hook infrastructure for authentication, storage, and
  debugging.
- `tracetest/`: tracing helpers used by the evaluation workflow.
- `references/`: local research notes and companion documentation, including the
  PubSubChk paper draft and the client README.

## Relationship to Mochi MQTT

PubSubChk-Server builds directly on [Mochi MQTT][mochi-mqtt], a lightweight,
embeddable MQTT broker written in Go. We are grateful for that foundation: the
prototype reuses Mochi's broker architecture and MQTT implementation, then adds
the protocol extensions needed to evaluate verifiable delivery.

If you want a production-ready Go MQTT broker without PubSubChk, use upstream
[Mochi MQTT][mochi-mqtt].

## Research Status

This repository is intended for research and experimentation. Packet extensions,
APIs, configuration defaults, and tracing hooks are shaped by the evaluation
workflow. Please treat the code as a vehicle for reproducing, understanding, and
extending the PubSubChk protocol rather than as a hardened deployment artifact.

The protocol is described in (TODO: pending publication) and the companion client
overview in [pubsubchk-client] and companion key transparancy
server [pubsubchk-client] are also useful when setting up an end-to-end experiment.

## License

This repository retains the upstream Mochi MQTT licensing terms. See
[`LICENSE.md`](LICENSE.md) for details.

[blst]: https://github.com/supranational/blst
[go-merkletree]: https://github.com/txaty/go-merkletree
[mochi-mqtt]: https://github.com/mochi-mqtt/server
[pubsubchk-client]: https://github.com/Nokia-Bell-Labs/PubSubChk-Client.git
[pubsubchk-keymanager]: https://github.com/Nokia-Bell-Labs/PubSubChk-KeyManager.git
[pubsubchk-server]: https://github.com/Nokia-Bell-Labs/PubSubChk-Server.git
