// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2022 mochi-mqtt, mochi-co
// SPDX-FileContributor: mochi-co

package main

import (
	"bytes"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/golang/protobuf/ptypes/timestamp"
	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/tchap/go-patricia/v2/patricia"

	lru "github.com/hashicorp/golang-lru"
)

func main() {
	sigs := make(chan os.Signal, 1)
	done := make(chan bool, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigs
		done <- true
	}()

	server := mqtt.New(&mqtt.Options{})

	_ = server.AddHook(new(auth.AllowHook), nil)
	tcp := listeners.NewTCP(listeners.Config{
		ID:      "t1",
		Address: ":1883",
	})
	err := server.AddListener(tcp)
	if err != nil {
		log.Fatal(err)
	}

	// Add custom hook (ExampleHook) to the server
	err = server.AddHook(new(ExampleHook), &ExampleHookOptions{
		Server: server,
	})

	if err != nil {
		log.Fatal(err)
	}

	// Start the server
	go func() {
		err := server.Serve()
		if err != nil {
			log.Fatal(err)
		}
	}()

	<-done
	server.Log.Warn("caught signal, stopping...")
	_ = server.Close()
	server.Log.Info("main.go finished")
}

type Topic string
type PublicKeyStr string
type PublicKeyState int64

// type AggregateSignatureMinSig = blst.P1Aggregate

type TopicChk struct {
	clocks map[PublicKeyStr]uint64
	// acks         *simplelru.LRU[int, MultiAck]
	keyDirectory *patricia.Trie
}

type MultiAck struct {
	// signature   *AggregateSignatureMinSig
	timestamp   *timestamp.Timestamp
	message     []byte
	pendingAcks map[PublicKeyStr][]uint64 // message id
}

type ExampleHookOptions struct {
	Server      *mqtt.Server
	connections map[*mqtt.Client]PublicKeyStr
	topicChk    map[Topic]TopicChk
}

const (
	Disconnected PublicKeyState = iota // 0
	Connected                          // 1
)

// TODO: On disconnect, we need to flag it in the key directory tree too

// Future work
// [1] When state related to a literal topic changes (cleanup, ...),
// 	   we should clean up the vector clock too

type ExampleHook struct {
	mqtt.HookBase
	config *ExampleHookOptions
}

func (h *ExampleHook) ID() string {
	return "events-example"
}

func (h *ExampleHook) Provides(b byte) bool {
	return bytes.Contains([]byte{
		mqtt.OnConnect,
		mqtt.OnDisconnect,
		mqtt.OnSubscribed,
		mqtt.OnUnsubscribed,
		// mqtt.OnPublished,
		// mqtt.OnPublish,
		mqtt.OnSelectSubscribers,
		mqtt.OnPacketProcessed,
	}, []byte{b})
}

func (h *ExampleHook) Init(config any) error {
	h.Log.Info("initialised")
	if _, ok := config.(*ExampleHookOptions); !ok && config != nil {
		return mqtt.ErrInvalidConfigType
	}

	h.config = config.(*ExampleHookOptions)
	if h.config.Server == nil {
		return mqtt.ErrInvalidConfigType
	}
	h.config.connections = make(map[*mqtt.Client]PublicKeyStr)
	h.config.topicChk = make(map[Topic]TopicChk)
	return nil
}

// subscribeCallback handles messages for subscribed topics
func (h *ExampleHook) subscribeCallback(cl *mqtt.Client, sub packets.Subscription, pk packets.Packet) {
	h.Log.Info("hook subscribed message", "client", cl.ID, "topic", pk.TopicName)
}

func (h *ExampleHook) OnConnect(cl *mqtt.Client, pk packets.Packet) error {
	h.Log.Info("client connected", "client", cl.ID)

	// Require the CHK flag to be set
	if !pk.Connect.ChkFlag {
		return packets.ErrChkFlagRequired
	}

	// Validate public key
	valid := packets.VerifyPayloadSignature(pk.Connect.PublicKey, pk.Connect.PublicKey, pk.Connect.Signature)
	if !valid {
		return packets.ErrProtocolViolationFlagChkInvalidSignature
	}
	// Stringify the public key
	publicKeyStr := PublicKeyStr(pk.Connect.PublicKey)

	// Disconnect when the same public key is already connected
	for existingCl, publicKey := range h.config.connections {
		if publicKey == publicKeyStr {
			existingCl.Net.Conn.Close()
		}
	}

	// Install the connection in the hook
	h.config.connections[cl] = publicKeyStr

	// Example demonstrating how to subscribe to a topic within the hook.
	// h.config.Server.Subscribe("hook/direct/publish", 1, h.subscribeCallback)

	// Example demonstrating how to publish a message within the hook
	// err := h.config.Server.Publish("hook/direct/publish", []byte("packet hook message"), false, 0)
	// if err != nil {
	// 	h.Log.Error("hook.publish", "error", err)
	// }

	return nil
}

func (h *ExampleHook) OnDisconnect(cl *mqtt.Client, err error, expire bool) {
	if err != nil {
		h.Log.Info("client disconnected", "client", cl.ID, "expire", expire, "error", err)
	} else {
		h.Log.Info("client disconnected", "client", cl.ID, "expire", expire)
	}
	delete(h.config.connections, cl)
}

// func (h *Hook) OnClientExpired(cl *mqtt.Client) {
// 	h.Log.Debug("client session expired", "method", "OnClientExpired", "client", cl.ID)
// }

// func (h *Hooks) OnPublished(cl *Client, pk packets.Packet) {
// 	for _, hook := range h.GetAll() {
// 		if hook.Provides(OnPublished) {
// 			hook.OnPublished(cl, pk)
// 		}
// 	}
// }

func (h *ExampleHook) OnSelectSubscribers(subs *mqtt.Subscribers, pk packets.Packet) *mqtt.Subscribers {

	return subs
}

func (h *ExampleHook) OnSubscribed(cl *mqtt.Client, pk packets.Packet, reasonCodes []byte) {
	h.Log.Info(fmt.Sprintf("subscribed qos=%v", reasonCodes), "client", cl.ID, "filters", pk.Filters)

	publicKey, ok := h.config.connections[cl]
	if !ok {
		h.Log.Error("public key not found for client", "client", cl.ID)
		return
	}

	h.Log.Debug("hook subscribed", "client", cl.ID, "topic", pk.TopicName, pk.Filters)
	for _, filter := range pk.Filters {
		topic := Topic(filter.Filter)
		topicChk, ok := h.config.topicChk[topic]
		if !ok {
			// Create new context for the topic
			lru, err := lru.New(10)
			if err != nil {
				h.Log.Error("failed to create LRU", err)
				return
			}
			topicChk = TopicChk{
				clocks:       make(map[PublicKeyStr]uint64),
				keyDirectory: patricia.NewTrie(),
				acks:         lru,
			}
			// TODO Monitor changes in pk.Filters!
			// Maybe through OnSelectSubscribers ?
			h.config.topicChk[topic] = topicChk
		}
		topicChk.keyDirectory.Insert(patricia.Prefix(publicKey), publicKey)
	}

	// TODO Should we send a commitment to the subscriber here?
	// TODO Upload a commitment to the public clone of the key directory
}

func (h *ExampleHook) OnUnsubscribed(cl *mqtt.Client, pk packets.Packet) {
	h.Log.Info("unsubscribed", "client", cl.ID, "filters", pk.Filters)
}

// func (h *ExampleHook) OnPublish(cl *mqtt.Client, pk packets.Packet) (packets.Packet, error) {
// 	h.Log.Info("received from client", "client", cl.ID, "payload", string(pk.Payload))

// 	pkx := pk
// 	if string(pk.Payload) == "hello" {
// 		pkx.Payload = []byte("hello world")
// 		h.Log.Info("received modified packet from client", "client", cl.ID, "payload", string(pkx.Payload))
// 	}

// 	return pkx, nil
// }

// func (h *ExampleHook) OnPublished(cl *mqtt.Client, pk packets.Packet) {
// 	h.Log.Info("published to client", "client", cl.ID, "payload", string(pk.Payload))
// }

func (h *ExampleHook) OnPacketProcessed(cl *mqtt.Client, pk packets.Packet, err error) {
	h.Log.Info("received from client", "client", cl.ID, "payload", string(pk.Payload))

	switch pk.FixedHeader.Type {
	case packets.Pingreq:
		if pk.FixedHeader.Retain {
			h.Log.Info("received multiack request with CHK flag", "client", cl.ID)

			// for i,  := range h.config.topicChk["test"].acks.Values() {
			// 	if v != i+128 {
			// 		t.Fatalf("bad value: %v", v)
			// 	}
			// }

			cl.WritePacket(packets.Packet{
				FixedHeader: packets.FixedHeader{
					Type:   packets.Pingresp, // [MQTT-3.12.4-1]
					Retain: true,             // ChkFlag
				},
				Payload: []byte("multiack"), // TODO, construct result
			})
		}
	}
}
