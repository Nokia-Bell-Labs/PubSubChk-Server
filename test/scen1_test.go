package test

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"testing"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	// Import the Paho MQTT client
)

func StartMQTTServer() *mqtt.Server {
	server := mqtt.New(&mqtt.Options{
		InlineClient: true,
	})
	_ = server.AddHook(new(auth.AllowHook), nil)

	// Add a TCP listener for external clients
	tcp := listeners.NewTCP(listeners.Config{
		ID:      "t1",
		Address: ":1883",
	})
	err := server.AddListener(tcp)
	if err != nil {
		log.Fatal(err)
	}

	go func() {
		err := server.Serve()
		if err != nil {
			log.Fatal(err)
		}
	}()

	go func() {
		sigs := make(chan os.Signal, 1)
		signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
		<-sigs
		server.Close()
	}()

	// Give the server time to start
	time.Sleep(100 * time.Millisecond)

	return server
}

func Test_PahoClientSubscribe(t *testing.T) {
	// 1️⃣ Start the broker
	server := StartMQTTServer()
	defer server.Close()

	// 2️⃣ Create a channel to receive messages
	messageReceived := make(chan string, 10)

	// 3️⃣ Configure Paho MQTT client
	opts := pahomqtt.NewClientOptions()
	opts.AddBroker("tcp://localhost:1883")
	opts.SetClientID("test-subscriber")
	opts.SetCleanSession(true)
	opts.SetDefaultPublishHandler(func(client pahomqtt.Client, msg pahomqtt.Message) {
		messageReceived <- string(msg.Payload())
	})

	// 4️⃣ Create and connect the client
	client := pahomqtt.NewClient(opts)
	token := client.Connect()
	require.True(t, token.WaitTimeout(5*time.Second), "connection timeout")
	require.NoError(t, token.Error(), "connection failed")
	defer client.Disconnect(250)

	// 5️⃣ Subscribe to the topic
	token = client.Subscribe("topic", 0, func(client pahomqtt.Client, msg pahomqtt.Message) {
		fmt.Printf("Received message on topic %s: %s\n", msg.Topic(), msg.Payload())
		messageReceived <- string(msg.Payload())
	})
	require.True(t, token.WaitTimeout(5*time.Second), "subscribe timeout")
	require.NoError(t, token.Error(), "subscribe failed")

	// 6️⃣ Publish a test message from the broker (inline)
	testPayload := []byte("Hello from broker")
	err := server.Publish("topic", testPayload, false, 0)
	require.NoError(t, err, "publish should succeed")

	// 7️⃣ Verify the message was received
	select {
	case msg := <-messageReceived:
		assert.Equal(t, string(testPayload), msg, "received message should match")
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for message")
	}
}

func Test_PahoClientPublishAndSubscribe(t *testing.T) {
	// 1️⃣ Start the broker
	server := StartMQTTServer()
	defer server.Close()

	// 2️⃣ Create channels for message handling
	messageReceived := make(chan string, 10)

	// 3️⃣ Create subscriber client
	subscriberOpts := pahomqtt.NewClientOptions()
	subscriberOpts.AddBroker("tcp://localhost:1883")
	subscriberOpts.SetClientID("test-subscriber")
	subscriberOpts.SetCleanSession(true)

	subscriber := pahomqtt.NewClient(subscriberOpts)
	token := subscriber.Connect()
	require.True(t, token.WaitTimeout(5*time.Second), "subscriber connection timeout")
	require.NoError(t, token.Error(), "subscriber connection failed")
	defer subscriber.Disconnect(250)

	// 4️⃣ Subscribe to topic
	token = subscriber.Subscribe("topic", 0, func(client pahomqtt.Client, msg pahomqtt.Message) {
		fmt.Printf("Subscriber received: %s\n", msg.Payload())
		messageReceived <- string(msg.Payload())
	})
	require.True(t, token.WaitTimeout(5*time.Second), "subscribe timeout")
	require.NoError(t, token.Error(), "subscribe failed")

	// Give subscription time to register
	time.Sleep(100 * time.Millisecond)

	// 5️⃣ Create publisher client
	publisherOpts := pahomqtt.NewClientOptions()
	publisherOpts.AddBroker("tcp://localhost:1883")
	publisherOpts.SetClientID("test-publisher")
	publisherOpts.SetCleanSession(true)

	publisher := pahomqtt.NewClient(publisherOpts)
	token = publisher.Connect()
	require.True(t, token.WaitTimeout(5*time.Second), "publisher connection timeout")
	require.NoError(t, token.Error(), "publisher connection failed")
	defer publisher.Disconnect(250)

	// 6️⃣ Publish a message
	testPayload := "Hello from Paho client"
	token = publisher.Publish("topic", 0, false, testPayload)
	require.True(t, token.WaitTimeout(5*time.Second), "publish timeout")
	require.NoError(t, token.Error(), "publish failed")

	// 7️⃣ Verify the message was received
	select {
	case msg := <-messageReceived:
		assert.Equal(t, testPayload, msg, "received message should match")
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for message")
	}
}

func Test_Scenario1_SubscribeBeforePublish(t *testing.T) {
	// 1️⃣ Start the server
	server := StartMQTTServer()
	defer server.Close()

	// 2️⃣ Generate BLS key pair
	secretKey, publicKey := GenerateKeyPair()

	// 3️⃣ Subscribe to the topic "t1"
	var message []byte
	var signature []byte
	messageReceived := make(chan bool)

	callbackFn := func(cl *mqtt.Client, sub packets.Subscription, pk packets.Packet) {
		msg := pk.Payload
		message = msg[:len(msg)-96]   // Extract message
		signature = msg[len(msg)-96:] // Extract signature
		messageReceived <- true
	}
	err := server.Subscribe("t1", 1, callbackFn)
	assert.NoError(t, err, "subscribe should succeed")

	// 4️⃣ Sign and publish the payload
	payload := []byte("BLS signed message")
	signature = SignPayload(secretKey, payload)
	fullPayload := append(payload, signature...)
	err = server.Publish("t1", fullPayload, false, 0)
	assert.NoError(t, err, "publish should succeed")

	// 5️⃣ Verify the message was received and its signature is valid
	select {
	case <-messageReceived:
		assert.Equal(t, payload, message, "payload should match")
		assert.True(t, VerifyPayloadSignature(publicKey.Compress(), message, signature), "BLS signature should be valid")
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for message")
	}
}
