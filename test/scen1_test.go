package test

import (
	"os/signal"
	"syscall"
	"testing"

	"log"
	"os"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/assert"
)

func StartMQTTServer() *mqtt.Server {
	server := mqtt.New(&mqtt.Options{
		InlineClient: true,
	})
	_ = server.AddHook(new(auth.AllowHook), nil)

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

	return server
}

func Test_Scenario1_SubscribeBeforePublish(t *testing.T) {
	// 1️⃣ Start the server
	server := StartMQTTServer()
	defer server.Close()

	// 2️⃣ Generate BLS key pair
	secretKey, publicKey := GenerateKeyPair()

	// 3️⃣ Subscribe to the topic "t1"
	// received := make(chan []byte)
	callbackFn := func(cl *mqtt.Client, sub packets.Subscription, pk packets.Packet) {
		// received <- pk.Payload
		// msg := received
		msg := pk.Payload
		message := msg[:len(msg)-96]   // Remove signature
		signature := msg[len(msg)-96:] // Extract signature
		// assert.Equal(t, payload, message) // Verify payload
		assert.True(t, VerifyPayloadSignature(publicKey.Compress(), message, signature), "BLS signature should be valid")
	}
	err := server.Subscribe("t1", 1, callbackFn)
	assert.NoError(t, err, "subscribe should succeed")

	// 4️⃣ Sign and publish the payload
	payload := []byte("BLS signed message")
	signature := SignPayload(secretKey, payload)
	// payloadLen := uint32(len(payload))
	// signatureLen := uint32(len(signature))
	fullPayload := append(payload, signature...)
	err = server.Publish("t1", fullPayload, false, 0)
	assert.NoError(t, err, "publish should succeed")
	// test := VerifyPayloadSignature(publicKey.Compress(), payload, signature)
	// assert.NoError(t, test, "publish should succeed")

	// 5️⃣ Verify the message was received and its signature is valid
	// select {
	// case msg := <-received:
	// 	message := msg[:len(msg)-96]      // Remove signature
	// 	signature := msg[len(msg)-96:]    // Extract signature
	// 	assert.Equal(t, payload, message) // Verify payload
	// 	assert.True(t, VerifyPayloadSignature(publicKey, message, signature), "BLS signature should be valid")
	// case <-time.After(5 * time.Second):
	// 	t.Fatal("timeout waiting for message")
	// }
}

/*
func Test_Scenario2_PublishBeforeSubscribe(t *testing.T) {
	// 1️⃣ Start the server
	server := StartMQTTServer()
	defer server.Close()

	// 2️⃣ Generate BLS key
	secretKey, publicKey := GenerateKeyPair()

	// 3️⃣ Sign and publish two BLS-signed payloads
	payload1 := []byte("First BLS signed message")
	signature1 := SignPayload(secretKey, payload1)
	fullPayload1 := append(payload1, signature1...)
	err := server.Publish("t1", fullPayload1, false, 0)
	assert.NoError(t, err, "first publish should succeed")

	payload2 := []byte("Second BLS signed message")
	signature2 := SignPayload(secretKey, payload2)
	fullPayload2 := append(payload2, signature2...)
	err = server.Publish("t1", fullPayload2, false, 0)
	assert.NoError(t, err, "second publish should succeed")

	// 4️⃣ Subscribe to the topic "t1"
	received := make(chan []byte, 2)
	callbackFn := func(cl *mqtt.Client, sub packets.Subscription, pk packets.Packet) {
		received <- pk.Payload
	}
	err = server.Subscribe("t1", 1, callbackFn)
	assert.NoError(t, err, "subscribe should succeed")

	// 5️⃣ Verify that two messages are received and signatures are valid
	select {
	case msg1 := <-received:
		message := msg1[:len(msg1)-96]
		signature := msg1[len(msg1)-96:]
		assert.Equal(t, payload1, message)
		assert.True(t, VerifyPayloadSignature(publicKey, message, signature), "BLS signature for message 1 should be valid")
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for first message")
	}

	select {
	case msg2 := <-received:
		message := msg2[:len(msg2)-96]
		signature := msg2[len(msg2)-96:]
		assert.Equal(t, payload2, message)
		assert.True(t, VerifyPayloadSignature(publicKey, message, signature), "BLS signature for message 2 should be valid")
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for second message")
	}
}
*/
