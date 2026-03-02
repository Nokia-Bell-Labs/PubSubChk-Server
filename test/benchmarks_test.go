package test

import (
	"bytes"
	"crypto/ed25519"
	cryptorand "crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"testing"
	"time"

	// mqtt "github.com/mochi-mqtt/server/v2"
	clientrace "github.com/eclipse/paho.mqtt.golang/tracetest"
	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/tracetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	blst "github.com/supranational/blst/bindings/go"
	mt "github.com/txaty/go-merkletree"

	// Import the Paho MQTT client
	pahomqtt "github.com/eclipse/paho.mqtt.golang"
	packets "github.com/eclipse/paho.mqtt.golang/packets"
)

// TTP (Trusted Third Party) Configuration
// Modify these constants to point to your TTP server
const (
	TTPHost   = "localhost" // TTP server hostname or IP address
	TTPPort   = "8443"      // TTP server port
	TTPScheme = "http"      // Protocol scheme (http or https)
)

var brokerAddress = "tcp://localhost:1883"
var TTPAddress = TTPScheme + "://" + TTPHost + ":" + TTPPort

func StartMQTTServer() *mqtt.Server {
	server := mqtt.New(&mqtt.Options{
		Silent: true,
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

func genSecretKey() []byte {
	var ikm [32]byte
	_, err := rand.Read(ikm[:])
	if err != nil {
		log.Fatalf("Failed to generate random IKM: %v", err)
	}
	secret := blst.KeyGen(ikm[:])
	return secret.Serialize()
}
func quiet() func() {
	null, _ := os.Open(os.DevNull)
	sout := os.Stdout
	serr := os.Stderr
	os.Stdout = null
	os.Stderr = null
	log.SetOutput(null)
	return func() {
		defer null.Close()
		os.Stdout = sout
		os.Stderr = serr
		log.SetOutput(os.Stderr)
	}
}

func Test_ClientSubscribeChk(t *testing.T) {
	server := StartMQTTServer()
	defer server.Close()

	messageReceived := make(chan string, 10)

	opts := pahomqtt.NewClientOptions()
	opts.AddBroker(brokerAddress)
	opts.SetClientID("test-subscriber")
	opts.SetCleanSession(true)
	opts.SetDefaultPublishHandler(func(client pahomqtt.Client, msg pahomqtt.Message) {
		messageReceived <- string(msg.Payload())
	})
	opts.SetSecretKey(genSecretKey())
	client := pahomqtt.NewClient(opts)
	token := client.Connect()
	require.True(t, token.WaitTimeout(5*time.Second), "connection timeout")
	require.NoError(t, token.Error(), "connection failed")
	defer client.Disconnect(250)

	token = client.Subscribe("topic", 0, func(client pahomqtt.Client, msg pahomqtt.Message) {
		fmt.Printf("Received message on topic %s: %s\n", msg.Topic(), msg.Payload())
		messageReceived <- string(msg.Payload())
	})
	require.True(t, token.WaitTimeout(5*time.Second), "subscribe timeout")
	require.NoError(t, token.Error(), "subscribe failed")

}

// Benchmark_ClientSubscribeChk measures the subscribe operation with tracing
func Benchmark_ClientSubscribeChkSimple(b *testing.B) {
	defer quiet()()
	// Start tracing
	traceFile := "bench_subscribe_trace.bin"
	memFile := "bench_subscribe_mem.bin"

	if err := tracetest.StartFile(traceFile, 100<<20); err != nil {
		b.Fatalf("trace start: %v", err)
	}
	defer tracetest.Stop(traceFile)

	if err := tracetest.StartMemLog(memFile, 500*time.Millisecond); err != nil {
		b.Fatalf("StartMemLog: %v", err)
	}
	defer tracetest.StopMemLog(memFile)

	// Start server once
	server := StartMQTTServer()
	defer server.Close()

	// Allow server to stabilize
	time.Sleep(200 * time.Millisecond)

	// Run the benchmark N times
	// Generate unique client ID for each iteration
	clientID := "bench-client"

	// Create client options
	opts := pahomqtt.NewClientOptions()
	opts.AddBroker(brokerAddress)
	opts.SetClientID(clientID)
	opts.SetCleanSession(true)
	opts.SetSecretKey(genSecretKey())
	opts.SetSilent(true)

	// Create client
	client := pahomqtt.NewClient(opts)

	// Connect
	token := client.Connect()
	if !token.WaitTimeout(5 * time.Second) {
		b.Fatal("connection timeout")
	}
	if token.Error() != nil {
		b.Fatalf("connection failed: %v", token.Error())
	}

	b.ResetTimer() // Reset timer after setup
	b.ReportAllocs()
	// Subscribe operation
	for i := 0; i < b.N; i++ {
		subComplete := make(chan bool, 1)
		token = client.Subscribe(fmt.Sprintf("bench/topic%d", i), 0, func(client pahomqtt.Client, msg pahomqtt.Message) {
			// Callback - not measured
		})

		go func() {
			token.WaitTimeout(5 * time.Second)
			subComplete <- true
		}()

		// Wait for subscribe to complete
		select {
		case <-subComplete:
			if token.Error() != nil {
				b.Fatalf("subscribe failed: %v", token.Error())
			}
		case <-time.After(5 * time.Second):
			b.Fatal("subscribe timeout")
		}
	}

	// Disconnect and cleanup
	client.Disconnect(250)
}

func ClientSubscribeHelper(b *testing.B, useChk bool) {
	traceFile := "bench_subscribe_trace.bin"
	memFile := "bench_subscribe_mem.bin"

	if err := tracetest.StartFile(traceFile, 100<<20); err != nil {
		b.Fatalf("trace start: %v", err)
	}
	defer tracetest.Stop(traceFile)

	if err := tracetest.StartMemLog(memFile, 500*time.Millisecond); err != nil {
		b.Fatalf("StartMemLog: %v", err)
	}
	defer tracetest.StopMemLog(memFile)

	// Start server once
	server := StartMQTTServer()
	defer server.Close()

	// Allow server to stabilize
	time.Sleep(200 * time.Millisecond)

	// Run the benchmark N times
	// Generate unique client ID for each iteration
	clientID := "bench-client"

	// Create client options
	opts := pahomqtt.NewClientOptions()
	opts.AddBroker(brokerAddress)
	opts.SetClientID(clientID)
	opts.SetCleanSession(true)
	opts.SetSecretKey(genSecretKey())
	opts.SetSilent(true)

	// Create client
	client := pahomqtt.NewClient(opts)

	// Connect
	token := client.Connect()
	if !token.WaitTimeout(5 * time.Second) {
		b.Fatal("connection timeout")
	}
	if token.Error() != nil {
		b.Fatalf("connection failed: %v", token.Error())
	}

	b.ResetTimer() // Reset timer after setup
	b.ReportAllocs()
	// Subscribe operation
	for i := 0; i < b.N; i++ {
		subComplete := make(chan bool, 1)
		token = client.Subscribe(fmt.Sprintf("bench/topic%d", i), 0, func(client pahomqtt.Client, msg pahomqtt.Message) {
			// Callback - not measured
		})

		go func() {
			token.WaitTimeout(5 * time.Second)
			subComplete <- true
		}()

		// Wait for subscribe to complete
		select {
		case <-subComplete:
			if token.Error() != nil {
				b.Fatalf("subscribe failed: %v", token.Error())
			}
		case <-time.After(5 * time.Second):
			b.Fatal("subscribe timeout")
		}
	}

	// Disconnect and cleanup
	client.Disconnect(250)
}

// func Benchmark_ClientSubscribeExistingTopics(b *testing.B) {
// 	defer quiet()()

// 	// Start tracing
// 	chk := []bool{true, false}
// 	for _, useChk := range chk {
// 		b.Run(fmt.Sprintf("SubscribeChk_%v", useChk), func(b *testing.B) {
// 			ClientSubscribeHelper(b, useChk)
// 		})
// 	}
// }

func Test_PahoClientPublishAndSubscribe(t *testing.T) {
	server := StartMQTTServer()
	defer server.Close()

	messageReceived := make(chan string, 10)

	subscriberOpts := pahomqtt.NewClientOptions()
	subscriberOpts.AddBroker(brokerAddress)
	subscriberOpts.SetClientID("test-subscriber")
	subscriberOpts.SetCleanSession(true)

	subscriber := pahomqtt.NewClient(subscriberOpts)
	token := subscriber.Connect()
	require.True(t, token.WaitTimeout(5*time.Second), "subscriber connection timeout")
	require.NoError(t, token.Error(), "subscriber connection failed")
	defer subscriber.Disconnect(250)

	token = subscriber.Subscribe("topic", 0, func(client pahomqtt.Client, msg pahomqtt.Message) {
		fmt.Printf("Subscriber received: %s\n", msg.Payload())
		messageReceived <- string(msg.Payload())
	})
	require.True(t, token.WaitTimeout(5*time.Second), "subscribe timeout")
	require.NoError(t, token.Error(), "subscribe failed")

	// Give subscription time to register
	time.Sleep(100 * time.Millisecond)

	publisherOpts := pahomqtt.NewClientOptions()
	publisherOpts.AddBroker(brokerAddress)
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

// spawnPreSubscribers connects n clients and subscribes them to topic (same topic).
func spawnPreSubscribers(t testing.TB, brokerAddr string, topics []string, n int, useChk bool) []pahomqtt.Client {
	clients := make([]pahomqtt.Client, 0, n)
	for i := 0; i < n; i++ {
		opts := pahomqtt.NewClientOptions().
			AddBroker(brokerAddr).
			SetClientID(fmt.Sprintf("pr%d%d", n, i)).
			SetCleanSession(true)
		if useChk {
			opts.SetSecretKey(genSecretKey())
		}
		opts.SetSilent(true)

		cl := pahomqtt.NewClient(opts)
		tok := cl.Connect()
		if !tok.WaitTimeout(5*time.Second) || tok.Error() != nil {
			t.Fatalf("pre client connect failed: %v", tok.Error())
		}
		for _, topic := range topics {
			tok = cl.Subscribe(topic, 1, nil)
			<-tok.Done()
			if !tok.WaitTimeout(5*time.Second) || tok.Error() != nil {
				t.Fatalf("pre client subscribe failed: %v", tok.Error())
			}
		}
		clients = append(clients, cl)
	}
	return clients
}

func disconnectAll(clients []pahomqtt.Client) {
	log.Println("Disconnecting all pre-subscribers")
	for _, c := range clients {
		c.Disconnect(50)
	}
}

// Benchmarks a single client's subscribe when N others already subscribed.
func Benchmark_ClientSubscribeExistingTopics(b *testing.B) {
	defer quiet()()

	server := StartMQTTServer()
	defer server.Close()
	time.Sleep(200 * time.Millisecond)

	preCounts := []int{15, 63, 127, 255}
	// preCounts := []int{255}
	// useChkVals := []bool{true}
	useChkVals := []bool{true, false}
	broker := brokerAddress
	topic := "topic"
	chk := ""

	// Get run ID from environment variable
	runID := os.Getenv("RUN_ID")
	if runID == "" {
		runID = "1"
	}
	baseFolder := fmt.Sprintf("subscribe%s/", runID)

	for _, preN := range preCounts {
		for _, useChk := range useChkVals {
			if useChk {
				chk = "chk_"
			} else {
				chk = ""
			}
			log.Println("Benchmarking subscribe with ", preN, " pre-subscribers, chk=", useChk)
			name := fmt.Sprintf("%s%d", chk, preN)

			b.Run(name, func(b *testing.B) {
				// Create directory if it doesn't exist
				if err := os.MkdirAll(baseFolder, 0755); err != nil {
					b.Fatalf("failed to create directory: %v", err)
				}

				// Tracing per sub-benchmark
				traceFile := fmt.Sprintf("subscribe_%s.bin", name)
				memFile := fmt.Sprintf("subscribe_mem_%s.bin", name)
				if err := tracetest.StartFile(baseFolder+traceFile, 1<<20); err != nil {
					b.Fatalf("trace start: %v", err)
				}
				defer tracetest.Stop(baseFolder + traceFile)
				if err := tracetest.StartMemLog(baseFolder+memFile, 50*time.Millisecond); err != nil {
					b.Fatalf("StartMemLog: %v", err)
				}
				defer tracetest.StopMemLog(baseFolder + memFile)
				if err := clientrace.StartFile(baseFolder+"cli"+traceFile, 1<<20); err != nil {
					b.Fatalf("trace start: %v", err)
				}
				defer clientrace.Stop(baseFolder + "cli" + traceFile)
				if err := clientrace.StartMemLog(baseFolder+"cli"+memFile, 50*time.Millisecond); err != nil {
					b.Fatalf("StartMemLog: %v", err)
				}
				defer clientrace.StopMemLog(baseFolder + "cli" + memFile)

				// Pre-warm: N already subscribed clients on the same topic
				preSubs := spawnPreSubscribers(b, broker, []string{topic}, preN, useChk)
				defer disconnectAll(preSubs)
				time.Sleep(3 * time.Second)
				b.ReportAllocs()
				b.ResetTimer()
				// b.StopTimer() // we will measure only the Subscribe token completion

				durs := make([]time.Duration, 0, b.N)

				for i := 0; i < b.N; i++ {
					// Create and connect a fresh "probe" client (not measured)
					opts := pahomqtt.NewClientOptions().
						AddBroker(broker).
						SetClientID(fmt.Sprintf("measured-%d-%d", preN, i)).
						SetCleanSession(true).
						SetSilent(true)
					if useChk {
						opts.SetSecretKey(genSecretKey())
					}
					probe := pahomqtt.NewClient(opts)

					tok := probe.Connect()
					if !tok.WaitTimeout(5*time.Second) || tok.Error() != nil {
						b.Fatalf("probe connect failed: %v", tok.Error())
					}
					b.StartTimer()
					start := time.Now()
					// Measure only the subscribe until completion
					tok = probe.Subscribe(topic, 0, nil)
					if !tok.WaitTimeout(5 * time.Second) {
						b.Fatal("subscribe timeout")
					}
					if tok.Error() != nil {
						b.Fatalf("subscribe failed: %v", tok.Error())
					}
					b.StopTimer()
					elapsed := time.Since(start)
					durs = append(durs, elapsed)
					b.StopTimer()
					// Cleanup (not measured)
					time.Sleep(50 * time.Millisecond)
					probe.Disconnect(50)
					time.Sleep(50 * time.Millisecond)
				}
				// --- Compute mean/stddev in ns and report as extra metrics ---
				var sum, sumSq float64
				for _, d := range durs {
					x := float64(d.Nanoseconds())
					sum += x
					sumSq += x * x
				}
				n := float64(len(durs))
				mean := sum / n
				variance := sumSq/n - mean*mean
				if variance < 0 {
					variance = 0 // numeric safety
				}
				stddev := math.Sqrt(variance)

				// Attach extra metrics; Go's ns/op is over the whole loop, but you get
				// nicer labels for plotting.
				b.ReportMetric(mean, "ns/addSub_mean")
				b.ReportMetric(stddev, "ns/addSub_stddev")
			})
		}
	}
}

func Benchmark_ProveMembership(b *testing.B) {
	defer quiet()()
	server := StartMQTTServer()
	time.Sleep(200 * time.Millisecond)

	preSubscribers := []int{1, 15, 31, 63, 127, 255}
	// preSubscribers := []int{}
	nTopicsMax := []int{1, 5, 10, 20} //, 50, 100}
	// nTopicsMax := []int{}
	broker := brokerAddress
	topic := "topic"
	useChk := true

	// Get run ID from environment variable
	runID := os.Getenv("RUN_ID")
	if runID == "" {
		runID = "1"
	}
	baseFolder := fmt.Sprintf("membership%s/", runID)

	for _, nSubs := range preSubscribers {
		nTopics := 1
		name := fmt.Sprintf("%d_%d", nSubs, nTopics)
		time.Sleep(1 * time.Second)
		b.Run(name, func(b *testing.B) {
			// Tracing per sub-benchmark
			// Create directory if it doesn't exist
			if err := os.MkdirAll(baseFolder, 0755); err != nil {
				b.Fatalf("failed to create directory: %v", err)
			}
			traceFile := fmt.Sprintf("membership_chk_%s.bin", name)
			memFile := fmt.Sprintf("membership_mem_chk_%s.bin", name)
			if err := tracetest.StartFile(baseFolder+traceFile, 1<<20); err != nil {
				b.Fatalf("trace start: %v", err)
			}
			defer tracetest.Stop(baseFolder + traceFile)
			if err := tracetest.StartMemLog(baseFolder+memFile, 50*time.Millisecond); err != nil {
				b.Fatalf("StartMemLog: %v", err)
			}
			defer tracetest.StopMemLog(baseFolder + memFile)
			if err := clientrace.StartFile(baseFolder+"cli"+traceFile, 1<<20); err != nil {
				b.Fatalf("trace start: %v", err)
			}
			defer clientrace.Stop(baseFolder + "cli" + traceFile)
			if err := clientrace.StartMemLog(baseFolder+"cli"+memFile, 50*time.Millisecond); err != nil {
				b.Fatalf("StartMemLog: %v", err)
			}
			defer clientrace.StopMemLog(baseFolder + "cli" + memFile)

			// Pre-warm: N already subscribed clients on the same topic
			preSubs := spawnPreSubscribers(b, broker, []string{topic}, nSubs, useChk)
			defer disconnectAll(preSubs)
			time.Sleep(3 * time.Second)
			b.ReportAllocs()
			b.ResetTimer()
			b.StopTimer()

			durs := make([]time.Duration, 0, b.N)
			for i := 0; i < b.N; i++ {
				// Create and connect a fresh "probe" client (not measured)
				opts := pahomqtt.NewClientOptions().
					AddBroker(broker).
					SetClientID(fmt.Sprintf("m%d%d", nSubs, i)).
					SetCleanSession(true).
					SetSilent(true)
				if useChk {
					opts.SetSecretKey(genSecretKey())
				}
				probe := pahomqtt.NewClient(opts)

				tok := probe.Connect()
				if !tok.WaitTimeout(5*time.Second) || tok.Error() != nil {
					b.Fatalf("probe connect failed: %v", tok.Error())
				}
				tok = probe.Subscribe(topic, 0, nil)
				if !tok.WaitTimeout(5 * time.Second) {
					b.Fatal("subscribe timeout")
				}
				if tok.Error() != nil {
					b.Fatalf("subscribe failed: %v", tok.Error())
				}
				log.Println("Iteration ", i)
				b.StartTimer()
				start := time.Now()
				tok = probe.MembershipRequest([]string{topic})
				if !tok.WaitTimeout(5 * time.Second) {
					b.Fatal("membership request timeout")
				}

				//eventually add here the root pulling from TTP
				b.StopTimer()
				elapsed := time.Since(start)
				durs = append(durs, elapsed)
				// Cleanup (not measured)
				time.Sleep(50 * time.Millisecond)
				probe.Disconnect(50)
				time.Sleep(50 * time.Millisecond)
			}
			// --- Compute mean/stddev in ns and report as extra metrics ---
			var sum, sumSq float64
			for _, d := range durs {
				x := float64(d.Nanoseconds())
				sum += x
				sumSq += x * x
			}
			n := float64(len(durs))
			mean := sum / n
			variance := sumSq/n - mean*mean
			if variance < 0 {
				variance = 0 // numeric safety
			}
			stddev := math.Sqrt(variance)
			// Attach extra metrics; Go's ns/op is over the whole loop, but you get
			// nicer labels for plotting.
			b.ReportMetric(mean, "ns/membership_mean")
			b.ReportMetric(stddev, "ns/membership_stddev")
		})
	}
	server.Close()
	time.Sleep(200 * time.Millisecond)
	server = StartMQTTServer()
	defer server.Close()
	for _, nTopics := range nTopicsMax {
		nSubs := 3
		name := fmt.Sprintf("%d_%d", nSubs, nTopics)

		b.Run(name, func(b *testing.B) {
			path := "membership/"
			// Create directory if it doesn't exist
			if err := os.MkdirAll(path, 0755); err != nil {
				b.Fatalf("failed to create directory: %v", err)
			}
			// Tracing per sub-benchmark
			traceFile := fmt.Sprintf("membership_chk_%s.bin", name)
			memFile := fmt.Sprintf("membership_mem_chk_%s.bin", name)
			if err := tracetest.StartFile(path+traceFile, 1<<20); err != nil {
				b.Fatalf("trace start: %v", err)
			}
			defer tracetest.Stop(path + traceFile)
			if err := tracetest.StartMemLog(path+memFile, 50*time.Millisecond); err != nil {
				b.Fatalf("StartMemLog: %v", err)
			}
			defer tracetest.StopMemLog(path + memFile)
			if err := clientrace.StartFile(path+"cli"+traceFile, 1<<20); err != nil {
				b.Fatalf("trace start: %v", err)
			}
			defer clientrace.Stop(path + "cli" + traceFile)
			if err := clientrace.StartMemLog(path+"cli"+memFile, 50*time.Millisecond); err != nil {
				b.Fatalf("StartMemLog: %v", err)
			}
			defer clientrace.StopMemLog(path + "cli" + memFile)

			// Pre-warm: N already subscribed clients on the same topic
			topics := make([]string, 0, nTopics)
			for i := 0; i < nTopics; i++ {
				topics = append(topics, fmt.Sprintf("topic_%d", i))
			}
			preSubs := spawnPreSubscribers(b, broker, topics, nSubs, useChk)

			defer disconnectAll(preSubs)
			time.Sleep(3 * time.Second)
			b.ReportAllocs()
			b.ResetTimer()
			b.StopTimer()

			durs := make([]time.Duration, 0, b.N)

			for i := 0; i < b.N; i++ {
				// Create and connect a fresh "probe" client (not measured)
				opts := pahomqtt.NewClientOptions().
					AddBroker(broker).
					SetClientID(fmt.Sprintf("m%d%d", nTopics, i)).
					SetCleanSession(true).
					SetSilent(true)
				if useChk {
					opts.SetSecretKey(genSecretKey())
				}
				probe := pahomqtt.NewClient(opts)

				tok := probe.Connect()
				if !tok.WaitTimeout(5*time.Second) || tok.Error() != nil {
					b.Fatalf("probe connect failed: %v", tok.Error())
				}
				for _, topic := range topics {
					tok = probe.Subscribe(topic, 0, nil)
					if !tok.WaitTimeout(5 * time.Second) {
						b.Fatal("subscribe timeout")
					}
					if tok.Error() != nil {
						b.Fatalf("subscribe failed: %v", tok.Error())
					}
				}
				time.Sleep(1 * time.Second)
				b.StartTimer()
				start := time.Now()
				tok = probe.MembershipRequest(topics)
				if !tok.WaitTimeout(5 * time.Second) {
					b.Fatal("membership request timeout")
				}

				//eventually add here the root pulling from TTP
				b.StopTimer()
				elapsed := time.Since(start)
				durs = append(durs, elapsed)
				// Cleanup (not measured)
				time.Sleep(50 * time.Millisecond)
				probe.Disconnect(50)
				time.Sleep(50 * time.Millisecond)
			}
			// --- Compute mean/stddev in ns and report as extra metrics ---
			var sum, sumSq float64
			for _, d := range durs {
				x := float64(d.Nanoseconds())
				sum += x
				sumSq += x * x
			}
			n := float64(len(durs))
			mean := sum / n
			variance := sumSq/n - mean*mean
			if variance < 0 {
				variance = 0 // numeric safety
			}
			stddev := math.Sqrt(variance)

			// Attach extra metrics; Go's ns/op is over the whole loop, but you get
			// nicer labels for plotting.
			b.ReportMetric(mean, "ns/membership_mean")
			b.ReportMetric(stddev, "ns/membership_stddev")
		})
	}
}

func getAggPk(t *testing.B, topics []string) map[string][]byte {
	payload, err := json.Marshal(map[string][]string{"topics": topics})
	if err != nil {
		t.Fatalf("Failed to marshal topics: %v", err)
	}
	req, err := http.NewRequest("GET", fmt.Sprintf("%s/aggpk", TTPAddress), bytes.NewBuffer(payload))
	if err != nil {
		t.Fatalf("Failed to create HTTP request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("HTTP request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Unexpected HTTP status: %s", resp.Status)
	}
	// Decode the response
	var pkMap map[string][]byte
	if err := json.NewDecoder(resp.Body).Decode(&pkMap); err != nil {
		t.Fatalf("Failed to decode response: %v", err)
	}
	log.Println("Received response from TTP")
	return pkMap
}

func verifyMultiAck(t *testing.B, topics []string, keys map[string][]byte, multiacks map[string]packets.MultiAckStruct, messages map[string][]byte, id string) bool {
	clientrace.Mark(time.Now().UnixNano(), tracetest.MultiAckValidationStarted, id, 0)

	//This section gets the aggregate PK from the key transparency service - we can implement it internally as well.
	dst := []byte("BLS_SIG_BLS12381G1_XMD:SHA-256_SSWU_RO_PUBSUBCHK_NUL_")
	for topic, pk := range keys {
		if !slices.Contains(topics, topic) {
			t.Fatalf("Received unexpected topic in keys: %s", topic)
		}
		pk := new(blst.P2Affine).Uncompress(pk)
		// log.Println(pk.Compress())
		//the 1 encoded as uint16 is the clock value. It must be collected from the publish message
		buf := make([]byte, 2)
		binary.BigEndian.PutUint16(buf, uint16(1))
		data := append(messages[topic], buf...)
		if !new(blst.P1Affine).Uncompress(multiacks[topic].Signature).Verify(true, pk, false, data, []byte(dst)) {
			t.Fatalf("Signature verification failed for topic %s", topic)
		}
	}
	clientrace.Mark(time.Now().UnixNano(), tracetest.MultiAckValidationDone, id, 0)
	return true

}

func cleanTTP(b *testing.B) {
	req, err := http.NewRequest("GET", fmt.Sprintf("%s/cleanall", TTPAddress), nil)
	if err != nil {
		b.Fatalf("Failed to create HTTP request: %v", err)
	}
	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		b.Fatalf("HTTP request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b.Fatalf("Unexpected HTTP status: %s", resp.Status)
	}
}

// this benchmark measures the multiack request overhead and extracts the puback processing overhead
func Benchmark_MultiAck(b *testing.B) {
	defer quiet()()
	server := StartMQTTServer()
	time.Sleep(200 * time.Millisecond)
	//sets the number of subscribers to the same topic acknowledging
	preSubscribers := []int{1, 15, 31, 63, 127, 255}
	// preSubscribers := []int{}
	//sets the number of publishers publishing on the same topic simultaneously
	// prePublishers := []int{0, 15, 63, 127, 256}
	//sets the number of topics to which each publisher is publishing
	nTopicsMax := []int{1, 3, 5, 7, 10}
	// nTopicsMax := []int{}
	broker := brokerAddress
	topic := "topic"
	useChk := true

	// Get run ID from environment variable
	runID := os.Getenv("RUN_ID")
	if runID == "" {
		runID = "1"
	}
	baseFolder := fmt.Sprintf("multiack%s/", runID)

	for _, nSubs := range preSubscribers {
		nPubs := 1
		nTopics := 1
		name := fmt.Sprintf("%d_%d_%d", nSubs, nPubs, nTopics)
		size := 1000 //payload size in bytes
		time.Sleep(1 * time.Second)
		b.Run(name, func(b *testing.B) {
			// Create directory if it doesn't exist
			if err := os.MkdirAll(baseFolder, 0755); err != nil {
				b.Fatalf("failed to create directory: %v", err)
			}

			// Tracing per sub-benchmark
			traceFile := fmt.Sprintf("multiack_chk_%s.bin", name)
			memFile := fmt.Sprintf("multiack_mem_chk_%s.bin", name)
			if err := tracetest.StartFile(baseFolder+traceFile, 1<<20); err != nil {
				b.Fatalf("trace start: %v", err)
			}
			defer tracetest.Stop(baseFolder + traceFile)
			if err := tracetest.StartMemLog(baseFolder+memFile, 50*time.Millisecond); err != nil {
				b.Fatalf("StartMemLog: %v", err)
			}
			defer tracetest.StopMemLog(baseFolder + memFile)
			if err := clientrace.StartFile(baseFolder+"cli"+traceFile, 1<<20); err != nil {
				b.Fatalf("trace start: %v", err)
			}
			defer clientrace.Stop(baseFolder + "cli" + traceFile)
			if err := clientrace.StartMemLog(baseFolder+"cli"+memFile, 50*time.Millisecond); err != nil {
				b.Fatalf("StartMemLog: %v", err)
			}
			defer clientrace.StopMemLog(baseFolder + "cli" + memFile)

			// Pre-warm: N already subscribed clients on the same topic
			preSubs := spawnPreSubscribers(b, broker, []string{topic}, nSubs, useChk)
			defer disconnectAll(preSubs)
			time.Sleep(3 * time.Second)
			b.ReportAllocs()
			b.ResetTimer()
			b.StopTimer()

			durs := make([]time.Duration, 0, b.N)
			m_all := make([][]byte, 20)
			for i := range m_all {
				m_all[i] = make([]byte, size)
				for k := range m_all[i] {
					m_all[i][k] = byte('A' + rand.Intn(26))
				}
			}
			//benchmark loop only controls publishers
			for i := 0; i < b.N; i++ {
				// Create and connect a fresh "probe" client (not measured)
				opts := pahomqtt.NewClientOptions().
					AddBroker(broker).
					SetClientID(fmt.Sprintf("pub%d%d", nSubs, i)).
					SetCleanSession(true).
					SetSilent(true)
				if useChk {
					opts.SetSecretKey(genSecretKey())
				}
				probe := pahomqtt.NewClient(opts)

				tok := probe.Connect()
				id := fmt.Sprintf("pub%d%d", nSubs, i)
				if !tok.WaitTimeout(5*time.Second) || tok.Error() != nil {
					b.Fatalf("probe connect failed: %v", tok.Error())
				}
				m := m_all[rand.Intn(len(m_all))]
				// m := []byte("Please all acknowledge this message!")
				tok = probe.Publish(topic, 1, false, m)
				// tok = probe.Subscribe(topic, 0, nil)
				if !tok.WaitTimeout(5 * time.Second) {
					b.Fatal("publish timeout")
				}
				if tok.Error() != nil {
					b.Fatalf("publish failed: %v", tok.Error())
				}
				time.Sleep(1 * time.Second)
				b.StartTimer()
				start := time.Now()
				pkchan := make(chan map[string][]byte, 1)
				go func() {
					clientrace.Mark(time.Now().UnixNano(), tracetest.MultiAckPubkeyRequestStarted, id, 0)
					// curr := time.Now()
					keys := getAggPk(b, []string{topic})
					// log.Println("TTP fetch time: ", time.Since(curr))
					clientrace.Mark(time.Now().UnixNano(), tracetest.MultiAckPubkeyRequestReceived, id, 0)
					pkchan <- keys
				}()
				tok = probe.MultiAckRequest([]string{topic}, []uint16{1})
				if !tok.WaitTimeout(5 * time.Second) {
					b.Fatal("multiack timeout")
				}
				multisignatures := tok.(*pahomqtt.MultiAckToken).Signatures()
				keys := <-pkchan
				_ = verifyMultiAck(b, []string{topic}, keys, multisignatures, map[string][]byte{topic: m}, id)
				clientrace.Mark(time.Now().UnixNano(), tracetest.MultiAckDone, id, 0)
				//eventually add here the root pulling from TTP
				b.StopTimer()
				elapsed := time.Since(start)
				durs = append(durs, elapsed)
				// Cleanup (not measured)
				time.Sleep(50 * time.Millisecond)
				probe.Disconnect(50)
				time.Sleep(50 * time.Millisecond)
			}
			// cleanTTP(b)
			// --- Compute mean/stddev in ns and report as extra metrics ---
			var sum, sumSq float64
			for _, d := range durs {
				x := float64(d.Nanoseconds())
				sum += x
				sumSq += x * x
			}
			n := float64(len(durs))
			mean := sum / n
			variance := sumSq/n - mean*mean
			if variance < 0 {
				variance = 0 // numeric safety
			}
			stddev := math.Sqrt(variance)
			// Attach extra metrics; Go's ns/op is over the whole loop, but you get
			// nicer labels for plotting.
			b.ReportMetric(mean, "ns/membership_mean")
			b.ReportMetric(stddev, "ns/membership_stddev")
		})
	}
	server.Close()
	time.Sleep(200 * time.Millisecond)
	server = StartMQTTServer()
	defer server.Close()
	for _, nTopics := range nTopicsMax {
		nSubs := 10
		nPubs := 1
		size := 1000
		name := fmt.Sprintf("%d_%d_%d", nSubs, nPubs, nTopics)

		b.Run(name, func(b *testing.B) {
			// Create directory if it doesn't exist
			if err := os.MkdirAll(baseFolder, 0755); err != nil {
				b.Fatalf("failed to create directory: %v", err)
			}
			// Tracing per sub-benchmark
			traceFile := fmt.Sprintf("multiack_chk_%s.bin", name)
			memFile := fmt.Sprintf("multiack_mem_chk_%s.bin", name)
			if err := tracetest.StartFile(baseFolder+traceFile, 1<<20); err != nil {
				b.Fatalf("trace start: %v", err)
			}
			defer tracetest.Stop(baseFolder + traceFile)
			if err := tracetest.StartMemLog(baseFolder+memFile, 50*time.Millisecond); err != nil {
				b.Fatalf("StartMemLog: %v", err)
			}
			defer tracetest.StopMemLog(baseFolder + memFile)
			if err := clientrace.StartFile(baseFolder+"cli"+traceFile, 1<<20); err != nil {
				b.Fatalf("trace start: %v", err)
			}
			defer clientrace.Stop(baseFolder + "cli" + traceFile)
			if err := clientrace.StartMemLog(baseFolder+"cli"+memFile, 50*time.Millisecond); err != nil {
				b.Fatalf("StartMemLog: %v", err)
			}
			defer clientrace.StopMemLog(baseFolder + "cli" + memFile)

			// Pre-warm: N already subscribed clients on the same topic
			topics := make([]string, 0, nTopics)
			clocks := make([]uint16, 0, nTopics)
			for i := 0; i < nTopics; i++ {
				topics = append(topics, fmt.Sprintf("topic_%d", i))
				clocks = append(clocks, 1)
			}
			preSubs := spawnPreSubscribers(b, broker, topics, nSubs, useChk)
			defer disconnectAll(preSubs)
			time.Sleep(3 * time.Second)
			b.ReportAllocs()
			b.ResetTimer()
			b.StopTimer()

			durs := make([]time.Duration, 0, b.N)
			m_all := make([][]byte, 20)
			for i := range m_all {
				m_all[i] = make([]byte, size)
				for k := range m_all[i] {
					m_all[i][k] = byte('A' + rand.Intn(26))
				}
			}
			//benchmark loop only controls publishers
			for i := 0; i < b.N; i++ {
				// Create and connect a fresh "probe" client (not measured)
				opts := pahomqtt.NewClientOptions().
					AddBroker(broker).
					SetClientID(fmt.Sprintf("pub%d%d", nSubs, i)).
					SetCleanSession(true).
					SetSilent(true)
				if useChk {
					opts.SetSecretKey(genSecretKey())
				}
				probe := pahomqtt.NewClient(opts)

				tok := probe.Connect()
				id := fmt.Sprintf("pub%d%d", nSubs, i)
				if !tok.WaitTimeout(5*time.Second) || tok.Error() != nil {
					b.Fatalf("probe connect failed: %v", tok.Error())
				}
				m_map := make(map[string][]byte)
				for _, t := range topics {
					m := m_all[rand.Intn(len(m_all))]
					m_map[t] = m
					// m := []byte("Please all acknowledge this message!")
					tok = probe.Publish(t, 1, false, m)
					// tok = probe.Subscribe(topic, 0, nil)
					if !tok.WaitTimeout(5 * time.Second) {
						b.Fatal("publish timeout")
					}
					if tok.Error() != nil {
						b.Fatalf("publish failed: %v", tok.Error())
					}
				}

				time.Sleep(1 * time.Second)
				b.StartTimer()
				start := time.Now()
				pkchan := make(chan map[string][]byte, 1)
				go func() {
					clientrace.Mark(time.Now().UnixNano(), tracetest.MultiAckPubkeyRequestStarted, id, 0)
					// curr := time.Now()
					keys := getAggPk(b, []string{topic})
					// log.Println("TTP fetch time: ", time.Since(curr))
					clientrace.Mark(time.Now().UnixNano(), tracetest.MultiAckPubkeyRequestReceived, id, 0)
					pkchan <- keys
				}()
				tok = probe.MultiAckRequest(topics, clocks)
				if !tok.WaitTimeout(5 * time.Second) {
					b.Fatal("multiack timeout")
				}
				multisignatures := tok.(*pahomqtt.MultiAckToken).Signatures()
				keys := <-pkchan
				_ = verifyMultiAck(b, topics, keys, multisignatures, m_map, id)
				clientrace.Mark(time.Now().UnixNano(), tracetest.MultiAckDone, id, 0)
				//eventually add here the root pulling from TTP
				b.StopTimer()
				elapsed := time.Since(start)
				durs = append(durs, elapsed)
				// Cleanup (not measured)
				time.Sleep(50 * time.Millisecond)
				probe.Disconnect(50)
				time.Sleep(50 * time.Millisecond)
			}
			cleanTTP(b)
			// --- Compute mean/stddev in ns and report as extra metrics ---
			var sum, sumSq float64
			for _, d := range durs {
				x := float64(d.Nanoseconds())
				sum += x
				sumSq += x * x
			}
			n := float64(len(durs))
			mean := sum / n
			variance := sumSq/n - mean*mean
			if variance < 0 {
				variance = 0 // numeric safety
			}
			stddev := math.Sqrt(variance)
			// Attach extra metrics; Go's ns/op is over the whole loop, but you get
			// nicer labels for plotting.
			b.ReportMetric(mean, "ns/membership_mean")
			b.ReportMetric(stddev, "ns/membership_stddev")
		})
	}
}

func genMsg(n int) []byte {
	msg := make([]byte, n)
	_, _ = rand.Read(msg)
	return msg
}

func Benchmark_SignatureVerify(b *testing.B) {
	sizes := []int{1_000, 10_000, 100_000}

	// BLS (Minimal Signature) DST per IETF draft; keep consistent across runs.
	dst := []byte("BLS_SIG_BLS12381G2_XMD:SHA-256_SSWU_RO_NUL_")

	for _, size := range sizes {
		// Prepare message
		// msg := genMsg(size)

		// Prepare ed25519 keypair and signature (not measured)
		edPub, edPriv, _ := ed25519.GenerateKey(cryptorand.Reader)
		b.Run(fmt.Sprintf("ed25519_sign_%dB", size), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			b.StopTimer()
			for i := 0; i < b.N; i++ {
				msg := genMsg(size)
				b.StartTimer()
				edSig := ed25519.Sign(edPriv, msg)
				b.StopTimer()
				if !ed25519.Verify(edPub, msg, edSig) {
					b.Fatal("ed25519 verify failed")
				}
			}
		})
		// Prepare BLS keypair and signature (not measured)
		var ikm [32]byte
		_, _ = cryptorand.Read(ikm[:])
		sk := blst.KeyGen(ikm[:])
		pk := new(blst.P2Affine).From(sk)
		b.Run(fmt.Sprintf("bls_sign_%dB", size), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			b.StopTimer()
			for i := 0; i < b.N; i++ {
				msg := genMsg(size)
				b.StartTimer()
				blsSig := new(blst.P1Affine).Sign(sk, msg, dst)
				b.StopTimer()
				if !blsSig.Verify(false, pk, false, msg, dst) {
					b.Fatal("bls verify failed")
				}
			}
		})

		b.Run(fmt.Sprintf("ed25519_verify_%dB", size), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			b.StopTimer()
			for i := 0; i < b.N; i++ {
				msg := genMsg(size)
				edSig := ed25519.Sign(edPriv, msg)
				b.StartTimer()
				if !ed25519.Verify(edPub, msg, edSig) {
					b.Fatal("ed25519 verify failed")
				}
				b.StopTimer()
			}
		})
		b.Run(fmt.Sprintf("bls_verify_%dB", size), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			b.StopTimer()
			for i := 0; i < b.N; i++ {
				msg := genMsg(size)
				blsSig := new(blst.P1Affine).Sign(sk, msg, dst)
				b.StartTimer()
				if !blsSig.Verify(false, pk, false, msg, dst) {
					b.Fatal("bls verify failed")
				}
				b.StopTimer()
			}
		})
	}
}

type genericBytes struct {
	data []byte
}

func (t genericBytes) Serialize() ([]byte, error) {
	return t.data, nil
}

func Benchmark_MerkleTree(b *testing.B) {
	nleaves := []int{16, 64, 256, 1024, 4096}
	for _, n := range nleaves {
		b.Run(fmt.Sprintf("merkle_tree_%d_leaves", n), func(b *testing.B) {
			// Prepare leaves
			leaves := make([]mt.DataBlock, 0, n)
			for i := 0; i < n; i++ {
				leaves = append(leaves, &genericBytes{data: genMsg(32)}) // 32-byte leaves
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.StopTimer()
			var proofgenTime time.Duration
			var proofverifTime time.Duration
			for i := 0; i < b.N; i++ {
				// Build Merkle tree (not measured)
				tree, err := mt.New(&mt.Config{Mode: mt.ModeTreeBuild}, leaves)
				if err != nil {
					b.Fatalf("Merkle tree build failed: %v", err)
				}
				root := tree.Root
				b.StartTimer()
				curr := time.Now()
				proof, err := tree.Proof(leaves[2])
				if err != nil {
					b.Fatalf("Merkle proof generation failed: %v", err)
				}
				proofgenTime += time.Since(curr)
				// Verify proof (not measured)
				curr = time.Now()
				if ok, _ := mt.Verify(leaves[2], proof, root, nil); !ok {
					b.Fatal("Merkle proof verification failed")
				}
				proofverifTime += time.Since(curr)
				b.StopTimer()
			}
			b.ReportMetric(float64(proofgenTime.Nanoseconds())/float64(b.N), "ns/proofgen")
			b.ReportMetric(float64(proofverifTime.Nanoseconds())/float64(b.N), "ns/proofverif")
		})
	}

}

func Benchmark_AggregatePublicKeys(b *testing.B) {
	nkeys := []int{16, 64, 256, 1024, 4096}
	msg := []byte("Benchmark message for BLS public key aggregation")
	dst := []byte("BLS_SIG_BLS12381G1_XMD:SHA-256_SSWU_RO_PUBSUBCHK_NUL_")
	for _, n := range nkeys {
		b.Run(fmt.Sprintf("aggregate_%d_keys", n), func(b *testing.B) {
			pks := make([]*blst.P2Affine, 0, n)
			sigs := make([]*blst.P1Affine, 0, n)
			for i := 0; i < n; i++ {
				var ikm [32]byte
				_, _ = cryptorand.Read(ikm[:])
				sk := blst.KeyGen(ikm[:])
				pk := new(blst.P2Affine).From(sk)
				sig := new(blst.P1Affine).Sign(sk, msg, dst)
				pks = append(pks, pk)
				sigs = append(sigs, sig)
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.StopTimer()
			for i := 0; i < b.N; i++ {
				agg := new(blst.P2Aggregate)
				_ = agg.Aggregate(pks, false)
				_ = agg.ToAffine()
				b.StartTimer()
				aggSig := new(blst.P1Aggregate)
				if !aggSig.Aggregate(sigs, false) {
					b.Fatal("aggregation failed")
				}
				_ = aggSig.ToAffine()
				// Measure only aggregation time
				b.StopTimer()
			}
		})
	}
}
