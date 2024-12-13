package mqtt

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/mochi-mqtt/server/v2/packets"
)

// ClientState tracks the state of the client.
type ClientState struct {
	TopicAliases    TopicAliases         // a map of topic aliases
	stopCause       atomic.Value         // reason for stopping
	Inflight        *Inflight            // a map of in-flight qos messages
	Subscriptions   *Subscriptions       // a map of the subscription filters a client maintains
	disconnected    int64                // the time the client disconnected in unix time, for calculating expiry
	outbound        chan *packets.Packet // queue for pending outbound packets
	endOnce         sync.Once            // only end once
	isTakenOver     uint32               // used to identify orphaned clients
	packetID        uint32               // the current highest packetID
	vClock          uint64               // the current vector clock
	open            context.Context      // indicate that the client is open for packet exchange
	cancelOpen      context.CancelFunc   // cancel function for open context
	outboundQty     int32                // number of messages currently in the outbound queue
	Keepalive       uint16               // the number of seconds the connection can wait
	ServerKeepalive bool                 // keepalive was set by the server
}

// SecretKey *blst.SecretKey // the private key of the client
// PublicKey *blst.P2Affine  // the public key of the client
// TODO: the receiver has to check whether the msg == public key
// sig := SignPayload(pk.Chk.Client.SecretKey, pk.Chk.Client.PublicKey.Compress())
