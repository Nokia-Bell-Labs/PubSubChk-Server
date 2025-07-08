package mqtt

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/mochi-mqtt/server/v2/packets"
)

// ClientState tracks the state of the client.
type ClientState struct {
	TopicAliases     TopicAliases                                  // a map of topic aliases
	stopCause        atomic.Value                                  // reason for stopping
	Inflight         *Inflight                                     // a map of in-flight qos messages
	Subscriptions    *Subscriptions                                // a map of the subscription filters a client maintains
	disconnected     int64                                         // the time the client disconnected in unix time, for calculating expiry
	outbound         chan *packets.Packet                          // queue for pending outbound packets
	endOnce          sync.Once                                     // only end once
	isTakenOver      uint32                                        // used to identify orphaned clients
	packetID         uint32                                        // the current highest packetID
	open             context.Context                               // indicate that the client is open for packet exchange
	cancelOpen       context.CancelFunc                            // cancel function for open context
	outboundQty      int32                                         // number of messages currently in the outbound queue
	Keepalive        uint16                                        // the number of seconds the connection can wait
	ServerKeepalive  bool                                          // keepalive was set by the server
	PublishedClocks  map[string]uint16                             // map of published clocks per topic
	SubscribedClocks map[string]map[packets.PublicKeyMinSig]uint16 //map of clocks for which the client is subscribed, per-topic and per-publisher
}

//TODO:
// - track unacked clocks
// - create Merkle Tree per message (privacy version)
// - memebrship proof keepalive timer
