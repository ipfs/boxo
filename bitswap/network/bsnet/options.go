package bsnet

import (
	"context"
	"time"

	"github.com/ipfs/boxo/bitswap/internal/defaults"
	"github.com/ipfs/boxo/bitswap/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// DefaultMaxMessageElements is the element limit boxo recommends for
// [WithMaxMessageElements]. It is not applied unless a caller passes it. It is
// twice the count at which boxo senders split their messages, so it also
// accepts messages from older boxo versions, which split only at 2 MiB: about
// 75,000 cancel entries for CIDs with 20-byte digests.
const DefaultMaxMessageElements = 2 * defaults.MaxMessageElements

// DefaultInboundBudget is the inbound budget, in wire bytes, that boxo
// recommends for [WithInboundBudget]. It is not applied unless a caller passes
// it.
const DefaultInboundBudget = 64 << 20

// DefaultInboundPeerBudget is the per-peer inbound budget, in wire bytes, that
// boxo recommends for [WithInboundPeerBudget]: two messages of the largest
// default size. It is not applied unless a caller passes it.
const DefaultInboundPeerBudget = 8 << 20

// InboundMemoryFactor is the measured upper bound of bytes allocated while
// decoding one inbound message, per wire byte, with no element limit. Divide a
// memory target by it to get a wire budget for [WithInboundBudget] or
// [WithInboundPeerBudget]. It is a measurement, not a guarantee: the bytes
// allocated by [github.com/ipfs/boxo/bitswap/message.FromMsgReader] for a
// message of the maximum size made of empty elements, as reported by
// runtime.MemStats.TotalAlloc, divided by the message size. The worst case is
// empty V0 blocks, because each of them is hashed into a block.
//
// With [WithMaxMessageElements] set to [DefaultMaxMessageElements], a message
// over the limit is rejected before it is decoded, and the measured factor is
// below 16.
const InboundMemoryFactor = 214

type NetOpt func(*Settings)

type Settings struct {
	ProtocolPrefix     protocol.ID
	SupportedProtocols []protocol.ID
	connEvtMgr         *network.ConnectEventManager

	maxMessageSize     int
	maxMessageElements int
	inboundBudget      int64
	inboundPeerBudget  int64
	inboundIdleTimeout time.Duration
	inboundReserve     InboundReserveFunc
}

func Prefix(prefix protocol.ID) NetOpt {
	return func(settings *Settings) {
		settings.ProtocolPrefix = prefix
	}
}

func SupportedProtocols(protos []protocol.ID) NetOpt {
	return func(settings *Settings) {
		settings.SupportedProtocols = protos
	}
}

// WithConnectEventManager allows to set the ConnectEventManager. Upon
// Start(), we will run SetListeners(). If not provided, an event manager will
// be created internally. This allows re-using the event manager among several
// Network instances.
func WithConnectEventManager(evm *network.ConnectEventManager) NetOpt {
	return func(settings *Settings) {
		settings.connEvtMgr = evm
	}
}

// WithMaxMessageSize sets the largest inbound message, in bytes. A peer that
// declares a larger message has its stream reset before the message is read.
// Zero or a negative value keeps the default, MessageSizeMax from go-libp2p's
// core/network package.
func WithMaxMessageSize(n int) NetOpt {
	return func(settings *Settings) {
		settings.maxMessageSize = n
	}
}

// WithMaxMessageElements sets the largest number of wantlist entries, blocks
// and block presences, in total, that one inbound message may hold. A peer
// that sends more has its stream reset. Zero or a negative value means no
// limit, which is the default. [DefaultMaxMessageElements] is the recommended
// value.
func WithMaxMessageElements(n int) NetOpt {
	return func(settings *Settings) {
		settings.maxMessageElements = n
	}
}

// WithInboundBudget sets how many wire bytes of inbound messages may be read
// and processed at once, across all streams. A message waits up to 10 seconds
// until enough of the budget is free, otherwise its stream is reset. A message
// larger than the budget takes all of it and is processed alone. While a
// message is read, its body has a deadline based on its size. Zero or a
// negative value means no budget, which is the default. [DefaultInboundBudget]
// is the recommended value, and [InboundMemoryFactor] converts a memory target
// into a budget.
func WithInboundBudget(n int64) NetOpt {
	return func(settings *Settings) {
		settings.inboundBudget = n
	}
}

// WithInboundPeerBudget sets how many wire bytes of inbound messages each peer
// may have read and processed at once, across its streams. A message waits up
// to 10 seconds until enough of the budget of its peer is free, otherwise its
// stream is reset. A message larger than the budget takes all of it. The share
// of the peer is taken before the share of [WithInboundBudget], so a peer that
// waits for its own budget does not hold the shared one. Zero or a negative
// value means no budget, which is the default. [DefaultInboundPeerBudget] is the
// recommended value.
func WithInboundPeerBudget(n int64) NetOpt {
	return func(settings *Settings) {
		settings.inboundPeerBudget = n
	}
}

// WithInboundIdleTimeout resets an inbound stream when the peer starts no new
// message within d. While a message is read, its body has a deadline of its
// own based on its size. Zero or a negative value means no timeout, which is
// the default.
//
// Boxo senders keep their stream open between messages. A message sent at the
// moment the timeout expires can be lost without an error on the sender side:
// wants are sent again later, but cancels are not. Use a timeout well above
// the 30 second rebroadcast interval of boxo senders, for example 2 minutes or
// more.
func WithInboundIdleTimeout(d time.Duration) NetOpt {
	return func(settings *Settings) {
		settings.inboundIdleTimeout = d
	}
}

// InboundReserveFunc is called for every inbound message the network admits,
// with the peer that sends it and the size it declared, before the message is
// read. It lets an
// application account for the memory the message will use. ctx ends at the
// deadline for admitting the message, 10 seconds after the network starts to
// admit it, so the function may wait for resources until then; ctx is not
// valid after the function returns. While the message is read, its body has a
// deadline based on its size. An error resets the
// stream. Otherwise release, if not nil, is called once after the receivers
// have processed the message or after reading or decoding it failed.
type InboundReserveFunc func(ctx context.Context, p peer.ID, size int) (release func(), err error)

// WithInboundReserve sets a function called for every admitted inbound
// message. When [WithInboundPeerBudget] or [WithInboundBudget] is also set, the
// function is called after the message has taken its share of the budgets. The
// default is nil.
func WithInboundReserve(f InboundReserveFunc) NetOpt {
	return func(settings *Settings) {
		settings.inboundReserve = f
	}
}
