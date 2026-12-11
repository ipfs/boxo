package bsnet

import (
	"github.com/ipfs/boxo/bitswap/network"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// DefaultMaxMessageElements is the element limit boxo recommends for
// [WithMaxMessageElements]. It is not applied unless a caller passes it. It is
// above what boxo senders produce for CIDs with 32-byte digests: senders split
// messages at 2 MiB, which fits about 55,000 such cancel entries. CIDs with
// shorter digests fit more.
const DefaultMaxMessageElements = 1 << 16

type NetOpt func(*Settings)

type Settings struct {
	ProtocolPrefix     protocol.ID
	SupportedProtocols []protocol.ID
	connEvtMgr         *network.ConnectEventManager

	maxMessageSize     int
	maxMessageElements int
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
