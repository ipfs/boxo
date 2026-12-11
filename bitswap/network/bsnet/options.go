package bsnet

import (
	"github.com/ipfs/boxo/bitswap/network"
	"github.com/libp2p/go-libp2p/core/protocol"
)

type NetOpt func(*Settings)

type Settings struct {
	ProtocolPrefix     protocol.ID
	SupportedProtocols []protocol.ID
	connEvtMgr         *network.ConnectEventManager

	maxMessageSize int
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
