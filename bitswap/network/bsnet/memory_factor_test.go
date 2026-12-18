package bsnet

import (
	"bytes"
	"encoding/binary"
	"runtime"
	"testing"

	bsmsg "github.com/ipfs/boxo/bitswap/message"
	pb "github.com/ipfs/boxo/bitswap/message/pb"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-msgio"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// limitedMemoryFactor is the bound documented on InboundMemoryFactor for
// messages decoded with DefaultMaxMessageElements.
const limitedMemoryFactor = 16

// emptyElements returns a message of n empty elements of each kind. Empty
// elements are the cheapest to send and the most expensive to decode per wire
// byte.
func emptyElements(n int) map[string]*pb.Message {
	messages := map[string]*pb.Message{
		"wantlist entries": {Wantlist: &pb.Message_Wantlist{Entries: make([]*pb.Message_Wantlist_Entry, n)}},
		"payload blocks":   {Payload: make([]*pb.Message_Block, n)},
		"block presences":  {BlockPresences: make([]*pb.Message_BlockPresence, n)},
		"v0 blocks":        {Blocks: make([][]byte, n)},
	}
	for i := range n {
		messages["wantlist entries"].Wantlist.Entries[i] = &pb.Message_Wantlist_Entry{}
		messages["payload blocks"].Payload[i] = &pb.Message_Block{}
		messages["block presences"].BlockPresences[i] = &pb.Message_BlockPresence{}
		messages["v0 blocks"].Blocks[i] = []byte{}
	}
	return messages
}

// decodeFactor returns the bytes allocated to decode m with the element limit,
// per wire byte.
func decodeFactor(t *testing.T, m *pb.Message, maxElements int) float64 {
	msg, err := proto.Marshal(m)
	require.NoError(t, err)
	require.LessOrEqual(t, len(msg), network.MessageSizeMax)
	frame := append(binary.AppendUvarint(nil, uint64(len(msg))), msg...)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, _, _ = bsmsg.FromMsgReaderWithLimit(msgio.NewVarintReaderSize(bytes.NewReader(frame), network.MessageSizeMax), maxElements)
	runtime.ReadMemStats(&after)
	return float64(after.TotalAlloc-before.TotalAlloc) / float64(len(msg))
}

func TestInboundMemoryFactor(t *testing.T) {
	// Each empty element takes 2 wire bytes: a tag and a zero length.
	for name, m := range emptyElements((network.MessageSizeMax - 16) / 2) {
		t.Run(name, func(t *testing.T) {
			factor := decodeFactor(t, m, 0)
			t.Logf("%.1f bytes allocated per wire byte", factor)
			require.LessOrEqual(t, factor, float64(InboundMemoryFactor))
		})
	}
}

func TestInboundMemoryFactorWithElementLimit(t *testing.T) {
	// The most empty elements the limit allows, and one V0 block that fills
	// the rest of the message.
	const n = DefaultMaxMessageElements - 1
	for name, m := range emptyElements(n) {
		t.Run(name, func(t *testing.T) {
			m.Blocks = append(m.Blocks, make([]byte, network.MessageSizeMax-2*n-64))
			factor := decodeFactor(t, m, DefaultMaxMessageElements)
			t.Logf("%.1f bytes allocated per wire byte", factor)
			require.LessOrEqual(t, factor, float64(limitedMemoryFactor))
		})
	}
}
