package bsnet

import (
	"bytes"
	"encoding/binary"
	"runtime"
	"testing"

	bsmsg "github.com/ipfs/boxo/bitswap/message"
	pb "github.com/ipfs/boxo/bitswap/message/pb"
	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-msgio"
	mh "github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// Bounds on the decode costs documented on WithInboundBudget, with headroom so
// that the tests catch regressions rather than noise.
const (
	maxAllocatedPerWireByte = 256
	maxHeldPerWireByte      = 48
	maxAllocatedPerMessage  = 100 << 20
	maxHeldPerMessage       = 40 << 20
)

// smallestElements returns messages of n of the smallest elements of each
// kind: empty ones, which cost the most to decode per wire byte, and distinct
// ones, which the decoded message keeps.
func smallestElements(t *testing.T, n int) map[string]*pb.Message {
	identity := func(i int) []byte {
		h, err := mh.Sum(binary.AppendUvarint(nil, uint64(i)), mh.IDENTITY, -1)
		require.NoError(t, err)
		return cid.NewCidV1(cid.Raw, h).Bytes()
	}
	messages := map[string]*pb.Message{
		"empty wantlist entries":    {Wantlist: &pb.Message_Wantlist{}},
		"empty payload blocks":      {},
		"empty block presences":     {},
		"empty v0 blocks":           {},
		"distinct v0 blocks":        {},
		"distinct wantlist entries": {Wantlist: &pb.Message_Wantlist{}},
		"distinct block presences":  {},
	}
	for i := range n {
		messages["empty wantlist entries"].Wantlist.Entries = append(messages["empty wantlist entries"].Wantlist.Entries, &pb.Message_Wantlist_Entry{})
		messages["empty payload blocks"].Payload = append(messages["empty payload blocks"].Payload, &pb.Message_Block{})
		messages["empty block presences"].BlockPresences = append(messages["empty block presences"].BlockPresences, &pb.Message_BlockPresence{})
		messages["empty v0 blocks"].Blocks = append(messages["empty v0 blocks"].Blocks, []byte{})
		messages["distinct v0 blocks"].Blocks = append(messages["distinct v0 blocks"].Blocks, binary.AppendUvarint(nil, uint64(i)))
		messages["distinct wantlist entries"].Wantlist.Entries = append(messages["distinct wantlist entries"].Wantlist.Entries, &pb.Message_Wantlist_Entry{Block: identity(i)})
		messages["distinct block presences"].BlockPresences = append(messages["distinct block presences"].BlockPresences, &pb.Message_BlockPresence{Cid: identity(i)})
	}
	return messages
}

// decodeCost returns the size of m on the wire, the bytes allocated to decode
// it with the element limit, and the bytes the decoded message holds.
func decodeCost(t *testing.T, m *pb.Message, maxElements int) (wire, allocated, held int64) {
	msg, err := proto.Marshal(m)
	require.NoError(t, err)
	require.LessOrEqual(t, len(msg), network.MessageSizeMax)
	frame := append(binary.AppendUvarint(nil, uint64(len(msg))), msg...)

	var before, decoded, kept runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	received, _, err := bsmsg.FromMsgReaderWithLimit(msgio.NewVarintReaderSize(bytes.NewReader(frame), network.MessageSizeMax), maxElements)
	runtime.ReadMemStats(&decoded)
	runtime.GC()
	runtime.ReadMemStats(&kept)
	runtime.KeepAlive(received)
	require.NotErrorIs(t, err, bsmsg.ErrTooManyElements)

	return int64(len(msg)), int64(decoded.TotalAlloc - before.TotalAlloc), int64(kept.HeapAlloc) - int64(before.HeapAlloc)
}

func TestInboundDecodeMemoryPerWireByte(t *testing.T) {
	// Small messages full of elements: the element limit does not lower the
	// cost per wire byte.
	for name, m := range smallestElements(t, DefaultMaxMessageElements-1) {
		t.Run(name, func(t *testing.T) {
			wire, allocated, held := decodeCost(t, m, DefaultMaxMessageElements)
			t.Logf("allocated %.1f, held %.1f bytes per wire byte", float64(allocated)/float64(wire), float64(held)/float64(wire))
			require.LessOrEqual(t, allocated, maxAllocatedPerWireByte*wire)
			require.LessOrEqual(t, held, maxHeldPerWireByte*wire)
		})
	}
}

func TestInboundDecodeMemoryPerMessage(t *testing.T) {
	// The most elements the limit allows, and one V0 block that fills the rest
	// of the largest message.
	for name, m := range smallestElements(t, DefaultMaxMessageElements-1) {
		t.Run(name, func(t *testing.T) {
			m.Blocks = append(m.Blocks, make([]byte, network.MessageSizeMax-proto.Size(m)-16))
			wire, allocated, held := decodeCost(t, m, DefaultMaxMessageElements)
			t.Logf("wire %.1f MB, allocated %.1f MB, held %.1f MB", float64(wire)/1e6, float64(allocated)/1e6, float64(held)/1e6)
			require.LessOrEqual(t, allocated, int64(maxAllocatedPerMessage))
			require.LessOrEqual(t, held, int64(maxHeldPerMessage))
		})
	}
}
