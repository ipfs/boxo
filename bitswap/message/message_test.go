package message

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"testing"

	"github.com/ipfs/boxo/bitswap/client/wantlist"
	pb "github.com/ipfs/boxo/bitswap/message/pb"
	chunker "github.com/ipfs/boxo/chunker"
	blocks "github.com/ipfs/go-block-format"
	cid "github.com/ipfs/go-cid"
	"github.com/ipfs/go-test/random"
	"github.com/libp2p/go-libp2p/core/network"
	msgio "github.com/libp2p/go-msgio"
	mh "github.com/multiformats/go-multihash"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func mkFakeCid(s string) cid.Cid {
	var seed [32]byte
	copy(seed[:], s)
	rnd := random.NewSeeded(seed)
	return rnd.Cids(1)[0]
}

func TestAppendWanted(t *testing.T) {
	str := mkFakeCid("foo")
	m := New(true)
	m.AddEntry(str, 1, pb.Message_Wantlist_Block, true)

	if !wantlistContains(m.ToProtoV0().Wantlist, str) {
		t.Fail()
	}
}

func TestNewMessageFromProto(t *testing.T) {
	str := mkFakeCid("a_key")

	protoMessage := &pb.Message{
		Wantlist: &pb.Message_Wantlist{
			Entries: []*pb.Message_Wantlist_Entry{
				{Block: str.Bytes()},
			},
		},
	}

	if !wantlistContains(protoMessage.Wantlist, str) {
		t.Fail()
	}
	m, err := newMessageFromProto(protoMessage)
	if err != nil {
		t.Fatal(err)
	}

	if !wantlistContains(m.ToProtoV0().Wantlist, str) {
		t.Fail()
	}
}

func TestAppendBlock(t *testing.T) {
	strs := make([]string, 2)
	strs = append(strs, "Celeritas")
	strs = append(strs, "Incendia")

	m := New(true)
	for _, str := range strs {
		block := blocks.NewBlock([]byte(str))
		m.AddBlock(block)
	}

	// assert strings are in proto message
	for _, blockbytes := range m.ToProtoV0().GetBlocks() {
		s := bytes.NewBuffer(blockbytes).String()
		if !slices.Contains(strs, s) {
			t.Fail()
		}
	}
}

func TestWantlist(t *testing.T) {
	keystrs := []cid.Cid{mkFakeCid("foo"), mkFakeCid("bar"), mkFakeCid("baz"), mkFakeCid("bat")}
	m := New(true)
	for _, s := range keystrs {
		m.AddEntry(s, 1, pb.Message_Wantlist_Block, true)
	}
	exported := m.Wantlist()

	for _, k := range exported {
		present := false
		for _, s := range keystrs {
			if s.Equals(k.Cid) {
				present = true
			}
		}
		if !present {
			t.Logf("%v isn't in original list", k.Cid)
			t.Fail()
		}
	}
}

func TestCopyProtoByValue(t *testing.T) {
	str := mkFakeCid("foo")
	m := New(true)
	protoBeforeAppend := m.ToProtoV0()
	m.AddEntry(str, 1, pb.Message_Wantlist_Block, true)
	if wantlistContains(protoBeforeAppend.Wantlist, str) {
		t.Fail()
	}
}

func TestToNetFromNetPreservesWantList(t *testing.T) {
	original := New(true)
	original.AddEntry(mkFakeCid("M"), 1, pb.Message_Wantlist_Block, true)
	original.AddEntry(mkFakeCid("B"), 1, pb.Message_Wantlist_Block, true)
	original.AddEntry(mkFakeCid("D"), 1, pb.Message_Wantlist_Block, true)
	original.AddEntry(mkFakeCid("T"), 1, pb.Message_Wantlist_Block, true)
	original.AddEntry(mkFakeCid("F"), 1, pb.Message_Wantlist_Block, true)

	buf := new(bytes.Buffer)
	if err := original.ToNetV1(buf); err != nil {
		t.Fatal(err)
	}

	copied, _, err := FromNet(buf)
	if err != nil {
		t.Fatal(err)
	}

	if !copied.Full() {
		t.Fatal("fullness attribute got dropped on marshal")
	}

	keys := make(map[cid.Cid]bool)
	for _, k := range copied.Wantlist() {
		keys[k.Cid] = true
	}

	for _, k := range original.Wantlist() {
		if _, ok := keys[k.Cid]; !ok {
			t.Fatalf("Key Missing: \"%v\"", k)
		}
	}
}

func TestToAndFromNetMessage(t *testing.T) {
	original := New(true)
	original.AddBlock(blocks.NewBlock([]byte("W")))
	original.AddBlock(blocks.NewBlock([]byte("E")))
	original.AddBlock(blocks.NewBlock([]byte("F")))
	original.AddBlock(blocks.NewBlock([]byte("M")))

	buf := new(bytes.Buffer)
	if err := original.ToNetV1(buf); err != nil {
		t.Fatal(err)
	}

	m2, _, err := FromNet(buf)
	if err != nil {
		t.Fatal(err)
	}

	keys := make(map[cid.Cid]bool)
	for _, b := range m2.Blocks() {
		keys[b.Cid()] = true
	}

	for _, b := range original.Blocks() {
		if _, ok := keys[b.Cid()]; !ok {
			t.Fail()
		}
	}
}

func wantlistContains(wantlist *pb.Message_Wantlist, c cid.Cid) bool {
	for _, e := range wantlist.GetEntries() {
		blkCid, err := cid.Cast(e.Block)
		if err == nil && blkCid.Defined() && c.Equals(blkCid) {
			return true
		}
	}
	return false
}

func TestDuplicates(t *testing.T) {
	b := blocks.NewBlock([]byte("foo"))
	msg := New(true)

	msg.AddEntry(b.Cid(), 1, pb.Message_Wantlist_Block, true)
	msg.AddEntry(b.Cid(), 1, pb.Message_Wantlist_Block, true)
	if len(msg.Wantlist()) != 1 {
		t.Fatal("Duplicate in BitSwapMessage")
	}

	msg.AddBlock(b)
	msg.AddBlock(b)
	if len(msg.Blocks()) != 1 {
		t.Fatal("Duplicate in BitSwapMessage")
	}

	b2 := blocks.NewBlock([]byte("bar"))
	msg.AddBlockPresence(b2.Cid(), pb.Message_Have)
	msg.AddBlockPresence(b2.Cid(), pb.Message_Have)
	if len(msg.Haves()) != 1 {
		t.Fatal("Duplicate in BitSwapMessage")
	}
}

func TestBlockPresences(t *testing.T) {
	b1 := blocks.NewBlock([]byte("foo"))
	b2 := blocks.NewBlock([]byte("bar"))
	msg := New(true)

	msg.AddBlockPresence(b1.Cid(), pb.Message_Have)
	msg.AddBlockPresence(b2.Cid(), pb.Message_DontHave)
	if len(msg.Haves()) != 1 || !msg.Haves()[0].Equals(b1.Cid()) {
		t.Fatal("Expected HAVE")
	}
	if len(msg.DontHaves()) != 1 || !msg.DontHaves()[0].Equals(b2.Cid()) {
		t.Fatal("Expected HAVE")
	}

	msg.AddBlock(b1)
	if len(msg.Haves()) != 0 {
		t.Fatal("Expected block to overwrite HAVE")
	}

	msg.AddBlock(b2)
	if len(msg.DontHaves()) != 0 {
		t.Fatal("Expected block to overwrite DONT_HAVE")
	}

	msg.AddBlockPresence(b1.Cid(), pb.Message_Have)
	if len(msg.Haves()) != 0 {
		t.Fatal("Expected HAVE not to overwrite block")
	}

	msg.AddBlockPresence(b2.Cid(), pb.Message_DontHave)
	if len(msg.DontHaves()) != 0 {
		t.Fatal("Expected DONT_HAVE not to overwrite block")
	}
}

func TestAddWantlistEntry(t *testing.T) {
	b := blocks.NewBlock([]byte("foo"))
	msg := New(true)

	msg.AddEntry(b.Cid(), 1, pb.Message_Wantlist_Have, false)
	msg.AddEntry(b.Cid(), 2, pb.Message_Wantlist_Block, true)
	entries := msg.Wantlist()
	if len(entries) != 1 {
		t.Fatal("Duplicate in BitSwapMessage")
	}
	e := entries[0]
	if e.WantType != pb.Message_Wantlist_Block {
		t.Fatal("want-block should override want-have")
	}
	if e.SendDontHave != true {
		t.Fatal("true SendDontHave should override false SendDontHave")
	}
	if e.Priority != 1 {
		t.Fatal("priority should only be overridden if wants are of same type")
	}

	msg.AddEntry(b.Cid(), 2, pb.Message_Wantlist_Block, true)
	e = msg.Wantlist()[0]
	if e.Priority != 2 {
		t.Fatal("priority should be overridden if wants are of same type")
	}

	msg.AddEntry(b.Cid(), 3, pb.Message_Wantlist_Have, false)
	e = msg.Wantlist()[0]
	if e.WantType != pb.Message_Wantlist_Block {
		t.Fatal("want-have should not override want-block")
	}
	if e.SendDontHave != true {
		t.Fatal("false SendDontHave should not override true SendDontHave")
	}
	if e.Priority != 2 {
		t.Fatal("priority should only be overridden if wants are of same type")
	}

	msg.Cancel(b.Cid())
	e = msg.Wantlist()[0]
	if !e.Cancel {
		t.Fatal("cancel should override want")
	}

	msg.AddEntry(b.Cid(), 10, pb.Message_Wantlist_Block, true)
	if !e.Cancel {
		t.Fatal("want should not override cancel")
	}
}

func TestEntrySize(t *testing.T) {
	c := random.BlocksOfSize(1, 4)[0].Cid()
	e := Entry{
		Entry: wantlist.Entry{
			Cid:      c,
			Priority: 10,
			WantType: pb.Message_Wantlist_Have,
		},
		SendDontHave: true,
		Cancel:       false,
	}
	epb := e.ToPB()
	if e.Size() != proto.Size(epb) {
		t.Fatal("entry size calculation incorrect", e.Size(), proto.Size(epb))
	}
}

// TestBlockSizeLimitFitsInLibp2pMessage verifies that a single block at the
// bitswap spec limit (chunker.BlockSizeLimit, 2MiB) fits within the libp2p
// message size limit (network.MessageSizeMax, 4MiB) when serialized as a
// bitswap message. This guards the invariant that the spec block size can
// always be transferred over bitswap-over-libp2p. The test uses CIDv1 with
// raw codec and SHA2-256 multihash, matching the unixfs-v1-2025 profile.
func TestBlockSizeLimitFitsInLibp2pMessage(t *testing.T) {
	t.Parallel()

	// create a CIDv1 + raw + SHA2-256 block at exactly BlockSizeLimit
	data := make([]byte, chunker.BlockSizeLimit)
	prefix := cid.Prefix{
		Version:  1,
		Codec:    cid.Raw,
		MhType:   mh.SHA2_256,
		MhLength: -1,
	}
	c, err := prefix.Sum(data)
	if err != nil {
		t.Fatal(err)
	}
	blk, err := blocks.NewBlockWithCid(data, c)
	if err != nil {
		t.Fatal(err)
	}

	// build a bitswap message with the block
	msg := New(true)
	msg.AddBlock(blk)

	// serialize and check size fits in libp2p message limit
	buf := new(bytes.Buffer)
	if err := msg.ToNetV1(buf); err != nil {
		t.Fatal(err)
	}
	wireSize := buf.Len()
	if wireSize > network.MessageSizeMax {
		t.Fatalf("serialized message (%d bytes) exceeds network.MessageSizeMax (%d bytes)",
			wireSize, network.MessageSizeMax)
	}
	t.Logf("block=%d wire=%d limit=%d headroom=%d bytes",
		chunker.BlockSizeLimit, wireSize, network.MessageSizeMax, network.MessageSizeMax-wireSize)

	// round-trip: verify FromNet can read it back (uses MessageSizeMax as reader limit)
	m2, _, err := FromNet(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("FromNet failed: %v", err)
	}
	received := m2.Blocks()
	if len(received) != 1 {
		t.Fatalf("expected 1 block, got %d", len(received))
	}
	if len(received[0].RawData()) != chunker.BlockSizeLimit {
		t.Fatalf("expected block of %d bytes, got %d", chunker.BlockSizeLimit, len(received[0].RawData()))
	}
}

// elementsMessage returns a V1 frame with two wantlist entries, one block and
// one block presence.
func elementsMessage(t *testing.T) []byte {
	m := New(false)
	for _, c := range random.Cids(2) {
		m.AddEntry(c, 1, pb.Message_Wantlist_Have, false)
	}
	m.AddBlock(blocks.NewBlock([]byte("block")))
	m.AddHave(random.Cids(1)[0])

	buf := new(bytes.Buffer)
	if err := m.ToNetV1(buf); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestFromMsgReaderWithLimit(t *testing.T) {
	frame := elementsMessage(t)
	read := func(limit int) (BitSwapMessage, error) {
		m, _, err := FromMsgReaderWithLimit(msgio.NewVarintReaderSize(bytes.NewReader(frame), network.MessageSizeMax), limit)
		return m, err
	}

	m, err := read(4)
	if err != nil {
		t.Fatalf("message at the limit: %s", err)
	}
	if len(m.Wantlist()) != 2 || len(m.Blocks()) != 1 || len(m.Haves()) != 1 {
		t.Fatal("message at the limit was not decoded in full")
	}

	// No element type is over the limit alone, only their sum is.
	if _, err := read(3); !errors.Is(err, ErrTooManyElements) {
		t.Fatalf("expected ErrTooManyElements, got %v", err)
	}

	if _, err := read(0); err != nil {
		t.Fatalf("zero must mean no limit: %s", err)
	}
}

func TestFromMsgReaderWithLimitCountsV0Blocks(t *testing.T) {
	m := New(false)
	for _, b := range random.BlocksOfSize(2, 16) {
		m.AddBlock(b)
	}
	buf := new(bytes.Buffer)
	if err := m.ToNetV0(buf); err != nil {
		t.Fatal(err)
	}

	_, _, err := FromMsgReaderWithLimit(msgio.NewVarintReaderSize(buf, network.MessageSizeMax), 1)
	if !errors.Is(err, ErrTooManyElements) {
		t.Fatalf("expected ErrTooManyElements, got %v", err)
	}
}

func TestFromNetHasNoElementLimit(t *testing.T) {
	const entries = 1<<16 + 1
	m := New(false)
	for _, c := range random.Cids(entries) {
		m.AddEntry(c, 1, pb.Message_Wantlist_Have, false)
	}
	buf := new(bytes.Buffer)
	if err := m.ToNetV1(buf); err != nil {
		t.Fatal(err)
	}
	frame := buf.Bytes()

	fromNet, _, err := FromNet(bytes.NewReader(frame))
	if err != nil {
		t.Fatal(err)
	}
	if len(fromNet.Wantlist()) != entries {
		t.Fatalf("FromNet decoded %d entries, want %d", len(fromNet.Wantlist()), entries)
	}

	fromReader, _, err := FromMsgReader(msgio.NewVarintReaderSize(bytes.NewReader(frame), network.MessageSizeMax))
	if err != nil {
		t.Fatal(err)
	}
	if len(fromReader.Wantlist()) != entries {
		t.Fatalf("FromMsgReader decoded %d entries, want %d", len(fromReader.Wantlist()), entries)
	}
}

// readFrame decodes a raw protobuf message with the given element limit.
func readFrame(msg []byte, limit int) (BitSwapMessage, error) {
	frame := append(binary.AppendUvarint(nil, uint64(len(msg))), msg...)
	m, _, err := FromMsgReaderWithLimit(msgio.NewVarintReaderSize(bytes.NewReader(frame), network.MessageSizeMax), limit)
	return m, err
}

func TestFromMsgReaderWithLimitSumsWantlistFields(t *testing.T) {
	// Two wantlist fields of two entries each: protobuf merges them into one
	// wantlist of four entries, so the limit must count all four.
	var msg []byte
	for range 2 {
		wl := &pb.Message_Wantlist{}
		for _, c := range random.Cids(2) {
			wl.Entries = append(wl.Entries, &pb.Message_Wantlist_Entry{Block: c.Bytes()})
		}
		b, err := proto.Marshal(wl)
		if err != nil {
			t.Fatal(err)
		}
		msg = protowire.AppendTag(msg, 1, protowire.BytesType)
		msg = protowire.AppendBytes(msg, b)
	}

	m, err := readFrame(msg, 4)
	if err != nil {
		t.Fatalf("message at the limit: %s", err)
	}
	if len(m.Wantlist()) != 4 {
		t.Fatalf("expected 4 merged entries, got %d", len(m.Wantlist()))
	}
	if _, err := readFrame(msg, 3); !errors.Is(err, ErrTooManyElements) {
		t.Fatalf("expected ErrTooManyElements, got %v", err)
	}
}

func TestFromMsgReaderWithLimitRejectsBeforeDecoding(t *testing.T) {
	// Empty entries are the cheapest to send and the most expensive to
	// decode. A message over the limit must be rejected without decoding them.
	const entries = 100_000
	b, err := proto.Marshal(&pb.Message_Wantlist{Entries: make([]*pb.Message_Wantlist_Entry, entries)})
	if err != nil {
		t.Fatal(err)
	}
	msg := protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), b)

	if _, err := readFrame(msg, 10); !errors.Is(err, ErrTooManyElements) {
		t.Fatalf("expected ErrTooManyElements, got %v", err)
	}
	allocs := testing.AllocsPerRun(5, func() {
		_, _ = readFrame(msg, 10)
	})
	if allocs > 100 {
		t.Fatalf("rejecting the message made %.0f allocations, expected it not to decode %d entries", allocs, entries)
	}
}

func TestFromMsgReaderWithLimitMalformed(t *testing.T) {
	// A wantlist field that declares more bytes than the message holds.
	msg := protowire.AppendTag(nil, 1, protowire.BytesType)
	msg = protowire.AppendVarint(msg, 100)
	msg = append(msg, 0x0a, 0x00)

	_, err := readFrame(msg, 10)
	if err == nil || errors.Is(err, ErrTooManyElements) {
		t.Fatalf("expected a decode error, got %v", err)
	}
}
