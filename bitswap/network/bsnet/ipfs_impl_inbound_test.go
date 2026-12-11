package bsnet

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	bsmsg "github.com/ipfs/boxo/bitswap/message"
	pb "github.com/ipfs/boxo/bitswap/message/pb"
	iface "github.com/ipfs/boxo/bitswap/network"
	"github.com/ipfs/go-test/random"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-msgio"
	"github.com/stretchr/testify/require"
)

// These tests drive handleNewStream directly with a stream backed by
// net.Pipe. Mocknet streams ignore read deadlines, and net.Pipe honours them
// inside a synctest bubble.

type pipeStream struct {
	network.Stream
	pipe  net.Conn
	reset atomic.Bool
}

func (s *pipeStream) Read(b []byte) (int, error)        { return s.pipe.Read(b) }
func (s *pipeStream) SetReadDeadline(t time.Time) error { return s.pipe.SetReadDeadline(t) }
func (s *pipeStream) Close() error                      { return s.pipe.Close() }
func (s *pipeStream) Conn() network.Conn                { return pipeConn{} }

func (s *pipeStream) Reset() error {
	s.reset.Store(true)
	return s.pipe.Close()
}

type pipeConn struct{ network.Conn }

func (pipeConn) RemotePeer() peer.ID { return "remote" }

type inboundReceiver struct {
	messages chan bsmsg.BitSwapMessage
	errs     chan error
	received atomic.Int32
}

func (r *inboundReceiver) ReceiveMessage(_ context.Context, _ peer.ID, m bsmsg.BitSwapMessage) {
	r.received.Add(1)
	r.messages <- m
}
func (r *inboundReceiver) ReceiveError(err error)   { r.errs <- err }
func (r *inboundReceiver) PeerConnected(peer.ID)    {}
func (r *inboundReceiver) PeerDisconnected(peer.ID) {}

// newInboundNet returns a network with one receiver. The receiver buffers
// queued messages; with queued set to 0 it blocks until the test reads.
func newInboundNet(queued int, opts ...NetOpt) (*impl, *inboundReceiver) {
	n := NewFromIpfsHost(nil, opts...).(*impl)
	r := &inboundReceiver{
		messages: make(chan bsmsg.BitSwapMessage, queued),
		errs:     make(chan error, 16),
	}
	n.receivers = []iface.Receiver{r}
	n.connectEvtMgr = iface.NewConnectEventManager(r)
	return n, r
}

// openStream starts handleNewStream on a new stream and returns it with the
// remote end of the pipe and a channel closed when the handler returns.
func openStream(n *impl) (*pipeStream, net.Conn, chan struct{}) {
	local, remote := net.Pipe()
	s := &pipeStream{pipe: local}
	done := make(chan struct{})
	go func() {
		n.handleNewStream(s)
		close(done)
	}()
	return s, remote, done
}

// send writes b in the background, because net.Pipe writes block until the
// handler reads.
func send(remote net.Conn, b []byte) {
	go func() { _, _ = remote.Write(b) }()
}

func encode(t *testing.T, m bsmsg.BitSwapMessage) []byte {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, m.ToNetV1(&buf))
	return buf.Bytes()
}

// blockMessage returns a frame carrying one block of the given size.
func blockMessage(t *testing.T, size int) []byte {
	t.Helper()
	m := bsmsg.New(false)
	m.AddBlock(random.BlocksOfSize(1, int64(size))[0])
	return encode(t, m)
}

func wantMessage(t *testing.T, entries int) []byte {
	t.Helper()
	m := bsmsg.New(false)
	for _, c := range random.Cids(entries) {
		m.AddEntry(c, 1, pb.Message_Wantlist_Have, false)
	}
	return encode(t, m)
}

// frameLen returns the length the frame declares.
func frameLen(frame []byte) int {
	n, _ := binary.Uvarint(frame)
	return int(n)
}

func TestInboundMessageSizeLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(1, WithMaxMessageSize(1024))
		s, remote, done := openStream(n)
		defer remote.Close()

		send(remote, blockMessage(t, 2048))
		<-done

		require.True(t, s.reset.Load(), "stream over the size limit must be reset")
		require.ErrorIs(t, <-r.errs, msgio.ErrMsgTooLarge)
		require.Empty(t, r.messages)
	})
}

func TestInboundMessageSizeDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(1)
		s, remote, done := openStream(n)

		frame := blockMessage(t, network.MessageSizeMax-1024)
		require.LessOrEqual(t, frameLen(frame), network.MessageSizeMax)
		send(remote, frame)
		m := <-r.messages
		require.Len(t, m.Blocks(), 1)

		remote.Close()
		<-done
		require.False(t, s.reset.Load())
	})
}

func TestInboundMessageElementLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(1, WithMaxMessageElements(2))
		s, remote, done := openStream(n)
		defer remote.Close()

		send(remote, wantMessage(t, 2))
		require.Len(t, (<-r.messages).Wantlist(), 2)

		send(remote, wantMessage(t, 3))
		<-done
		require.True(t, s.reset.Load(), "stream over the element limit must be reset")
		require.ErrorIs(t, <-r.errs, bsmsg.ErrTooManyElements)
		require.Empty(t, r.messages)
	})
}

func TestInboundMessageElementsUnlimitedByDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(1)
		s, remote, done := openStream(n)

		send(remote, wantMessage(t, DefaultMaxMessageElements+1))
		require.Len(t, (<-r.messages).Wantlist(), DefaultMaxMessageElements+1)

		remote.Close()
		<-done
		require.False(t, s.reset.Load())
	})
}
