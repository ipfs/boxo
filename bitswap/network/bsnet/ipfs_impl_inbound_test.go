package bsnet

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	bsmsg "github.com/ipfs/boxo/bitswap/message"
	pb "github.com/ipfs/boxo/bitswap/message/pb"
	iface "github.com/ipfs/boxo/bitswap/network"
	"github.com/ipfs/go-cid"
	"github.com/ipfs/go-test/random"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-msgio"
	mh "github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"
)

// These tests drive handleNewStream directly with a stream backed by
// net.Pipe. Mocknet streams ignore read deadlines, and net.Pipe honours them
// inside a synctest bubble.

type pipeStream struct {
	network.Stream
	pipe  net.Conn
	reset atomic.Bool
	// deadlineErr, if set, is returned by SetReadDeadline.
	deadlineErr error
	// peer is the remote peer, "remote" if empty.
	peer peer.ID
}

func (s *pipeStream) Read(b []byte) (int, error) { return s.pipe.Read(b) }
func (s *pipeStream) Close() error               { return s.pipe.Close() }
func (s *pipeStream) Conn() network.Conn         { return pipeConn{p: s.peer} }

func (s *pipeStream) SetReadDeadline(t time.Time) error {
	if s.deadlineErr != nil {
		return s.deadlineErr
	}
	return s.pipe.SetReadDeadline(t)
}

func (s *pipeStream) Reset() error {
	s.reset.Store(true)
	return s.pipe.Close()
}

type pipeConn struct {
	network.Conn
	p peer.ID
}

func (c pipeConn) RemotePeer() peer.ID {
	if c.p == "" {
		return "remote"
	}
	return c.p
}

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
// remote end of the pipe and a channel closed when the handler returns. The
// handler is stopped at cleanup, so a failed assertion cannot leave it blocked
// in the synctest bubble.
func openStream(t *testing.T, n *impl) (*pipeStream, net.Conn, chan struct{}) {
	return startStream(t, n, &pipeStream{})
}

// startStream is openStream for a stream the test has configured.
func startStream(t *testing.T, n *impl, s *pipeStream) (*pipeStream, net.Conn, chan struct{}) {
	local, remote := net.Pipe()
	s.pipe = local
	done := make(chan struct{})
	go func() {
		n.handleNewStream(s)
		close(done)
	}()

	r := n.receivers[0].(*inboundReceiver)
	t.Cleanup(func() {
		remote.Close()
		for {
			select {
			case <-r.messages:
			case <-r.errs:
			case <-done:
				return
			}
		}
	})
	return s, remote, done
}

// recv returns the next value from ch. It fails the test if none arrives
// within an hour of the bubble's fake time, instead of ending in a synctest
// deadlock panic.
func recv[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(time.Hour):
		t.Fatal("nothing received within an hour")
		var zero T
		return zero
	}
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
		s, remote, done := openStream(t, n)
		defer remote.Close()

		send(remote, blockMessage(t, 2048))
		recv(t, done)

		require.True(t, s.reset.Load(), "stream over the size limit must be reset")
		require.ErrorIs(t, recv(t, r.errs), msgio.ErrMsgTooLarge)
		require.Empty(t, r.messages)
	})
}

func TestInboundMessageSizeDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(1)
		s, remote, done := openStream(t, n)

		frame := blockMessage(t, network.MessageSizeMax-1024)
		require.LessOrEqual(t, frameLen(frame), network.MessageSizeMax)
		send(remote, frame)
		m := recv(t, r.messages)
		require.Len(t, m.Blocks(), 1)

		remote.Close()
		recv(t, done)
		require.False(t, s.reset.Load())
	})
}

func TestInboundMessageElementLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(1, WithMaxMessageElements(2))
		s, remote, done := openStream(t, n)
		defer remote.Close()

		send(remote, wantMessage(t, 2))
		require.Len(t, (recv(t, r.messages)).Wantlist(), 2)

		send(remote, wantMessage(t, 3))
		recv(t, done)
		require.True(t, s.reset.Load(), "stream over the element limit must be reset")
		require.ErrorIs(t, recv(t, r.errs), bsmsg.ErrTooManyElements)
		require.Empty(t, r.messages)
	})
}

func TestInboundMessageElementsUnlimitedByDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(1)
		s, remote, done := openStream(t, n)

		// More entries than boxo senders put in one message, in a message
		// that fits the default size limit.
		const entries = 1<<16 + 1
		send(remote, wantMessage(t, entries))
		require.Len(t, (recv(t, r.messages)).Wantlist(), entries)

		remote.Close()
		recv(t, done)
		require.False(t, s.reset.Load())
	})
}

func TestInboundElementLimitAcceptsOlderSenders(t *testing.T) {
	// Boxo senders up to v0.43.0 split messages only at 2 MiB, which fits
	// this many cancel entries for CIDv1 with sha1 digests, the shortest
	// digests boxo accepts by default.
	const entries = 74_899
	m := bsmsg.New(false)
	for i := range entries {
		h, err := mh.Sum(binary.AppendUvarint(nil, uint64(i)), mh.SHA1, -1)
		require.NoError(t, err)
		m.Cancel(cid.NewCidV1(cid.Raw, h))
	}
	frame := encode(t, m)

	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(1, WithMaxMessageElements(DefaultMaxMessageElements))
		s, remote, done := openStream(t, n)

		send(remote, frame)
		require.Len(t, (recv(t, r.messages)).Wantlist(), entries)

		remote.Close()
		recv(t, done)
		require.False(t, s.reset.Load())
	})
}

func TestInboundBudgetWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(0, WithInboundBudget(1000))
		_, remoteA, doneA := openStream(t, n)
		_, remoteB, doneB := openStream(t, n)

		send(remoteA, blockMessage(t, 600))
		synctest.Wait()
		require.EqualValues(t, 1, r.received.Load())

		// A is still being processed, so B does not fit in the budget.
		send(remoteB, blockMessage(t, 600))
		synctest.Wait()
		require.EqualValues(t, 1, r.received.Load(), "second message must wait for the budget")

		recv(t, r.messages)
		synctest.Wait()
		require.EqualValues(t, 2, r.received.Load(), "second message must pass once the budget is free")
		recv(t, r.messages)

		remoteA.Close()
		remoteB.Close()
		recv(t, doneA)
		recv(t, doneB)
	})
}

func TestInboundBudgetLargeMessageAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(0, WithInboundBudget(100))
		s, remote, done := openStream(t, n)

		send(remote, blockMessage(t, 600))
		synctest.Wait()
		require.EqualValues(t, 1, r.received.Load(), "a message larger than the budget must still pass")
		require.False(t, n.inboundBudget.TryAcquire(1), "a message larger than the budget must take all of it")
		recv(t, r.messages)

		remote.Close()
		recv(t, done)
		require.False(t, s.reset.Load())
	})
}

func TestInboundBudgetEmptyMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(0, WithInboundBudget(100))
		_, remoteA, doneA := openStream(t, n)
		_, remoteB, doneB := openStream(t, n)
		_, remoteC, doneC := openStream(t, n)

		// A holds the whole budget and B queues behind it.
		send(remoteA, blockMessage(t, 200))
		synctest.Wait()
		send(remoteB, blockMessage(t, 200))
		synctest.Wait()
		require.EqualValues(t, 1, r.received.Load())

		// An empty message takes no budget, so it does not queue behind B.
		send(remoteC, []byte{0})
		synctest.Wait()
		require.EqualValues(t, 2, r.received.Load())

		for range 3 {
			recv(t, r.messages)
		}
		remoteA.Close()
		remoteB.Close()
		remoteC.Close()
		recv(t, doneA)
		recv(t, doneB)
		recv(t, doneC)
	})
}

func TestInboundBudgetWaitTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(0, WithInboundBudget(1000))
		_, remoteA, doneA := openStream(t, n)
		sB, remoteB, doneB := openStream(t, n)

		send(remoteA, blockMessage(t, 600))
		synctest.Wait()
		frame := blockMessage(t, 600)
		send(remoteB, frame)

		time.Sleep(inboundWaitTimeout - time.Second)
		require.False(t, sB.reset.Load(), "stream must wait for the budget, not be reset")

		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.True(t, sB.reset.Load(), "stream must be reset when the wait times out")
		recv(t, doneB)
		require.ErrorIs(t, recv(t, r.errs), context.DeadlineExceeded)
		require.EqualValues(t, 1, r.received.Load())

		recv(t, r.messages)
		remoteA.Close()
		remoteB.Close()
		recv(t, doneA)
	})
}

func TestInboundBudgetStalledSender(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(1, WithInboundBudget(1000))
		s, remote, done := openStream(t, n)
		defer remote.Close()

		// Declare a message and never send its body.
		const size = 500
		send(remote, binary.AppendUvarint(nil, size))

		time.Sleep(sendTimeout(size) - time.Second)
		require.False(t, s.reset.Load())
		require.False(t, n.inboundBudget.TryAcquire(1000), "the declared message must hold the budget")

		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.True(t, s.reset.Load(), "a stalled sender must be reset at the deadline")
		recv(t, done)
		require.Error(t, recv(t, r.errs))
		require.True(t, n.inboundBudget.TryAcquire(1000), "the budget must be free after the reset")
	})
}

func TestInboundLimitsKeepIdleStreamOpen(t *testing.T) {
	for name, opt := range map[string]NetOpt{
		"budget":  WithInboundBudget(1000),
		"reserve": WithInboundReserve(new(reserveRecorder).reserve),
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n, r := newInboundNet(1, opt)
				s, remote, done := openStream(t, n)

				send(remote, wantMessage(t, 1))
				recv(t, r.messages)

				// The deadline set for a message must not outlive it.
				time.Sleep(time.Hour)
				require.False(t, s.reset.Load())

				send(remote, wantMessage(t, 1))
				recv(t, r.messages)

				remote.Close()
				recv(t, done)
				require.False(t, s.reset.Load())
			})
		})
	}
}

func TestInboundBudgetSmallBehindLarge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(0, WithInboundBudget(2<<20))
		_, remoteA, _ := openStream(t, n)
		sB, remoteB, _ := openStream(t, n)
		sC, remoteC, _ := openStream(t, n)

		// A holds most of the budget while it is processed.
		send(remoteA, blockMessage(t, 1<<20+1<<19))
		synctest.Wait()
		require.EqualValues(t, 1, r.received.Load())

		// B declares a message that does not fit and waits at the head of
		// the queue. Its body would be allowed far longer than the wait.
		const sizeB = 1 << 20
		require.Greater(t, sendTimeout(sizeB), 2*inboundWaitTimeout)
		send(remoteB, binary.AppendUvarint(nil, sizeB))
		synctest.Wait()

		// C fits in the free budget but queues behind B.
		time.Sleep(time.Second)
		send(remoteC, wantMessage(t, 1))
		synctest.Wait()
		require.EqualValues(t, 1, r.received.Load())

		// B gives up first, then C gets its share before its own wait ends.
		time.Sleep(inboundWaitTimeout)
		synctest.Wait()
		require.True(t, sB.reset.Load(), "the head of the queue must give up at the wait limit")
		require.False(t, sC.reset.Load(), "a message behind it must not time out first")
		require.EqualValues(t, 2, r.received.Load())
	})
}

func TestInboundPeerBudgetIsolatesPeers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const peerBudget, budget, size = 300_000, 3_000_000, 200_000
		n, r := newInboundNet(1, WithInboundPeerBudget(peerBudget), WithInboundBudget(budget))
		// The waiting messages must give up before the stalled one is reset,
		// or one of them could take A's budget when it is released.
		require.Greater(t, sendTimeout(size), inboundWaitTimeout+time.Second)

		// Peer A declares three messages and sends none of them. The first
		// takes A's budget, the other two wait for it.
		var streamsA []*pipeStream
		for range 3 {
			s, remote, _ := startStream(t, n, &pipeStream{peer: "A"})
			send(remote, binary.AppendUvarint(nil, size))
			streamsA = append(streamsA, s)
		}
		synctest.Wait()
		require.True(t, n.inboundBudget.TryAcquire(budget-size), "messages waiting for A's budget must not hold the shared one")
		n.inboundBudget.Release(budget - size)

		// Peer B is not affected.
		_, remoteB, _ := startStream(t, n, &pipeStream{peer: "B"})
		send(remoteB, wantMessage(t, 1))
		recv(t, r.messages)

		// A's waiting messages give up at the wait limit, its stalled one at
		// its body deadline.
		time.Sleep(sendTimeout(size) + time.Second)
		synctest.Wait()
		for _, s := range streamsA {
			require.True(t, s.reset.Load())
		}
		n.inboundPeerBudget.mu.Lock()
		defer n.inboundPeerBudget.mu.Unlock()
		require.Empty(t, n.inboundPeerBudget.peers, "a peer's budget must be removed once it is unused")
	})
}

func TestInboundPeerBudgetWaitDoesNotShortenSharedWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const peerBudget, budget = 1000, 3000
		n, r := newInboundNet(0, WithInboundPeerBudget(peerBudget), WithInboundBudget(budget))

		// H holds most of the shared budget while it is processed.
		_, remoteH, _ := startStream(t, n, &pipeStream{peer: "H"})
		frameH := blockMessage(t, 2090)
		send(remoteH, frameH)
		synctest.Wait()
		require.EqualValues(t, 1, r.received.Load())

		// X1 takes most of X's budget and stalls until its body deadline.
		const sizeX1 = 800
		_, remoteX1, _ := startStream(t, n, &pipeStream{peer: "X"})
		send(remoteX1, binary.AppendUvarint(nil, sizeX1))
		synctest.Wait()

		// X2 waits for X's budget.
		time.Sleep(time.Second)
		sX2, remoteX2, _ := startStream(t, n, &pipeStream{peer: "X"})
		frameX2 := blockMessage(t, 290)
		send(remoteX2, frameX2)

		// Z waits at the head of the shared queue.
		time.Sleep(4 * time.Second)
		sZ, remoteZ, _ := startStream(t, n, &pipeStream{peer: "Z"})
		send(remoteZ, binary.AppendUvarint(nil, peerBudget))
		synctest.Wait()

		// X1 is reset, X2 gets X's budget and queues behind Z although the
		// shared budget has room for it. It must keep a full wait there, so
		// Z gives up first and X2 gets in.
		require.Less(t, frameLen(frameX2), budget-frameLen(frameH))
		require.Greater(t, peerBudget, budget-frameLen(frameH))
		time.Sleep(sendTimeout(sizeX1) - 5*time.Second + inboundWaitTimeout + time.Second)
		synctest.Wait()
		require.True(t, sZ.reset.Load(), "the head of the shared queue must give up first")
		require.False(t, sX2.reset.Load(), "a message must not lose its shared wait while it waited for its peer")
		require.EqualValues(t, 2, r.received.Load())
	})
}

func TestInboundPeerBudgetAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(0, WithInboundPeerBudget(1000))
		sA1, remoteA1, _ := startStream(t, n, &pipeStream{peer: "A"})
		sA2, remoteA2, _ := startStream(t, n, &pipeStream{peer: "A"})

		send(remoteA1, blockMessage(t, 600))
		synctest.Wait()
		require.EqualValues(t, 1, r.received.Load())

		// A's second message does not fit in A's budget while the first one
		// is processed.
		send(remoteA2, blockMessage(t, 600))
		synctest.Wait()
		require.EqualValues(t, 1, r.received.Load())

		recv(t, r.messages)
		synctest.Wait()
		require.EqualValues(t, 2, r.received.Load(), "A's second message must pass once A's budget is free")
		recv(t, r.messages)
		require.False(t, sA1.reset.Load())
		require.False(t, sA2.reset.Load())
	})
}

func TestInboundReserveStalledBody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rec reserveRecorder
		n, r := newInboundNet(1, WithInboundReserve(rec.reserve))
		s, remote, done := openStream(t, n)

		// Declare a message and never send its body.
		const size = 500
		send(remote, binary.AppendUvarint(nil, size))

		time.Sleep(sendTimeout(size) - time.Second)
		require.False(t, s.reset.Load())
		_, released := rec.state()
		require.Zero(t, released, "the declared message must hold its reservation")

		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.True(t, s.reset.Load(), "a stalled body must be reset at its deadline")
		recv(t, done)
		require.Error(t, recv(t, r.errs))
		_, released = rec.state()
		require.Equal(t, 1, released, "the reservation must be released after the reset")
	})
}

func TestInboundDeadlineFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errNoDeadline := errors.New("deadlines not supported")
		n, r := newInboundNet(1, WithInboundBudget(1000))
		s, remote, done := startStream(t, n, &pipeStream{deadlineErr: errNoDeadline})

		send(remote, wantMessage(t, 1))
		recv(t, done)

		require.True(t, s.reset.Load(), "a message that holds the budget without a deadline must reset the stream")
		require.ErrorIs(t, recv(t, r.errs), errNoDeadline)
		require.Zero(t, r.received.Load())
		require.True(t, n.inboundBudget.TryAcquire(1000), "the budget must be free after the reset")
	})
}

// sizeReader is a msgio.Reader that declares a fixed size.
type sizeReader struct {
	msgio.Reader
	size int
}

func (r sizeReader) NextMsgLen() (int, error) { return r.size, nil }

func TestInboundNegativeSize(t *testing.T) {
	// msgio returns a negative size for large lengths on 32-bit platforms.
	var rec reserveRecorder
	n, _ := newInboundNet(1, WithInboundBudget(1000), WithInboundReserve(rec.reserve))
	s := &pipeStream{}
	s.pipe, _ = net.Pipe()
	defer s.pipe.Close()

	err := n.receiveMessage(s, sizeReader{size: -1})
	require.ErrorIs(t, err, msgio.ErrMsgTooLarge)
	sizes, _ := rec.state()
	require.Empty(t, sizes, "a negative size must be rejected before it is admitted")
}

func TestInboundIdleTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(1, WithInboundIdleTimeout(30*time.Second))
		s, remote, done := openStream(t, n)
		defer remote.Close()

		time.Sleep(29 * time.Second)
		synctest.Wait()
		require.False(t, s.reset.Load())

		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.True(t, s.reset.Load(), "an idle stream must be reset after the timeout")
		recv(t, done)
		require.Empty(t, r.errs, "an idle stream is not a receive error")
	})
}

// timeoutError is a net.Error that does not wrap os.ErrDeadlineExceeded, like
// the deadline error of yamux.
type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o deadline reached" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func TestIsTimeout(t *testing.T) {
	require.True(t, isTimeout(os.ErrDeadlineExceeded))
	require.True(t, isTimeout(fmt.Errorf("read: %w", os.ErrDeadlineExceeded)))
	require.True(t, isTimeout(timeoutError{}))
	require.False(t, isTimeout(io.EOF))
	require.False(t, isTimeout(errors.New("reset")))
}

func TestInboundIdleTimeoutActiveStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(1, WithInboundIdleTimeout(30*time.Second))
		s, remote, done := openStream(t, n)

		// Five messages 20s apart: longer than the timeout in total, never
		// idle for the whole timeout.
		for range 5 {
			time.Sleep(20 * time.Second)
			send(remote, wantMessage(t, 1))
			recv(t, r.messages)
		}
		require.False(t, s.reset.Load())

		remote.Close()
		recv(t, done)
		require.False(t, s.reset.Load())
	})
}

func TestInboundIdleTimeoutStalledBody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(1, WithInboundIdleTimeout(time.Hour))
		s, remote, done := openStream(t, n)
		defer remote.Close()

		// The body deadline replaces the idle one once a length is declared.
		const size = 500
		send(remote, binary.AppendUvarint(nil, size))

		time.Sleep(sendTimeout(size) + time.Second)
		synctest.Wait()
		require.True(t, s.reset.Load(), "a stalled body must be reset at its own deadline")
		recv(t, done)
		require.Error(t, recv(t, r.errs))
	})
}

func TestInboundNoTimeoutByDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, r := newInboundNet(1)
		s, remote, done := openStream(t, n)

		time.Sleep(time.Hour)
		synctest.Wait()
		require.False(t, s.reset.Load())

		// A declared body without a deadline waits as long as the peer does.
		send(remote, binary.AppendUvarint(nil, 500))
		time.Sleep(time.Hour)
		synctest.Wait()
		require.False(t, s.reset.Load())

		remote.Close()
		recv(t, done)
		require.False(t, s.reset.Load())
		require.Empty(t, r.messages)
	})
}

// reserveRecorder is an InboundReserveFunc that records its calls.
type reserveRecorder struct {
	mu       sync.Mutex
	peers    []peer.ID
	sizes    []int
	released int
	err      error
}

func (r *reserveRecorder) reserve(_ context.Context, p peer.ID, size int) (func(), error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.peers = append(r.peers, p)
	r.sizes = append(r.sizes, size)
	if r.err != nil {
		return nil, r.err
	}
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.released++
	}, nil
}

func (r *reserveRecorder) state() ([]int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.sizes), r.released
}

func TestInboundReserve(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rec reserveRecorder
		n, r := newInboundNet(0, WithInboundReserve(rec.reserve))
		s, remote, done := openStream(t, n)

		first, second := wantMessage(t, 1), wantMessage(t, 3)
		send(remote, first)
		synctest.Wait()
		sizes, released := rec.state()
		require.Equal(t, []int{frameLen(first)}, sizes)
		require.Zero(t, released, "the reservation must be held while the message is processed")

		recv(t, r.messages)
		synctest.Wait()
		_, released = rec.state()
		require.Equal(t, 1, released)

		send(remote, second)
		recv(t, r.messages)
		remote.Close()
		recv(t, done)
		require.False(t, s.reset.Load())

		sizes, released = rec.state()
		require.Equal(t, []int{frameLen(first), frameLen(second)}, sizes)
		require.Equal(t, 2, released)
	})
}

func TestInboundReservePeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rec reserveRecorder
		n, r := newInboundNet(1, WithInboundReserve(rec.reserve))
		_, remote, _ := startStream(t, n, &pipeStream{peer: "A"})

		send(remote, wantMessage(t, 1))
		recv(t, r.messages)

		rec.mu.Lock()
		defer rec.mu.Unlock()
		require.Equal(t, []peer.ID{"A"}, rec.peers, "the hook must receive the peer that sends the message")
	})
}

func TestInboundReserveReleasedOnDecodeError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rec reserveRecorder
		n, r := newInboundNet(1, WithInboundReserve(rec.reserve))
		s, remote, done := openStream(t, n)
		defer remote.Close()

		garbage := bytes.Repeat([]byte{0xff}, 10)
		send(remote, append(binary.AppendUvarint(nil, uint64(len(garbage))), garbage...))
		recv(t, done)

		require.True(t, s.reset.Load())
		require.Error(t, recv(t, r.errs))
		sizes, released := rec.state()
		require.Equal(t, []int{len(garbage)}, sizes)
		require.Equal(t, 1, released)
	})
}

func TestInboundReserveError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errRefused := errors.New("refused")
		rec := reserveRecorder{err: errRefused}
		n, r := newInboundNet(1, WithInboundBudget(1000), WithInboundReserve(rec.reserve))
		s, remote, done := openStream(t, n)
		defer remote.Close()

		send(remote, wantMessage(t, 1))
		recv(t, done)

		require.True(t, s.reset.Load(), "a refused message must reset the stream")
		require.ErrorIs(t, recv(t, r.errs), errRefused)
		require.Zero(t, r.received.Load())
		require.True(t, n.inboundBudget.TryAcquire(1000), "the budget must be free after a refusal")
	})
}
