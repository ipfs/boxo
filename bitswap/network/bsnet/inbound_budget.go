package bsnet

import (
	"context"
	"sync"

	"github.com/libp2p/go-libp2p/core/peer"
	"golang.org/x/sync/semaphore"
)

// peerBudget limits how many wire bytes of inbound messages each peer may have
// read and processed at once.
type peerBudget struct {
	size int64

	mu    sync.Mutex
	peers map[peer.ID]*peerShare
}

// peerShare is the budget of one peer. It is removed once no message of the
// peer holds or waits for it.
type peerShare struct {
	sem  *semaphore.Weighted
	refs int
}

func newPeerBudget(size int64) *peerBudget {
	return &peerBudget{size: size, peers: make(map[peer.ID]*peerShare)}
}

// acquire waits until n bytes of the budget of p are free and returns the
// function that releases them. A request larger than the budget takes all of
// it.
func (b *peerBudget) acquire(ctx context.Context, p peer.ID, n int64) (func(), error) {
	n = min(n, b.size)

	b.mu.Lock()
	share, ok := b.peers[p]
	if !ok {
		share = &peerShare{sem: semaphore.NewWeighted(b.size)}
		b.peers[p] = share
	}
	share.refs++
	b.mu.Unlock()

	if err := share.sem.Acquire(ctx, n); err != nil {
		b.unref(p, share)
		return nil, err
	}
	return func() {
		share.sem.Release(n)
		b.unref(p, share)
	}, nil
}

func (b *peerBudget) unref(p peer.ID, share *peerShare) {
	b.mu.Lock()
	defer b.mu.Unlock()
	share.refs--
	if share.refs == 0 {
		delete(b.peers, p)
	}
}
