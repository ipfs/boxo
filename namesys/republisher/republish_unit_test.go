package republisher

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ipfs/boxo/ipns"
	"github.com/ipfs/boxo/keystore"
	"github.com/ipfs/boxo/namesys"
	"github.com/ipfs/boxo/path"
	ds "github.com/ipfs/go-datastore"
	dssync "github.com/ipfs/go-datastore/sync"
	ic "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
)

type fakePublisher struct {
	mu sync.Mutex

	hang   map[peer.ID]bool
	delay  map[peer.ID]time.Duration
	errFor map[peer.ID]error

	published []peer.ID
	calls     int
}

func newFakePublisher() *fakePublisher {
	return &fakePublisher{
		hang:   make(map[peer.ID]bool),
		delay:  make(map[peer.ID]time.Duration),
		errFor: make(map[peer.ID]error),
	}
}

func (f *fakePublisher) Publish(ctx context.Context, sk ic.PrivKey, value path.Path, options ...namesys.PublishOption) error {
	id, err := peer.IDFromPrivateKey(sk)
	if err != nil {
		return err
	}

	f.mu.Lock()
	f.calls++
	hang := f.hang[id]
	pubErr := f.errFor[id]
	f.mu.Unlock()

	if pubErr != nil {
		return pubErr
	}
	if d := f.delay[id]; d > 0 {
		timer := time.NewTimer(d)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
	if hang {
		<-ctx.Done()
		return ctx.Err()
	}

	f.mu.Lock()
	f.published = append(f.published, id)
	f.mu.Unlock()
	return nil
}

func (f *fakePublisher) publishedIDs() []peer.ID {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]peer.ID, len(f.published))
	copy(out, f.published)
	return out
}

func testPath(t *testing.T) path.Path {
	t.Helper()
	p, err := path.NewPath("/ipfs/bafkreifjjcie6lypi6ny7amxnfftagclbuxndqonfipmb64f2km2devei4")
	require.NoError(t, err)
	return p
}

func seedLocalIPNSRecord(t *testing.T, dstore ds.Datastore, priv ic.PrivKey) peer.ID {
	t.Helper()
	ctx := context.Background()
	id, err := peer.IDFromPrivateKey(priv)
	require.NoError(t, err)

	rec, err := ipns.NewRecord(priv, testPath(t), 0, time.Now().Add(time.Hour), 0)
	require.NoError(t, err)
	val, err := ipns.MarshalRecord(rec)
	require.NoError(t, err)
	err = dstore.Put(ctx, namesys.IpnsDsKey(ipns.NameFromPeer(id)), val)
	require.NoError(t, err)
	return id
}

func newTestRepublisher(t *testing.T, pub namesys.Publisher, self ic.PrivKey, ks keystore.Keystore, interval, entryTimeout time.Duration) *Republisher {
	t.Helper()
	dstore := dssync.MutexWrap(ds.NewMapDatastore())
	rp := NewRepublisher(pub, dstore, self, ks)
	rp.Interval = interval
	rp.EntryTimeout = entryTimeout
	return rp
}

func TestRepublishEntries_HangingPublishTimesOutContinues(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		self, _, err := ic.GenerateKeyPairWithReader(ic.Ed25519, -1, rand.Reader)
		require.NoError(t, err)
		other, _, err := ic.GenerateKeyPairWithReader(ic.Ed25519, -1, rand.Reader)
		require.NoError(t, err)

		pub := newFakePublisher()
		ks := keystore.NewMemKeystore()
		require.NoError(t, ks.Put("other", other))

		rp := newTestRepublisher(t, pub, self, ks, time.Hour, 50*time.Millisecond)
		selfID := seedLocalIPNSRecord(t, rp.ds, self)
		otherID := seedLocalIPNSRecord(t, rp.ds, other)

		pub.hang[selfID] = true

		err = rp.republishEntries(context.Background())
		require.Error(t, err)
		require.ErrorIs(t, err, context.DeadlineExceeded)

		published := pub.publishedIDs()
		require.Contains(t, published, otherID)
		require.NotContains(t, published, selfID)
	})
}

var errListFailed = errors.New("list failed")

type listFailKeystore struct{}

func (listFailKeystore) Has(string) (bool, error)     { return false, nil }
func (listFailKeystore) Put(string, ic.PrivKey) error { return errors.New("unexpected") }
func (listFailKeystore) Get(string) (ic.PrivKey, error) {
	return nil, errors.New("unexpected")
}
func (listFailKeystore) Delete(string) error { return errors.New("unexpected") }
func (listFailKeystore) List() ([]string, error) {
	return nil, errListFailed
}

func TestRepublishEntries_KeystoreListFailsStillRepublishesSelf(t *testing.T) {
	self, _, err := ic.GenerateKeyPairWithReader(ic.Ed25519, -1, rand.Reader)
	require.NoError(t, err)

	pub := newFakePublisher()
	rp := newTestRepublisher(t, pub, self, listFailKeystore{}, time.Hour, time.Minute)
	selfID := seedLocalIPNSRecord(t, rp.ds, self)

	err = rp.republishEntries(context.Background())
	require.Error(t, err)
	require.ErrorIs(t, err, errListFailed)
	require.Contains(t, pub.publishedIDs(), selfID)
}

func TestRepublishEntries_PublishErrorJoinsAndContinues(t *testing.T) {
	self, _, err := ic.GenerateKeyPairWithReader(ic.Ed25519, -1, rand.Reader)
	require.NoError(t, err)
	other, _, err := ic.GenerateKeyPairWithReader(ic.Ed25519, -1, rand.Reader)
	require.NoError(t, err)

	pub := newFakePublisher()
	ks := keystore.NewMemKeystore()
	require.NoError(t, ks.Put("other", other))

	rp := newTestRepublisher(t, pub, self, ks, time.Hour, time.Minute)
	selfID := seedLocalIPNSRecord(t, rp.ds, self)
	otherID := seedLocalIPNSRecord(t, rp.ds, other)

	failErr := errors.New("publish failed")
	pub.errFor[selfID] = failErr

	err = rp.republishEntries(context.Background())
	require.Error(t, err)
	require.ErrorIs(t, err, failErr)

	published := pub.publishedIDs()
	require.Contains(t, published, otherID)
}

func TestRepublishEntries_NoLocalRecordSkipped(t *testing.T) {
	self, _, err := ic.GenerateKeyPairWithReader(ic.Ed25519, -1, rand.Reader)
	require.NoError(t, err)

	pub := newFakePublisher()
	rp := newTestRepublisher(t, pub, self, nil, time.Hour, time.Minute)

	err = rp.republishEntries(context.Background())
	require.NoError(t, err)
	require.Empty(t, pub.publishedIDs())
}

func TestRepublishEntries_ShortIntervalDoesNotCapPublish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		self, _, err := ic.GenerateKeyPairWithReader(ic.Ed25519, -1, rand.Reader)
		require.NoError(t, err)

		pub := newFakePublisher()
		rp := newTestRepublisher(t, pub, self, nil, 50*time.Millisecond, 200*time.Millisecond)
		selfID := seedLocalIPNSRecord(t, rp.ds, self)
		pub.delay[selfID] = 100 * time.Millisecond

		err = rp.republishEntries(context.Background())
		require.NoError(t, err)
		require.Contains(t, pub.publishedIDs(), selfID)
	})
}

func TestRepublishEntry_ExpiredContextDeadline(t *testing.T) {
	self, _, err := ic.GenerateKeyPairWithReader(ic.Ed25519, -1, rand.Reader)
	require.NoError(t, err)

	pub := newFakePublisher()
	rp := newTestRepublisher(t, pub, self, nil, time.Hour, time.Minute)
	seedLocalIPNSRecord(t, rp.ds, self)

	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	err = rp.republishEntry(ctx, self)
	require.Error(t, err)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, pub.publishedIDs())
}

func TestRepublishEntries_ParentCancelUnblocksHang(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		self, _, err := ic.GenerateKeyPairWithReader(ic.Ed25519, -1, rand.Reader)
		require.NoError(t, err)

		pub := newFakePublisher()
		rp := newTestRepublisher(t, pub, self, nil, time.Hour, time.Minute)
		selfID := seedLocalIPNSRecord(t, rp.ds, self)
		pub.hang[selfID] = true

		ctx, cancel := context.WithCancel(context.Background())

		done := make(chan error, 1)
		go func() {
			done <- rp.republishEntries(ctx)
		}()

		synctest.Wait()
		cancel()
		synctest.Wait()

		select {
		case err = <-done:
		case <-time.After(time.Second):
			t.Fatal("republishEntries did not return after parent cancel")
		}
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
	})
}
