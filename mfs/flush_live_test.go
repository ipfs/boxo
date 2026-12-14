package mfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"testing"
	"weak"

	dag "github.com/ipfs/boxo/ipld/merkledag"
	ft "github.com/ipfs/boxo/ipld/unixfs"
	ipld "github.com/ipfs/go-ipld-format"
)

// The tests in this file cover a flush that happens while a caller still
// holds a directory or a file under the flushed directory. A flush drops the
// directory's cached entries; the objects a caller still holds must stay the
// ones a later lookup returns, and changes made through them must be kept.

func newFlushTestRoot(t *testing.T) (context.Context, *Root) {
	t.Helper()
	ctx := t.Context()
	rt, err := NewEmptyRoot(ctx, getDagserv(t), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, rt
}

func smallFileNode(content string) ipld.Node {
	return dag.NodeWithData(ft.FilePBData([]byte(content), uint64(len(content))))
}

func mustLookupDir(t *testing.T, rt *Root, pth string) *Directory {
	t.Helper()
	d, err := lookupDir(rt, pth)
	if err != nil {
		t.Fatalf("lookup of %s: %s", pth, err)
	}
	return d
}

// flushDir flushes the directory at pth the way another user of the same MFS
// would: it looks the directory up from the root and flushes it, which drops
// the directory's cached entries.
func flushDir(t *testing.T, rt *Root, pth string) {
	t.Helper()
	if err := mustLookupDir(t, rt, pth).Flush(); err != nil {
		t.Fatalf("flush of %s: %s", pth, err)
	}
}

// pathCid returns the CID at pth, or "" if there is no such entry.
func pathCid(t *testing.T, rt *Root, pth string) string {
	t.Helper()
	fsn, err := Lookup(rt, pth)
	if errors.Is(err, os.ErrNotExist) {
		return ""
	}
	if err != nil {
		t.Fatalf("lookup of %s: %s", pth, err)
	}
	nd, err := fsn.GetNode()
	if err != nil {
		t.Fatal(err)
	}
	return nd.Cid().String()
}

func readPath(t *testing.T, ctx context.Context, rt *Root, pth string) string {
	t.Helper()
	fsn, err := Lookup(rt, pth)
	if err != nil {
		t.Fatalf("lookup of %s: %s", pth, err)
	}
	fd, err := fsn.(*File).Open(ctx, Flags{Read: true})
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()
	data, err := io.ReadAll(fd)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// collectGarbage runs the garbage collector until weak references to
// unreachable objects are cleared.
func collectGarbage() {
	for range 3 {
		runtime.GC()
	}
}

func TestFlushKeepsLiveEntries(t *testing.T) {
	_, rt := newFlushTestRoot(t)
	if err := Mkdir(rt, "/a/b", MkdirOpts{Mkparents: true}); err != nil {
		t.Fatal(err)
	}
	if err := PutNode(rt, "/a/file", smallFileNode("content")); err != nil {
		t.Fatal(err)
	}

	a := mustLookupDir(t, rt, "/a")
	b := mustLookupDir(t, rt, "/a/b")
	file, err := Lookup(rt, "/a/file")
	if err != nil {
		t.Fatal(err)
	}

	flushDir(t, rt, "/a")
	flushDir(t, rt, "/")

	if got := mustLookupDir(t, rt, "/a"); got != a {
		t.Fatal("lookup of /a after a flush of / returned a second object for a directory that is still in use")
	}
	if got := mustLookupDir(t, rt, "/a/b"); got != b {
		t.Fatal("lookup of /a/b after a flush of /a returned a second object for a directory that is still in use")
	}
	got, err := Lookup(rt, "/a/file")
	if err != nil {
		t.Fatal(err)
	}
	if got != file {
		t.Fatal("lookup of /a/file after a flush of /a returned a second object for a file that is still in use")
	}
}

// TestMvWithConcurrentRootFlush replays Mv with a flush of the root, as
// another user of the MFS would do, between two of its steps. The flush used
// to leave Mv working on a directory object the root no longer knew, and the
// move, or half of it, was lost.
func TestMvWithConcurrentRootFlush(t *testing.T) {
	const (
		afterDstLookup = iota + 1
		afterSrcLookup
		afterAddChild
		afterUnlink
	)

	// mvSteps is Mv("/c/bucket.next", "/c/bucket") with hook called after
	// each step.
	mvSteps := func(t *testing.T, rt *Root, hook func(step int)) {
		dstDir := mustLookupDir(t, rt, "/c/")
		hook(afterDstLookup)
		srcDir := mustLookupDir(t, rt, "/c/")
		hook(afterSrcLookup)
		srcObj, err := srcDir.Child("bucket.next")
		if err != nil {
			t.Fatal(err)
		}
		nd, err := srcObj.GetNode()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := dstDir.Child("bucket"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("destination should not exist: %v", err)
		}
		if err := dstDir.AddChild("bucket", nd); err != nil {
			t.Fatal(err)
		}
		hook(afterAddChild)
		if err := srcDir.Unlink("bucket.next"); err != nil {
			t.Fatal(err)
		}
		hook(afterUnlink)
	}

	for _, tc := range []struct {
		name    string
		flushAt int
	}{
		{"no flush", 0},
		{"flush between the lookups of the two parents", afterDstLookup},
		{"flush after the lookups", afterSrcLookup},
		{"flush between adding the new entry and removing the old one", afterAddChild},
		{"flush after the move", afterUnlink},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, rt := newFlushTestRoot(t)
			if err := Mkdir(rt, "/c/bucket.next", MkdirOpts{Mkparents: true, Flush: true}); err != nil {
				t.Fatal(err)
			}
			if err := PutNode(rt, "/c/bucket.next/file", smallFileNode("new")); err != nil {
				t.Fatal(err)
			}
			flushDir(t, rt, "/c/bucket.next")
			want := pathCid(t, rt, "/c/bucket.next")

			mvSteps(t, rt, func(step int) {
				if step == tc.flushAt {
					flushDir(t, rt, "/")
				}
			})
			// what `ipfs files mv --flush` does after Mv
			flushDir(t, rt, "/c")
			flushDir(t, rt, "/")

			if got := pathCid(t, rt, "/c/bucket"); got != want {
				t.Errorf("/c/bucket is %q after the move, want %q", got, want)
			}
			if got := pathCid(t, rt, "/c/bucket.next"); got != "" {
				t.Errorf("/c/bucket.next still exists after the move (%s)", got)
			}
		})
	}
}

// TestPutNodeWithConcurrentRootFlush replays PutNode with a flush of the root
// between the lookup of the parent and the addition of the entry. A flush of
// the new entry right after used to fail with os.ErrNotExist.
func TestPutNodeWithConcurrentRootFlush(t *testing.T) {
	_, rt := newFlushTestRoot(t)
	if err := Mkdir(rt, "/c", MkdirOpts{Flush: true}); err != nil {
		t.Fatal(err)
	}

	pdir := mustLookupDir(t, rt, "/c/")
	flushDir(t, rt, "/")
	if err := pdir.AddChild("file", smallFileNode("content")); err != nil {
		t.Fatal(err)
	}

	fsn, err := Lookup(rt, "/c/file")
	if err != nil {
		t.Fatalf("the added file cannot be found: %s", err)
	}
	if err := fsn.Flush(); err != nil {
		t.Fatal(err)
	}
}

// TestChangeAfterFlushSurvivesRelease changes a directory that a flush has
// dropped from its parent's cache and then lets go of it without flushing
// it. The change must be there for the next lookup, also once the garbage
// collector has run.
func TestChangeAfterFlushSurvivesRelease(t *testing.T) {
	changes := map[string]struct {
		change func(d *Directory) error
		check  func(t *testing.T, rt *Root)
	}{
		"AddChild": {
			change: func(d *Directory) error { return d.AddChild("added", smallFileNode("content")) },
			check: func(t *testing.T, rt *Root) {
				if pathCid(t, rt, "/a/b/added") == "" {
					t.Error("the added entry is gone")
				}
			},
		},
		"Mkdir": {
			change: func(d *Directory) error { _, err := d.Mkdir("made"); return err },
			check: func(t *testing.T, rt *Root) {
				if pathCid(t, rt, "/a/b/made") == "" {
					t.Error("the created directory is gone")
				}
			},
		},
		"Unlink": {
			change: func(d *Directory) error { return d.Unlink("existing") },
			check: func(t *testing.T, rt *Root) {
				if pathCid(t, rt, "/a/b/existing") != "" {
					t.Error("the removed entry is back")
				}
			},
		},
	}

	for name, tc := range changes {
		t.Run(name, func(t *testing.T) {
			_, rt := newFlushTestRoot(t)
			if err := Mkdir(rt, "/a/b", MkdirOpts{Mkparents: true}); err != nil {
				t.Fatal(err)
			}
			if err := PutNode(rt, "/a/b/existing", smallFileNode("content")); err != nil {
				t.Fatal(err)
			}

			// In a function of its own, so that nothing refers to the
			// directory once it returns.
			func() {
				b := mustLookupDir(t, rt, "/a/b")
				// drop b from the cache of /a, and /a from the cache of /
				flushDir(t, rt, "/a")
				flushDir(t, rt, "/")
				if err := tc.change(b); err != nil {
					t.Fatal(err)
				}
			}()
			collectGarbage()

			tc.check(t, rt)

			// and it reaches the root node
			flushDir(t, rt, "/")
			collectGarbage()
			tc.check(t, rt)
		})
	}
}

// TestOpenWriteWithConcurrentFlush writes to a file while the directories
// above it are flushed and looked up again by someone else. The write used to
// be lost: it went to a file object the directory tree no longer knew.
func TestOpenWriteWithConcurrentFlush(t *testing.T) {
	const filePath = "/dir/a/b/file"

	for _, sync := range []bool{true, false} {
		for _, lookupBeforeClose := range []bool{false, true} {
			t.Run(fmt.Sprintf("sync=%t/lookupBeforeClose=%t", sync, lookupBeforeClose), func(t *testing.T) {
				ctx, rt := newFlushTestRoot(t)
				if err := Mkdir(rt, "/dir/a/b", MkdirOpts{Mkparents: true}); err != nil {
					t.Fatal(err)
				}
				if err := Mkdir(rt, "/other", MkdirOpts{}); err != nil {
					t.Fatal(err)
				}
				if err := PutNode(rt, filePath, smallFileNode("generation-1")); err != nil {
					t.Fatal(err)
				}
				flushDir(t, rt, "/dir")

				// In a function of its own, so that nothing refers to the
				// file once it returns.
				func() {
					fsn, err := Lookup(rt, filePath)
					if err != nil {
						t.Fatal(err)
					}
					fd, err := fsn.(*File).Open(ctx, Flags{Write: true, Sync: sync})
					if err != nil {
						t.Fatal(err)
					}
					if err := fd.Truncate(0); err != nil {
						t.Fatal(err)
					}
					if _, err := fd.Write([]byte("generation-2")); err != nil {
						t.Fatal(err)
					}

					// Meanwhile an unrelated entry is removed from the root,
					// as `ipfs files rm` does it.
					root := rt.GetDirectory()
					if err := root.Unlink("other"); err != nil {
						t.Fatal(err)
					}
					if err := root.Flush(); err != nil {
						t.Fatal(err)
					}
					if lookupBeforeClose {
						mustLookupDir(t, rt, "/dir")
					}

					if err := fd.Close(); err != nil {
						t.Fatal(err)
					}
				}()
				collectGarbage()

				flushDir(t, rt, "/dir")
				flushDir(t, rt, "/")
				if got := readPath(t, ctx, rt, filePath); got != "generation-2" {
					t.Fatalf("file content is %q after the write, want %q", got, "generation-2")
				}
			})
		}
	}
}

// TestUnlinkAfterFlushOfOpenFile is TestFlushUpAfterUnlink with a flush of
// the directory while the file is open: the unlink must still reach the file
// object the descriptor writes to.
func TestUnlinkAfterFlushOfOpenFile(t *testing.T) {
	ctx, rt := newFlushTestRoot(t)
	dir := rt.GetDirectory()
	if err := dir.AddChild("victim", smallFileNode("")); err != nil {
		t.Fatal(err)
	}

	child, err := dir.Child("victim")
	if err != nil {
		t.Fatal(err)
	}
	fd, err := child.(*File).Open(ctx, Flags{Write: true, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fd.Write([]byte("data")); err != nil {
		t.Fatal(err)
	}

	if err := dir.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := dir.Unlink("victim"); err != nil {
		t.Fatal(err)
	}
	if err := fd.Close(); err != nil {
		t.Fatal(err)
	}

	if got := pathCid(t, rt, "/victim"); got != "" {
		t.Fatalf("the unlinked file is back after its descriptor was closed (%s)", got)
	}
}

// TestFlushReleasesUnusedEntries checks that a flush still frees the memory
// of the entries nobody uses, and does not keep a record of them forever.
func TestFlushReleasesUnusedEntries(t *testing.T) {
	_, rt := newFlushTestRoot(t)
	root := rt.GetDirectory()

	const entries = 256
	refs := make([]weak.Pointer[Directory], 0, entries)
	for i := range entries {
		d, err := root.Mkdir(fmt.Sprintf("dir-%d", i))
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, weak.Make(d))
	}

	if err := root.Flush(); err != nil {
		t.Fatal(err)
	}
	collectGarbage()
	for i, ref := range refs {
		if ref.Value() != nil {
			t.Fatalf("dir-%d is still in memory after the flush", i)
		}
	}

	// The next flush forgets the entries that are gone.
	if err := root.Flush(); err != nil {
		t.Fatal(err)
	}
	root.lock.Lock()
	remembered := len(root.flushedEntries)
	root.lock.Unlock()
	if remembered != 0 {
		t.Fatalf("the root still remembers %d flushed entries that are gone", remembered)
	}

	// and they are all still there
	for i := range entries {
		if pathCid(t, rt, fmt.Sprintf("/dir-%d", i)) == "" {
			t.Fatalf("dir-%d is missing", i)
		}
	}
}

// TestFlushedEntryContent checks that an entry which was dropped by a flush,
// collected, and loaded again has the content it had.
func TestFlushedEntryContent(t *testing.T) {
	ctx, rt := newFlushTestRoot(t)
	if err := Mkdir(rt, "/a", MkdirOpts{}); err != nil {
		t.Fatal(err)
	}
	if err := PutNode(rt, "/a/file", smallFileNode("content")); err != nil {
		t.Fatal(err)
	}
	flushDir(t, rt, "/a")
	flushDir(t, rt, "/")
	collectGarbage()

	if got := readPath(t, ctx, rt, "/a/file"); got != "content" {
		t.Fatalf("file content is %q, want %q", got, "content")
	}
}
