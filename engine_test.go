package basalt

import (
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

func copyDir(t *testing.T, src, dst string) {
	t.Helper()
	ents, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ents {
		b, err := os.ReadFile(filepath.Join(src, e.Name()))
		if err != nil {
			continue // file removed concurrently by design of the cutpoint
		}
		os.WriteFile(filepath.Join(dst, e.Name()), b, 0o644)
	}
}

// ---- 1. Process lock ----

func TestSecondOpenerIsRejected(t *testing.T) {
	dir := t.TempDir()
	db := open(t, dir, nil)
	if _, err := Open(dir, nil); err != ErrLocked {
		t.Fatalf("same-process second open: want ErrLocked, got %v", err)
	}
	db.Close()
	db2, err := Open(dir, nil)
	if err != nil {
		t.Fatalf("open after close must work: %v", err)
	}
	db2.Close()
}

// A second *process* must be rejected too, and a killed holder must not leave a stale lock.
func TestLockAcrossProcessesAndAfterKill(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "crashwriter")
	if out, err := exec.Command("go", "build", "-o", bin, "./internal/crashwriter").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	dir := t.TempDir()
	cmd := exec.Command(bin, dir)
	out, _ := cmd.StdoutPipe()
	cmd.Start()
	buf := make([]byte, 16)
	out.Read(buf) // first ack means the child holds the lock
	if _, err := Open(dir, nil); err != ErrLocked {
		t.Fatalf("open while another process holds it: want ErrLocked, got %v", err)
	}
	cmd.Process.Kill()
	cmd.Wait()
	db, err := Open(dir, nil)
	if err != nil {
		t.Fatalf("lock must be released when holder is killed: %v", err)
	}
	db.Close()
}

// ---- 2. Independent crash cut points ----
// The hook snapshots the on-disk directory at each internal step of flush and
// compaction (as the files exist at that instant, including in-flight tmp files),
// then every snapshot is opened and compared with the exact expected contents.
// Limitation: a snapshot copies what the OS has, so this models a process crash at
// each cut point, not loss of un-fsynced data.

func TestCrashCutpoints(t *testing.T) {
	dir := t.TempDir()
	db := open(t, dir, &Options{SyncWrites: true, MemtableBytes: 300, CompactAt: 3})
	model := map[string]string{}
	type snap struct {
		point string
		dir   string
		want  map[string]string
	}
	var snaps []snap
	db.hook = func(p string) {
		d := t.TempDir()
		copyDir(t, dir, d)
		w := map[string]string{}
		for k, v := range model {
			w[k] = v
		}
		snaps = append(snaps, snap{p, d, w})
	}
	rng := rand.New(rand.NewSource(7))
	for i := 0; i < 400; i++ {
		k := fmt.Sprintf("k%02d", rng.Intn(40))
		switch rng.Intn(10) {
		case 0, 1, 2:
			delete(model, k) // the op is in the WAL before any flush it triggers
			db.Delete(k)
		case 3:
			db.Flush()
		case 4:
			db.Compact()
		default:
			v := fmt.Sprint(rng.Int())
			model[k] = v
			db.Put(k, []byte(v))
		}
	}
	db.Close()
	seen := map[string]int{}
	for _, s := range snaps {
		seen[s.point]++
		rdb, err := Open(s.dir, nil)
		if err != nil {
			t.Fatalf("cutpoint %s: open failed: %v", s.point, err)
		}
		got, _ := rdb.Scan("", "", 0)
		if len(got) != len(s.want) {
			t.Fatalf("cutpoint %s: %d keys, want %d", s.point, len(got), len(s.want))
		}
		for _, kv := range got {
			if s.want[kv.Key] != string(kv.Val) {
				t.Fatalf("cutpoint %s: key %s = %q want %q", s.point, kv.Key, kv.Val, s.want[kv.Key])
			}
		}
		rdb.Close()
	}
	var names []string
	for p, n := range seen {
		names = append(names, fmt.Sprintf("%s x%d", p, n))
	}
	sort.Strings(names)
	for _, want := range []string{"flush:sst-written", "flush:sst-dirsynced", "manifest:tmp-synced", "manifest:renamed", "flush:wal-reset", "compact:sst-written", "compact:first-old-deleted", "compact:old-deleted"} {
		if seen[want] == 0 {
			t.Fatalf("cut point %q never exercised", want)
		}
	}
	t.Logf("%d snapshots recovered correctly: %s", len(snaps), strings.Join(names, ", "))
}

// A truncated MANIFEST.tmp (crash while writing it) must be ignored, not trusted.
func TestPartialManifestTmpIgnored(t *testing.T) {
	dir := t.TempDir()
	db := open(t, dir, nil)
	db.Put("a", []byte("1"))
	db.Flush()
	db.Close()
	os.WriteFile(filepath.Join(dir, "MANIFEST.tmp"), []byte("1\n2\ncr"), 0o644)
	db = open(t, dir, nil)
	defer db.Close()
	if v, err := db.Get("a"); err != nil || string(v) != "1" {
		t.Fatalf("lost data: %v %q", err, v)
	}
}

// ---- 3. Corruption handling at open: must error, never silently drop data or panic ----

func flushedDB(t *testing.T) string {
	dir := t.TempDir()
	db := open(t, dir, nil)
	for i := 0; i < 100; i++ {
		db.Put(fmt.Sprintf("k%03d", i), []byte("some-value"))
	}
	db.Flush()
	db.Close()
	return dir
}

func TestCorruptManifestRefused(t *testing.T) {
	for name, mut := range map[string]func(string) string{
		"garbage":       func(string) string { return "hello world" },
		"bad-checksum":  func(s string) string { return strings.Replace(s, "1\n", "7\n", 1) },
		"empty":         func(string) string { return "" },
		"checksum-gone": func(s string) string { return strings.Split(s, "crc")[0] },
	} {
		dir := flushedDB(t)
		p := filepath.Join(dir, "MANIFEST")
		b, _ := os.ReadFile(p)
		os.WriteFile(p, []byte(mut(string(b))), 0o644)
		if db, err := Open(dir, nil); err == nil {
			db.Close()
			t.Fatalf("%s: corrupt manifest accepted", name)
		}
		if m, _ := filepath.Glob(filepath.Join(dir, "*.sst")); len(m) == 0 {
			t.Fatalf("%s: sstables were deleted after a manifest error", name)
		}
	}
}

func TestMissingManifestDoesNotDeleteTables(t *testing.T) {
	dir := flushedDB(t)
	os.Remove(filepath.Join(dir, "MANIFEST"))
	if db, err := Open(dir, nil); err == nil {
		db.Close()
		t.Fatal("opened without a manifest while tables exist")
	}
	if m, _ := filepath.Glob(filepath.Join(dir, "*.sst")); len(m) == 0 {
		t.Fatal("tables deleted")
	}
}

func TestManifestReferencesMissingTable(t *testing.T) {
	dir := flushedDB(t)
	m, _ := filepath.Glob(filepath.Join(dir, "*.sst"))
	os.Remove(m[0])
	if db, err := Open(dir, nil); err == nil {
		db.Close()
		t.Fatal("missing table silently ignored")
	}
}

func TestSSTableMetadataCorruptionRefused(t *testing.T) {
	dir0 := flushedDB(t)
	m, _ := filepath.Glob(filepath.Join(dir0, "*.sst"))
	orig, _ := os.ReadFile(m[0])
	size := len(orig)
	footer := orig[size-footerSize:]
	idxOff := int(uint64(footer[0]) | uint64(footer[1])<<8 | uint64(footer[2])<<16)
	bloomOff := int(uint64(footer[8]) | uint64(footer[9])<<8 | uint64(footer[10])<<16)
	regions := map[string]int{
		"index":  idxOff + 2,
		"bloom":  bloomOff + 3,
		"footer": size - footerSize + 1,
		"magic":  size - 3,
	}
	for name, pos := range regions {
		dir := t.TempDir()
		copyDir(t, dir0, dir)
		mm, _ := filepath.Glob(filepath.Join(dir, "*.sst"))
		b := append([]byte(nil), orig...)
		b[pos] ^= 0xff
		os.WriteFile(mm[0], b, 0o644)
		if db, err := Open(dir, nil); err == nil {
			db.Close()
			t.Fatalf("%s corruption accepted at open", name)
		}
	}
	// truncated file
	dir := t.TempDir()
	copyDir(t, dir0, dir)
	mm, _ := filepath.Glob(filepath.Join(dir, "*.sst"))
	os.WriteFile(mm[0], orig[:size-10], 0o644)
	if db, err := Open(dir, nil); err == nil {
		db.Close()
		t.Fatal("truncated sstable accepted")
	}
}

// Random garbage and random single-byte damage to a valid file must never panic.
func TestSSTableGarbageNeverPanics(t *testing.T) {
	dir0 := flushedDB(t)
	m, _ := filepath.Glob(filepath.Join(dir0, "*.sst"))
	orig, _ := os.ReadFile(m[0])
	rng := rand.New(rand.NewSource(3))
	for i := 0; i < 500; i++ {
		dir := t.TempDir()
		copyDir(t, dir0, dir)
		mm, _ := filepath.Glob(filepath.Join(dir, "*.sst"))
		b := append([]byte(nil), orig...)
		if i%5 == 0 {
			b = make([]byte, rng.Intn(300))
			rng.Read(b)
		} else {
			b[rng.Intn(len(b))] ^= byte(1 + rng.Intn(255))
		}
		os.WriteFile(mm[0], b, 0o644)
		db, err := Open(dir, nil)
		if err != nil {
			continue
		}
		for j := 0; j < 100; j++ { // damage in the data region surfaces on read, as an error or the right value
			v, err := db.Get(fmt.Sprintf("k%03d", j))
			if err == nil && string(v) != "some-value" {
				t.Fatalf("iteration %d: wrong value returned silently", i)
			}
		}
		db.Scan("", "", 0)
		db.Close()
	}
}

// ---- 4. Failed-state behaviour ----

func TestWriteErrorPoisonsDB(t *testing.T) {
	dir := t.TempDir()
	db := open(t, dir, nil)
	db.Put("a", []byte("1"))
	db.wal.Close() // force an I/O error on the next WAL write
	if err := db.Put("b", []byte("2")); err == nil {
		t.Fatal("expected error")
	}
	if err := db.Put("c", []byte("3")); err == nil || !strings.Contains(err.Error(), "failed state") {
		t.Fatalf("db must refuse writes after an I/O error, got %v", err)
	}
	if v, err := db.Get("a"); err != nil || string(v) != "1" {
		t.Fatal("reads of already-committed data should still work")
	}
	if _, err := db.Get("b"); err != ErrNotFound {
		t.Fatal("failed write must not become visible")
	}
}

// ---- 5. Transaction semantics (what is and is not guaranteed) ----

// Classic write skew: both transactions read both keys, each writes a different one.
// Read validation must make exactly one of them fail.
func TestTxWriteSkewPrevented(t *testing.T) {
	db := open(t, t.TempDir(), nil)
	defer db.Close()
	db.Put("x", []byte("1"))
	db.Put("y", []byte("1"))
	a, b := db.Begin(), db.Begin()
	a.Get("x")
	a.Get("y")
	b.Get("x")
	b.Get("y")
	a.Put("x", []byte("0"))
	b.Put("y", []byte("0"))
	ea, eb := a.Commit(), b.Commit()
	if (ea == nil) == (eb == nil) {
		t.Fatalf("exactly one must commit: %v %v", ea, eb)
	}
}

// Reading an ABSENT key is tracked, so a concurrent insert of it conflicts (point phantom).
func TestTxAbsentKeyReadIsValidated(t *testing.T) {
	db := open(t, t.TempDir(), nil)
	defer db.Close()
	tx := db.Begin()
	if _, err := tx.Get("new"); err != ErrNotFound {
		t.Fatal(err)
	}
	db.Put("new", []byte("v"))
	tx.Put("other", []byte("x"))
	if err := tx.Commit(); err != ErrConflict {
		t.Fatalf("want conflict, got %v", err)
	}
}

// Blind writes (keys written but never read) are NOT validated: last committer wins.
func TestTxBlindWriteIsLastWriterWins(t *testing.T) {
	db := open(t, t.TempDir(), nil)
	defer db.Close()
	a, b := db.Begin(), db.Begin()
	a.Put("k", []byte("A"))
	b.Put("k", []byte("B"))
	if a.Commit() != nil || b.Commit() != nil {
		t.Fatal("blind writers should both commit")
	}
	if v, _ := db.Get("k"); string(v) != "B" {
		t.Fatalf("got %s", v)
	}
}

// A read-only transaction either commits (all its reads were still current: a consistent
// view as of its start) or reports ErrConflict. It is NOT a snapshot: before Commit it can
// observe a mix of old and new values.
func TestTxReadOnlySemantics(t *testing.T) {
	db := open(t, t.TempDir(), nil)
	defer db.Close()
	var b Batch
	b.Put("p", []byte("1"))
	b.Put("q", []byte("1"))
	db.Write(&b)
	tx := db.Begin()
	p, _ := tx.Get("p")
	var b2 Batch
	b2.Put("p", []byte("2"))
	b2.Put("q", []byte("2"))
	db.Write(&b2)
	q, _ := tx.Get("q")
	if string(p) != "1" || string(q) != "2" {
		t.Fatalf("expected to observe the mixed view (not a snapshot): p=%s q=%s", p, q)
	}
	if err := tx.Commit(); err != ErrConflict {
		t.Fatalf("the inconsistent read must be rejected at commit, got %v", err)
	}
	ok := db.Begin()
	ok.Get("p")
	if err := ok.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestTxDeleteReadYourWritesAndFinished(t *testing.T) {
	db := open(t, t.TempDir(), nil)
	defer db.Close()
	db.Put("k", []byte("v"))
	tx := db.Begin()
	tx.Delete("k")
	if _, err := tx.Get("k"); err != ErrNotFound {
		t.Fatal("tx must see its own delete")
	}
	if _, err := db.Get("k"); err != nil {
		t.Fatal("uncommitted delete leaked")
	}
	tx.Commit()
	if _, err := db.Get("k"); err != ErrNotFound {
		t.Fatal("commit did not delete")
	}
	if err := tx.Put("k", nil); err != ErrTxDone {
		t.Fatal("finished tx must refuse use")
	}
}
