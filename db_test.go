package basalt

import (
	"bufio"
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
)

func open(t *testing.T, dir string, o *Options) *DB {
	t.Helper()
	db, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func TestBasicAndPersistence(t *testing.T) {
	dir := t.TempDir()
	db := open(t, dir, nil)
	db.Put("k1", []byte("v1"))
	db.Put("k2", []byte("v2"))
	db.Delete("k1")
	if _, err := db.Get("k1"); err != ErrNotFound {
		t.Fatalf("want not found, got %v", err)
	}
	db.Close()
	db = open(t, dir, nil)
	defer db.Close()
	if v, _ := db.Get("k2"); string(v) != "v2" {
		t.Fatalf("lost k2: %q", v)
	}
	if _, err := db.Get("k1"); err != ErrNotFound {
		t.Fatal("deleted key came back")
	}
}

func TestScanAcrossLayers(t *testing.T) {
	db := open(t, t.TempDir(), &Options{MemtableBytes: 200, CompactAt: 100})
	defer db.Close()
	for i := 0; i < 200; i++ {
		db.Put(fmt.Sprintf("k%04d", i), []byte(fmt.Sprint(i)))
	}
	db.Delete("k0050")
	db.Put("k0051", []byte("new"))
	if n, _ := db.Stats(); n < 2 {
		t.Fatalf("expected several tables, got %d", n)
	}
	got, err := db.Scan("k0048", "k0054", 0)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, kv := range got {
		keys = append(keys, kv.Key)
	}
	want := []string{"k0048", "k0049", "k0051", "k0052", "k0053"}
	if fmt.Sprint(keys) != fmt.Sprint(want) {
		t.Fatalf("scan = %v want %v", keys, want)
	}
	if string(got[2].Val) != "new" {
		t.Fatal("scan returned stale value")
	}
}

// Randomised model check against a plain map, with random flush/compact/reopen.
func TestModelRandom(t *testing.T) {
	for seed := int64(1); seed <= 5; seed++ {
		rng := rand.New(rand.NewSource(seed))
		dir := t.TempDir()
		o := &Options{SyncWrites: false, MemtableBytes: 512, CompactAt: 3}
		db := open(t, dir, o)
		model := map[string]string{}
		for i := 0; i < 3000; i++ {
			k := fmt.Sprintf("key%03d", rng.Intn(150))
			switch r := rng.Intn(100); {
			case r < 55:
				v := fmt.Sprintf("v%d", rng.Int())
				db.Put(k, []byte(v))
				model[k] = v
			case r < 75:
				db.Delete(k)
				delete(model, k)
			case r < 78:
				db.Flush()
			case r < 80:
				db.Compact()
			case r < 82:
				db.Close()
				db = open(t, dir, o)
			default:
				v, err := db.Get(k)
				mv, ok := model[k]
				if ok != (err == nil) || (ok && string(v) != mv) {
					t.Fatalf("seed %d step %d: key %s got %q,%v model %q,%v", seed, i, k, v, err, mv, ok)
				}
			}
		}
		all, _ := db.Scan("", "", 0)
		if len(all) != len(model) {
			t.Fatalf("seed %d: scan has %d keys, model %d", seed, len(all), len(model))
		}
		for _, kv := range all {
			if model[kv.Key] != string(kv.Val) {
				t.Fatalf("seed %d: mismatch at %s", seed, kv.Key)
			}
		}
		db.Close()
	}
}

// Truncate the WAL at EVERY byte offset: the database must open, and must
// expose exactly a prefix of the committed batches (atomic, never half a batch).
func TestTornWALEveryOffset(t *testing.T) {
	src := t.TempDir()
	db := open(t, src, &Options{MemtableBytes: 1 << 30})
	const n = 12
	for i := 0; i < n; i++ {
		var b Batch
		b.Put(fmt.Sprintf("x%02d", i), []byte("val"))
		b.Put(fmt.Sprintf("y%02d", i), []byte("val"))
		db.Write(&b)
	}
	db.Close()
	wal, _ := os.ReadFile(filepath.Join(src, "wal.log"))
	for cut := 0; cut <= len(wal); cut++ {
		d := t.TempDir()
		os.WriteFile(filepath.Join(d, "wal.log"), wal[:cut], 0o644)
		db := open(t, d, nil)
		seen := 0
		for i := 0; i < n; i++ {
			_, ex := db.Get(fmt.Sprintf("x%02d", i))
			_, ey := db.Get(fmt.Sprintf("y%02d", i))
			if (ex == nil) != (ey == nil) {
				t.Fatalf("cut %d: batch %d half applied", cut, i)
			}
			if ex == nil {
				if seen != i {
					t.Fatalf("cut %d: batch %d visible but an earlier one is not", cut, i)
				}
				seen++
			}
		}
		db.Close()
		if cut == len(wal) && seen != n {
			t.Fatalf("intact WAL lost data: %d/%d", seen, n)
		}
	}
}

func TestCorruptWALByteFlipStopsReplay(t *testing.T) {
	src := t.TempDir()
	db := open(t, src, &Options{MemtableBytes: 1 << 30})
	for i := 0; i < 5; i++ {
		db.Put(fmt.Sprintf("k%d", i), []byte("v"))
	}
	db.Close()
	p := filepath.Join(src, "wal.log")
	wal, _ := os.ReadFile(p)
	wal[len(wal)/2] ^= 0xff
	os.WriteFile(p, wal, 0o644)
	db = open(t, src, nil)
	defer db.Close()
	if _, err := db.Get("k4"); err != ErrNotFound {
		t.Fatal("record after corruption must not be applied")
	}
	if _, err := db.Get("k0"); err != nil {
		t.Fatal("record before corruption must survive")
	}
}

func TestSSTableCorruptionDetected(t *testing.T) {
	dir := t.TempDir()
	db := open(t, dir, nil)
	for i := 0; i < 20; i++ {
		db.Put(fmt.Sprintf("k%02d", i), []byte("value-value"))
	}
	db.Flush()
	db.Close()
	matches, _ := filepath.Glob(filepath.Join(dir, "*.sst"))
	b, _ := os.ReadFile(matches[0])
	b[10] ^= 0xff // inside the data region
	os.WriteFile(matches[0], b, 0o644)
	db = open(t, dir, nil)
	defer db.Close()
	bad := 0
	for i := 0; i < 20; i++ {
		if v, err := db.Get(fmt.Sprintf("k%02d", i)); err != nil && err != ErrNotFound {
			bad++
		} else if err == nil && string(v) != "value-value" {
			t.Fatal("corrupt data returned silently")
		}
	}
	if bad == 0 {
		t.Fatal("corruption not reported")
	}
}

func TestOrphanFilesCleaned(t *testing.T) {
	dir := t.TempDir()
	db := open(t, dir, nil)
	db.Put("a", []byte("1"))
	db.Flush()
	db.Close()
	os.WriteFile(filepath.Join(dir, "000099.sst"), []byte("junk from crashed compaction"), 0o644)
	db = open(t, dir, nil)
	defer db.Close()
	if _, err := os.Stat(filepath.Join(dir, "000099.sst")); err == nil {
		t.Fatal("orphan sst not removed")
	}
}

func TestBatchAtomicVisibility(t *testing.T) {
	db := open(t, t.TempDir(), &Options{SyncWrites: false})
	defer db.Close()
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			var b Batch
			v := []byte(fmt.Sprint(i))
			b.Put("p", v)
			b.Put("q", v)
			db.Write(&b)
		}
	}()
	for i := 0; i < 2000; i++ {
		kvs, _ := db.Scan("p", "r", 0)
		if len(kvs) == 2 && !bytes.Equal(kvs[0].Val, kvs[1].Val) {
			t.Fatalf("torn read: %s vs %s", kvs[0].Val, kvs[1].Val)
		}
	}
	close(stop)
	wg.Wait()
}

func TestTxConflictAndReadYourWrites(t *testing.T) {
	db := open(t, t.TempDir(), nil)
	defer db.Close()
	db.Put("bal", []byte("100"))
	t1 := db.Begin()
	t2 := db.Begin()
	t1.Get("bal")
	t2.Get("bal")
	t1.Put("bal", []byte("150"))
	if v, _ := t1.Get("bal"); string(v) != "150" {
		t.Fatal("no read-your-writes")
	}
	t2.Put("bal", []byte("50"))
	if err := t1.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := t2.Commit(); err != ErrConflict {
		t.Fatalf("want conflict, got %v", err)
	}
	if v, _ := db.Get("bal"); string(v) != "150" {
		t.Fatalf("loser's write leaked: %s", v)
	}
	rb := db.Begin()
	rb.Put("bal", []byte("1"))
	rb.Rollback()
	if v, _ := db.Get("bal"); string(v) != "150" {
		t.Fatal("rollback applied")
	}
}

// Concurrent transfers with retry on conflict: total money must be conserved.
func TestTxBankInvariant(t *testing.T) {
	db := open(t, t.TempDir(), &Options{SyncWrites: false, MemtableBytes: 2048})
	defer db.Close()
	const accts, start = 8, 1000
	for i := 0; i < accts; i++ {
		db.Put(fmt.Sprintf("acct%d", i), []byte(fmt.Sprint(start)))
	}
	var wg sync.WaitGroup
	var conflicts, commits int64
	var cm sync.Mutex
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for i := 0; i < 300; i++ {
				a, b := rng.Intn(accts), rng.Intn(accts)
				if a == b {
					continue
				}
				for {
					tx := db.Begin()
					va, _ := tx.Get(fmt.Sprintf("acct%d", a))
					vb, _ := tx.Get(fmt.Sprintf("acct%d", b))
					var x, y int
					fmt.Sscan(string(va), &x)
					fmt.Sscan(string(vb), &y)
					time.Sleep(time.Duration(rng.Intn(200)) * time.Microsecond) // widen the race window
					amt := rng.Intn(50)
					tx.Put(fmt.Sprintf("acct%d", a), []byte(fmt.Sprint(x-amt)))
					tx.Put(fmt.Sprintf("acct%d", b), []byte(fmt.Sprint(y+amt)))
					err := tx.Commit()
					cm.Lock()
					if err == ErrConflict {
						conflicts++
						cm.Unlock()
						continue
					}
					commits++
					cm.Unlock()
					break
				}
			}
		}(int64(w))
	}
	wg.Wait()
	total := 0
	for i := 0; i < accts; i++ {
		v, _ := db.Get(fmt.Sprintf("acct%d", i))
		var x int
		fmt.Sscan(string(v), &x)
		total += x
	}
	if total != accts*start {
		t.Fatalf("money not conserved: %d", total)
	}
	t.Logf("commits=%d conflicts(retried)=%d total=%d", commits, conflicts, total)
}

// Real crash test: SIGKILL a writer process at random moments, reopen, and
// check that every acknowledged batch is present and atomic.
func TestKillNineCrashRecovery(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "crashwriter")
	if out, err := exec.Command("go", "build", "-o", bin, "./internal/crashwriter").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(42))
	lastAck := -1
	for round := 0; round < 12; round++ {
		cmd := exec.Command(bin, dir)
		out, _ := cmd.StdoutPipe()
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		// each round starts from scratch numbering? No: the helper restarts at 0 and
		// overwrites, so track acks per round only.
		sc := bufio.NewScanner(out)
		target := 20 + rng.Intn(400)
		acked := -1
		for sc.Scan() {
			var n int
			if _, err := fmt.Sscanf(sc.Text(), "ack %d", &n); err == nil {
				acked = n
			} else {
				t.Fatalf("helper said: %s", sc.Text())
			}
			if acked >= target {
				break
			}
		}
		time.Sleep(time.Duration(rng.Intn(3)) * time.Millisecond)
		cmd.Process.Signal(syscall.SIGKILL)
		cmd.Wait()
		lastAck = acked
		db := open(t, dir, nil)
		for i := 0; i <= acked; i++ {
			v := fmt.Sprintf("value-%d", i)
			bv, err := db.Get(fmt.Sprintf("b%06d", i))
			if err != nil || string(bv) != v {
				t.Fatalf("round %d: acked batch %d lost (b key): %v %q", round, i, err, bv)
			}
			av, err := db.Get(fmt.Sprintf("a%06d", i))
			// The helper keeps running after the last ack we read, so a later
			// (unacked but durable) batch may already have deleted a(i) when (i+3)%7==0.
			mayBeDeleted := (i+3)%7 == 0
			if i+3 <= acked && mayBeDeleted {
				if err != ErrNotFound {
					t.Fatalf("round %d: acked tombstone for a%06d lost", round, i)
				}
			} else if mayBeDeleted && err == ErrNotFound {
				// allowed
			} else if err != nil || string(av) != v {
				t.Fatalf("round %d: acked batch %d lost (a key): %v %q", round, i, err, av)
			}
		}
		db.Close()
	}
	t.Logf("12 SIGKILL rounds ok; last round acked %d batches", lastAck)
}
