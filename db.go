// Package basalt is a small embedded, crash-safe key-value database:
// write-ahead log + in-memory memtable + immutable sorted-string tables
// (sparse index, bloom filter, per-entry checksums) + compaction + atomic
// batches + optimistic serializable transactions.
package basalt

import (
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

var (
	ErrNotFound = errors.New("basalt: key not found")
	ErrConflict = errors.New("basalt: transaction conflict")
	ErrClosed   = errors.New("basalt: database closed")
	ErrTxDone   = errors.New("basalt: transaction finished")
	ErrLocked   = errors.New("basalt: database directory is locked by another opener")
	ErrFailed   = errors.New("basalt: database is in a failed state after an I/O error; reopen to recover")
)

type Options struct {
	SyncWrites    bool // fsync the WAL on every commit (durable against power loss)
	MemtableBytes int  // flush threshold, default 1 MiB
	CompactAt     int  // compact when this many tables exist, default 4
}

type DB struct {
	mu     sync.RWMutex
	dir    string
	opts   Options
	wal    *os.File
	mem    map[string]entry
	memSz  int
	tables []*sstable // oldest first
	nextID uint64
	seq    uint64
	last   map[string]uint64 // key -> seq of last commit since open (for tx validation)
	closed bool
	failed error // sticky: set after a WAL/flush I/O error
	lock   *os.File
	hook   func(point string) // test-only crash-point observer
}

func (db *DB) at(p string) {
	if db.hook != nil {
		db.hook(p)
	}
}

func Open(dir string, o *Options) (*DB, error) {
	opts := Options{SyncWrites: true, MemtableBytes: 1 << 20, CompactAt: 4}
	if o != nil {
		opts = *o
		if opts.MemtableBytes <= 0 {
			opts.MemtableBytes = 1 << 20
		}
		if opts.CompactAt < 2 {
			opts.CompactAt = 4
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lk, err := lockDir(filepath.Join(dir, "LOCK"))
	if err != nil {
		return nil, err
	}
	db := &DB{dir: dir, opts: opts, mem: map[string]entry{}, last: map[string]uint64{}, nextID: 1, lock: lk}
	fail := func(err error) (*DB, error) {
		db.closeTables()
		lk.Close()
		return nil, err
	}
	ids, haveManifest, err := readManifest(filepath.Join(dir, "MANIFEST"))
	if err != nil {
		return fail(err)
	}
	if !haveManifest {
		// Never delete "orphans" if the manifest vanished: that would destroy every table.
		if m, _ := filepath.Glob(filepath.Join(dir, "*.sst")); len(m) > 0 {
			return fail(fmt.Errorf("basalt: MANIFEST missing but %d sstable(s) present; refusing to open", len(m)))
		}
		// Fresh database: create the manifest now, so from here on a missing manifest
		// means damage, while an sstable absent from it is a crashed flush (an orphan).
		if err := db.writeManifest(nil); err != nil {
			return fail(err)
		}
	}
	live := map[string]bool{"MANIFEST": true, "wal.log": true, "LOCK": true}
	for _, id := range ids {
		name := sstName(id)
		t, err := openSSTable(id, filepath.Join(dir, name))
		if err != nil {
			return fail(err)
		}
		db.tables = append(db.tables, t)
		live[name] = true
		if id >= db.nextID {
			db.nextID = id + 1
		}
	}
	// remove orphans left by a crash mid-flush/compaction
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if !live[e.Name()] {
			os.Remove(filepath.Join(dir, e.Name()))
		}
	}
	walPath := filepath.Join(dir, "wal.log")
	good, err := replayWAL(walPath, func(seq uint64, ops []op) {
		db.apply(ops)
		if seq > db.seq {
			db.seq = seq
		}
	})
	if err != nil {
		return fail(err)
	}
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return fail(err)
	}
	if err := f.Truncate(good); err != nil { // drop torn tail
		f.Close()
		return fail(err)
	}
	if _, err := f.Seek(good, 0); err != nil {
		f.Close()
		return fail(err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fail(err)
	}
	if err := syncDir(dir); err != nil {
		f.Close()
		return fail(err)
	}
	db.wal = f
	return db, nil
}

func sstName(id uint64) string { return fmt.Sprintf("%06d.sst", id) }

// Manifest format: one table id per line, then a final "crc <hex>" line over the id lines.
func readManifest(path string) ([]uint64, bool, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	last := lines[len(lines)-1]
	var want uint32
	if _, err := fmt.Sscanf(last, "crc %x", &want); err != nil {
		return nil, true, errors.New("basalt: manifest has no valid checksum line")
	}
	body := strings.Join(lines[:len(lines)-1], "\n")
	if len(lines) > 1 {
		body += "\n"
	}
	if crc32.ChecksumIEEE([]byte(body)) != want {
		return nil, true, errors.New("basalt: manifest checksum mismatch")
	}
	var ids []uint64
	for _, l := range lines[:len(lines)-1] {
		id, err := strconv.ParseUint(strings.TrimSpace(l), 10, 64)
		if err != nil {
			return nil, true, fmt.Errorf("basalt: bad manifest entry: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, true, nil
}

// writeManifest atomically replaces the manifest (tmp + fsync + rename + dir fsync).
func (db *DB) writeManifest(tables []*sstable) error {
	var sb strings.Builder
	for _, t := range tables {
		sb.WriteString(strconv.FormatUint(t.id, 10) + "\n")
	}
	sb.WriteString(fmt.Sprintf("crc %08x\n", crc32.ChecksumIEEE([]byte(sb.String()))))
	tmp := filepath.Join(db.dir, "MANIFEST.tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(sb.String()); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	db.at("manifest:tmp-synced")
	if err := os.Rename(tmp, filepath.Join(db.dir, "MANIFEST")); err != nil {
		return err
	}
	db.at("manifest:renamed")
	return syncDir(db.dir)
}

func (db *DB) closeTables() {
	for _, t := range db.tables {
		t.close()
	}
}

func (db *DB) apply(ops []op) {
	for _, o := range ops {
		if old, ok := db.mem[o.key]; ok {
			db.memSz -= len(old.key) + len(old.val)
		}
		e := entry{key: o.key, val: o.val, del: o.kind == opDel}
		db.mem[o.key] = e
		db.memSz += len(e.key) + len(e.val)
	}
}

// Batch is an atomic group of writes: after a crash all of it or none of it is visible.
type Batch struct{ ops []op }

func (b *Batch) Put(key string, val []byte) {
	b.ops = append(b.ops, op{opPut, key, append([]byte(nil), val...)})
}
func (b *Batch) Delete(key string) { b.ops = append(b.ops, op{kind: opDel, key: key}) }

func (db *DB) Write(b *Batch) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.commitLocked(b.ops)
}

func (db *DB) commitLocked(ops []op) error {
	if db.closed {
		return ErrClosed
	}
	if db.failed != nil {
		return db.failed
	}
	if len(ops) == 0 {
		return nil
	}
	seq := db.seq + 1
	// After any WAL error we stop accepting writes: appending after a partial
	// record would make replay stop before the later (acknowledged) records.
	if _, err := db.wal.Write(encodeBatch(seq, ops)); err != nil {
		db.failed = fmt.Errorf("%w: %v", ErrFailed, err)
		return db.failed
	}
	if db.opts.SyncWrites {
		if err := db.wal.Sync(); err != nil {
			db.failed = fmt.Errorf("%w: %v", ErrFailed, err)
			return db.failed
		}
	}
	db.seq = seq
	db.apply(ops)
	for _, o := range ops {
		db.last[o.key] = seq
	}
	if db.memSz >= db.opts.MemtableBytes {
		return db.flushLocked()
	}
	return nil
}

func (db *DB) Put(key string, val []byte) error {
	return db.Write(&Batch{ops: []op{{opPut, key, append([]byte(nil), val...)}}})
}

func (db *DB) Delete(key string) error {
	return db.Write(&Batch{ops: []op{{kind: opDel, key: key}}})
}

func (db *DB) Get(key string) ([]byte, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.getLocked(key)
}

func (db *DB) getLocked(key string) ([]byte, error) {
	if db.closed {
		return nil, ErrClosed
	}
	if e, ok := db.mem[key]; ok {
		if e.del {
			return nil, ErrNotFound
		}
		return append([]byte(nil), e.val...), nil
	}
	for i := len(db.tables) - 1; i >= 0; i-- {
		e, ok, err := db.tables[i].get(key)
		if err != nil {
			return nil, err
		}
		if ok {
			if e.del {
				return nil, ErrNotFound
			}
			return e.val, nil
		}
	}
	return nil, ErrNotFound
}

type KV struct {
	Key string
	Val []byte
}

// Scan returns live pairs with lo <= key < hi in key order (hi=="" means no upper bound).
// limit<=0 means no limit. The result is materialised in memory.
func (db *DB) Scan(lo, hi string, limit int) ([]KV, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}
	merged := map[string]entry{}
	for _, t := range db.tables { // oldest to newest: newer overwrite
		es, err := t.scan(lo, hi)
		if err != nil {
			return nil, err
		}
		for _, e := range es {
			merged[e.key] = e
		}
	}
	for k, e := range db.mem {
		if k >= lo && (hi == "" || k < hi) {
			merged[k] = e
		}
	}
	keys := make([]string, 0, len(merged))
	for k, e := range merged {
		if !e.del {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	if limit > 0 && len(keys) > limit {
		keys = keys[:limit]
	}
	out := make([]KV, len(keys))
	for i, k := range keys {
		out[i] = KV{k, merged[k].val}
	}
	return out, nil
}

// Flush forces the memtable to disk.
func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.flushLocked()
}

func (db *DB) flushLocked() error {
	if db.closed {
		return ErrClosed
	}
	if db.failed != nil {
		return db.failed
	}
	if len(db.mem) == 0 {
		return nil
	}
	es := make([]entry, 0, len(db.mem))
	for _, e := range db.mem {
		es = append(es, e)
	}
	sort.Slice(es, func(i, j int) bool { return es[i].key < es[j].key })
	id := db.nextID
	db.nextID++
	final := filepath.Join(db.dir, sstName(id))
	if err := writeSSTable(final, es); err != nil {
		return err
	}
	db.at("flush:sst-written")
	if err := syncDir(db.dir); err != nil { // make the new file's directory entry durable before the manifest names it
		return err
	}
	db.at("flush:sst-dirsynced")
	t, err := openSSTable(id, final)
	if err != nil {
		return err
	}
	// Order matters for crash safety: sst durable -> manifest -> reset WAL.
	// A crash after the manifest but before the WAL reset just replays
	// already-flushed (idempotent) writes.
	if err := db.writeManifest(append(append([]*sstable(nil), db.tables...), t)); err != nil {
		t.close()
		return err
	}
	db.tables = append(db.tables, t)
	db.mem = map[string]entry{}
	db.memSz = 0
	if err := db.wal.Truncate(0); err != nil {
		db.failed = fmt.Errorf("%w: %v", ErrFailed, err)
		return db.failed
	}
	if _, err := db.wal.Seek(0, 0); err != nil {
		db.failed = fmt.Errorf("%w: %v", ErrFailed, err)
		return db.failed
	}
	if err := db.wal.Sync(); err != nil {
		db.failed = fmt.Errorf("%w: %v", ErrFailed, err)
		return db.failed
	}
	db.at("flush:wal-reset")
	if len(db.tables) >= db.opts.CompactAt {
		return db.compactLocked()
	}
	return nil
}

// Compact merges all tables into one and drops tombstones.
func (db *DB) Compact() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.compactLocked()
}

func (db *DB) compactLocked() error {
	if len(db.tables) < 2 {
		return nil
	}
	merged := map[string]entry{}
	for _, t := range db.tables {
		es, err := t.scan("", "")
		if err != nil {
			return err
		}
		for _, e := range es {
			merged[e.key] = e
		}
	}
	es := make([]entry, 0, len(merged))
	for _, e := range merged {
		if !e.del { // full compaction: tombstones have nothing left to shadow
			es = append(es, e)
		}
	}
	sort.Slice(es, func(i, j int) bool { return es[i].key < es[j].key })
	id := db.nextID
	db.nextID++
	final := filepath.Join(db.dir, sstName(id))
	if err := writeSSTable(final, es); err != nil {
		return err
	}
	db.at("compact:sst-written")
	if err := syncDir(db.dir); err != nil {
		return err
	}
	t, err := openSSTable(id, final)
	if err != nil {
		return err
	}
	if err := db.writeManifest([]*sstable{t}); err != nil {
		t.close()
		return err
	}
	old := db.tables
	db.tables = []*sstable{t}
	for i, o := range old {
		o.close()
		os.Remove(o.path)
		if i == 0 {
			db.at("compact:first-old-deleted")
		}
	}
	db.at("compact:old-deleted")
	return nil
}

func (db *DB) Stats() (tables int, memBytes int) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return len(db.tables), db.memSz
}

func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	db.closeTables()
	err := db.wal.Close()
	db.lock.Close()
	return err
}

// ---- Transactions: optimistic, validated at commit (serializable for point reads/writes) ----

type Tx struct {
	db     *DB
	start  uint64
	reads  map[string]struct{}
	writes map[string]op
	done   bool
}

func (db *DB) Begin() *Tx {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return &Tx{db: db, start: db.seq, reads: map[string]struct{}{}, writes: map[string]op{}}
}

func (tx *Tx) Get(key string) ([]byte, error) {
	if tx.done {
		return nil, ErrTxDone
	}
	if w, ok := tx.writes[key]; ok {
		if w.kind == opDel {
			return nil, ErrNotFound
		}
		return append([]byte(nil), w.val...), nil
	}
	tx.reads[key] = struct{}{}
	return tx.db.Get(key)
}

func (tx *Tx) Put(key string, val []byte) error {
	if tx.done {
		return ErrTxDone
	}
	tx.writes[key] = op{opPut, key, append([]byte(nil), val...)}
	return nil
}

func (tx *Tx) Delete(key string) error {
	if tx.done {
		return ErrTxDone
	}
	tx.writes[key] = op{kind: opDel, key: key}
	return nil
}

func (tx *Tx) Rollback() { tx.done = true }

// Commit fails with ErrConflict if any key this transaction read was
// committed by someone else after the transaction began.
func (tx *Tx) Commit() error {
	if tx.done {
		return ErrTxDone
	}
	tx.done = true
	db := tx.db
	db.mu.Lock()
	defer db.mu.Unlock()
	for k := range tx.reads {
		if db.last[k] > tx.start {
			return ErrConflict
		}
	}
	keys := make([]string, 0, len(tx.writes))
	for k := range tx.writes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	ops := make([]op, 0, len(keys))
	for _, k := range keys {
		ops = append(ops, tx.writes[k])
	}
	return db.commitLocked(ops)
}
