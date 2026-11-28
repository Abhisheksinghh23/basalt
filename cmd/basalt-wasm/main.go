//go:build js && wasm

// basalt-wasm runs the real Basalt engine in the browser (GOOS=js GOARCH=wasm)
// on an in-memory filesystem supplied by web/fs.js. It exposes basaltExec(line)
// with the same line protocol as cmd/basalt-server, plus FLUSH, COMPACT, FILES, REOPEN.
package main

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"syscall/js"

	"basalt"
)

const dir = "/data"

var (
	db *basalt.DB
	tx *basalt.Tx
)

func open() {
	var err error
	// small memtable so flush/compaction are easy to trigger in a demo
	db, err = basalt.Open(dir, &basalt.Options{SyncWrites: true, MemtableBytes: 4096, CompactAt: 4})
	if err != nil {
		panic(err)
	}
}

func exec(line string) string {
	var sb strings.Builder
	reply := func(s string, a ...any) { fmt.Fprintf(&sb, s+"\n", a...) }
	parts := strings.SplitN(strings.TrimSpace(line), " ", 3)
	cmd := strings.ToUpper(parts[0])
	arg := func(i int) string {
		if i < len(parts) {
			return parts[i]
		}
		return ""
	}
	switch cmd {
	case "":
	case "PING":
		reply("PONG")
	case "SET":
		if len(parts) < 3 {
			reply("ERR usage: SET key value")
			break
		}
		var err error
		if tx != nil {
			err = tx.Put(parts[1], []byte(parts[2]))
		} else {
			err = db.Put(parts[1], []byte(parts[2]))
		}
		if err != nil {
			reply("ERR %v", err)
		} else {
			reply("OK")
		}
	case "GET":
		var v []byte
		var err error
		if tx != nil {
			v, err = tx.Get(arg(1))
		} else {
			v, err = db.Get(arg(1))
		}
		if err == basalt.ErrNotFound {
			reply("NIL")
		} else if err != nil {
			reply("ERR %v", err)
		} else {
			reply("VALUE %s", v)
		}
	case "DEL":
		var err error
		if tx != nil {
			err = tx.Delete(arg(1))
		} else {
			err = db.Delete(arg(1))
		}
		if err != nil {
			reply("ERR %v", err)
		} else {
			reply("OK")
		}
	case "SCAN":
		limit := 0
		if len(parts) == 3 {
			f := strings.Fields(parts[2])
			if len(f) > 1 {
				limit, _ = strconv.Atoi(f[1])
			}
			parts[2] = f[0]
		}
		kvs, err := db.Scan(arg(1), arg(2), limit)
		if err != nil {
			reply("ERR %v", err)
			break
		}
		for _, kv := range kvs {
			reply("%s %s", kv.Key, kv.Val)
		}
		reply("END %d", len(kvs))
	case "BEGIN":
		if tx != nil {
			reply("ERR transaction already open")
		} else {
			tx = db.Begin()
			reply("OK")
		}
	case "COMMIT":
		if tx == nil {
			reply("ERR no transaction")
			break
		}
		err := tx.Commit()
		tx = nil
		if err == basalt.ErrConflict {
			reply("CONFLICT")
		} else if err != nil {
			reply("ERR %v", err)
		} else {
			reply("OK")
		}
	case "ROLLBACK":
		if tx != nil {
			tx.Rollback()
			tx = nil
		}
		reply("OK")
	case "STATS":
		n, m := db.Stats()
		reply("tables=%d memtable_bytes=%d", n, m)
	case "FLUSH":
		if err := db.Flush(); err != nil {
			reply("ERR %v", err)
		} else {
			reply("OK")
		}
	case "COMPACT":
		if err := db.Compact(); err != nil {
			reply("ERR %v", err)
		} else {
			reply("OK")
		}
	case "REOPEN":
		// close and reopen the database from its files (replays WAL, reads MANIFEST)
		if tx != nil {
			tx.Rollback()
			tx = nil
		}
		db.Close()
		open()
		reply("OK reopened from files")
	case "FILES":
		ents, _ := os.ReadDir(dir)
		names := []string{}
		for _, e := range ents {
			if i, err := e.Info(); err == nil {
				names = append(names, fmt.Sprintf("%s (%d bytes)", e.Name(), i.Size()))
			}
		}
		sort.Strings(names)
		for _, n := range names {
			reply("%s", n)
		}
	default:
		reply("ERR unknown command")
	}
	return strings.TrimRight(sb.String(), "\n")
}

func main() {
	open()
	js.Global().Set("basaltExec", js.FuncOf(func(this js.Value, args []js.Value) any {
		defer func() { recover() }()
		return exec(args[0].String())
	}))
	js.Global().Set("basaltReady", true)
	select {}
}
