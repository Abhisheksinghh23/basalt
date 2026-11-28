// basalt-server exposes a Basalt database over a simple line-based TCP protocol.
//
//	SET key value | GET key | DEL key | SCAN lo hi [limit] | STATS | PING | QUIT
//	BEGIN | (GET/SET/DEL inside) | COMMIT | ROLLBACK
//
// Keys cannot contain spaces; the value is the rest of the line.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"basalt"
)

func main() {
	dir := flag.String("dir", "./data", "database directory")
	addr := flag.String("addr", "127.0.0.1:7379", "listen address (loopback by default: the protocol has no auth)")
	flag.Parse()
	db, err := basalt.Open(*dir, nil)
	if err != nil {
		log.Fatal(err)
	}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("basalt listening on %s, data in %s", ln.Addr(), *dir)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() { <-sig; ln.Close(); db.Close(); os.Exit(0) }()
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go serve(db, c)
	}
}

func serve(db *basalt.DB, c net.Conn) {
	defer c.Close()
	sc := bufio.NewScanner(c)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	w := bufio.NewWriter(c)
	var tx *basalt.Tx
	reply := func(s string, a ...any) { fmt.Fprintf(w, s+"\n", a...); w.Flush() }
	for sc.Scan() {
		parts := strings.SplitN(strings.TrimSpace(sc.Text()), " ", 3)
		cmd := strings.ToUpper(parts[0])
		arg := func(i int) string {
			if i < len(parts) {
				return parts[i]
			}
			return ""
		}
		switch cmd {
		case "PING":
			reply("PONG")
		case "QUIT":
			reply("BYE")
			return
		case "SET":
			if len(parts) < 3 {
				reply("ERR usage: SET key value")
				continue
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
				continue
			}
			for _, kv := range kvs {
				fmt.Fprintf(w, "%s %s\n", kv.Key, kv.Val)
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
				continue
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
		default:
			reply("ERR unknown command")
		}
	}
	if tx != nil {
		tx.Rollback()
	}
}
