// basalt-bench measures single-thread throughput. Numbers depend on the machine
// and filesystem; run it yourself rather than trusting a quoted figure.
package main

import (
	"flag"
	"fmt"
	"math/rand"
	"os"
	"time"

	"basalt"
)

func main() {
	n := flag.Int("n", 100000, "operations per phase")
	sync := flag.Bool("sync", false, "fsync every write")
	flag.Parse()
	dir, _ := os.MkdirTemp("", "basalt-bench")
	defer os.RemoveAll(dir)
	db, err := basalt.Open(dir, &basalt.Options{SyncWrites: *sync})
	if err != nil {
		panic(err)
	}
	defer db.Close()
	val := make([]byte, 100)
	t0 := time.Now()
	for i := 0; i < *n; i++ {
		db.Put(fmt.Sprintf("key%09d", i), val)
	}
	d := time.Since(t0)
	fmt.Printf("sync=%v  write  %d ops  %8.0f ops/s\n", *sync, *n, float64(*n)/d.Seconds())
	tables, _ := db.Stats()
	t0 = time.Now()
	rng := rand.New(rand.NewSource(1))
	hit := 0
	for i := 0; i < *n; i++ {
		if _, err := db.Get(fmt.Sprintf("key%09d", rng.Intn(*n))); err == nil {
			hit++
		}
	}
	d = time.Since(t0)
	fmt.Printf("sync=%v  read   %d ops  %8.0f ops/s (hits %d, tables %d)\n", *sync, *n, float64(*n)/d.Seconds(), hit, tables)
	t0 = time.Now()
	for i := 0; i < *n; i++ {
		db.Get(fmt.Sprintf("miss%09d", i))
	}
	d = time.Since(t0)
	fmt.Printf("sync=%v  absent %d ops  %8.0f ops/s (bloom filter skips tables)\n", *sync, *n, float64(*n)/d.Seconds())
}
