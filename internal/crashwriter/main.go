// crashwriter is a test helper: it commits atomic two-key batches forever and
// prints "ack N" only after commit N returned (i.e. is durable). The crash
// test SIGKILLs it at a random moment.
package main

import (
	"fmt"
	"os"

	"basalt"
)

func main() {
	db, err := basalt.Open(os.Args[1], &basalt.Options{SyncWrites: true, MemtableBytes: 4096, CompactAt: 3})
	if err != nil {
		fmt.Println("open error:", err)
		os.Exit(2)
	}
	for i := 0; ; i++ {
		v := []byte(fmt.Sprintf("value-%d", i))
		var b basalt.Batch
		b.Put(fmt.Sprintf("a%06d", i), v)
		b.Put(fmt.Sprintf("b%06d", i), v)
		if i%7 == 0 && i > 0 {
			b.Delete(fmt.Sprintf("a%06d", i-3)) // exercise tombstones; b-key stays
		}
		if err := db.Write(&b); err != nil {
			fmt.Println("write error:", err)
			os.Exit(3)
		}
		fmt.Printf("ack %d\n", i)
	}
}
