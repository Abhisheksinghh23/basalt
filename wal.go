package basalt

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
)

// Op kinds.
const (
	opPut byte = 1
	opDel byte = 2
)

type op struct {
	kind byte
	key  string
	val  []byte
}

// WAL record: [crc32 u32][len u32][payload]; payload = seq u64, n uvarint, n * (kind, klen uvarint, key, vlen uvarint, val).
// One record == one atomic batch. A torn or corrupt tail ends replay and is truncated away.

func encodeBatch(seq uint64, ops []op) []byte {
	payload := make([]byte, 8, 64)
	binary.LittleEndian.PutUint64(payload, seq)
	payload = binary.AppendUvarint(payload, uint64(len(ops)))
	for _, o := range ops {
		payload = append(payload, o.kind)
		payload = binary.AppendUvarint(payload, uint64(len(o.key)))
		payload = append(payload, o.key...)
		payload = binary.AppendUvarint(payload, uint64(len(o.val)))
		payload = append(payload, o.val...)
	}
	rec := make([]byte, 8, 8+len(payload))
	binary.LittleEndian.PutUint32(rec[0:], crc32.ChecksumIEEE(payload))
	binary.LittleEndian.PutUint32(rec[4:], uint32(len(payload)))
	return append(rec, payload...)
}

var errCorrupt = errors.New("basalt: corrupt record")

func decodeBatch(p []byte) (uint64, []op, error) {
	if len(p) < 9 {
		return 0, nil, errCorrupt
	}
	seq := binary.LittleEndian.Uint64(p)
	p = p[8:]
	n, k := binary.Uvarint(p)
	if k <= 0 {
		return 0, nil, errCorrupt
	}
	p = p[k:]
	ops := make([]op, 0, n)
	for i := uint64(0); i < n; i++ {
		if len(p) < 1 {
			return 0, nil, errCorrupt
		}
		kind := p[0]
		p = p[1:]
		kl, k := binary.Uvarint(p)
		if k <= 0 || uint64(len(p)-k) < kl {
			return 0, nil, errCorrupt
		}
		key := string(p[k : k+int(kl)])
		p = p[k+int(kl):]
		vl, k := binary.Uvarint(p)
		if k <= 0 || uint64(len(p)-k) < vl {
			return 0, nil, errCorrupt
		}
		val := append([]byte(nil), p[k:k+int(vl)]...)
		p = p[k+int(vl):]
		ops = append(ops, op{kind, key, val})
	}
	return seq, ops, nil
}

// replayWAL calls fn for every intact batch and returns the byte offset of the
// end of the last intact record.
func replayWAL(path string, fn func(seq uint64, ops []op)) (int64, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	var good int64
	hdr := make([]byte, 8)
	for {
		if _, err := io.ReadFull(r, hdr); err != nil {
			return good, nil // EOF or torn header
		}
		sum := binary.LittleEndian.Uint32(hdr[0:])
		n := binary.LittleEndian.Uint32(hdr[4:])
		if n > 1<<30 {
			return good, nil
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return good, nil
		}
		if crc32.ChecksumIEEE(payload) != sum {
			return good, nil
		}
		seq, ops, err := decodeBatch(payload)
		if err != nil {
			return good, nil
		}
		fn(seq, ops)
		good += 8 + int64(n)
	}
}
