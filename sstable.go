package basalt

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"sort"
)

// SSTable layout:
//   data:   entries sorted by key. entry = flag(1) klen(uvarint) vlen(uvarint) key val crc32(4)
//   index:  count(uvarint) then every indexEvery-th entry: klen(uvarint) key offset(uvarint)
//   bloom:  raw bloom bits
//   footer: indexOff u64, bloomOff u64, count u64, k u32, crc32(index+bloom) u32, magic u64   (40 bytes)

const (
	indexEvery = 16
	footerSize = 40
	sstMagic   = 0x42415341_4c54_0001
	flagPut    = 0
	flagDel    = 1
)

type entry struct {
	key string
	val []byte
	del bool
}

func appendEntry(buf []byte, e entry) []byte {
	start := len(buf)
	flag := byte(flagPut)
	if e.del {
		flag = flagDel
	}
	buf = append(buf, flag)
	buf = binary.AppendUvarint(buf, uint64(len(e.key)))
	buf = binary.AppendUvarint(buf, uint64(len(e.val)))
	buf = append(buf, e.key...)
	buf = append(buf, e.val...)
	sum := crc32.ChecksumIEEE(buf[start:])
	return binary.LittleEndian.AppendUint32(buf, sum)
}

// parseEntry decodes one entry from p, returning bytes consumed.
func parseEntry(p []byte) (entry, int, error) {
	if len(p) < 3 {
		return entry{}, 0, errCorrupt
	}
	flag := p[0]
	kl, a := binary.Uvarint(p[1:])
	if a <= 0 {
		return entry{}, 0, errCorrupt
	}
	vl, b := binary.Uvarint(p[1+a:])
	if b <= 0 {
		return entry{}, 0, errCorrupt
	}
	h := 1 + a + b
	total := h + int(kl) + int(vl) + 4
	if kl > 1<<30 || vl > 1<<30 || len(p) < total {
		return entry{}, 0, errCorrupt
	}
	if crc32.ChecksumIEEE(p[:total-4]) != binary.LittleEndian.Uint32(p[total-4:]) {
		return entry{}, 0, fmt.Errorf("basalt: sstable checksum mismatch")
	}
	return entry{
		key: string(p[h : h+int(kl)]),
		val: append([]byte(nil), p[h+int(kl):h+int(kl)+int(vl)]...),
		del: flag == flagDel,
	}, total, nil
}

func writeSSTable(path string, entries []entry) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	var data, index []byte
	bl := newBloom(len(entries))
	var idxKeys int
	for i, e := range entries {
		if i%indexEvery == 0 {
			index = binary.AppendUvarint(index, uint64(len(e.key)))
			index = append(index, e.key...)
			index = binary.AppendUvarint(index, uint64(len(data)))
			idxKeys++
		}
		bl.add(e.key)
		data = appendEntry(data, e)
	}
	index = append(binary.AppendUvarint(nil, uint64(idxKeys)), index...)
	idxOff := uint64(len(data))
	bloomOff := idxOff + uint64(len(index))
	footer := make([]byte, footerSize)
	binary.LittleEndian.PutUint64(footer[0:], idxOff)
	binary.LittleEndian.PutUint64(footer[8:], bloomOff)
	binary.LittleEndian.PutUint64(footer[16:], uint64(len(entries)))
	binary.LittleEndian.PutUint32(footer[24:], bl.k)
	c := crc32.NewIEEE()
	c.Write(index)
	c.Write(bl.bits)
	binary.LittleEndian.PutUint32(footer[28:], c.Sum32())
	binary.LittleEndian.PutUint64(footer[32:], sstMagic)
	for _, part := range [][]byte{data, index, bl.bits, footer} {
		if _, err := f.Write(part); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

type indexEnt struct {
	key string
	off int64
}

type sstable struct {
	id      uint64
	path    string
	f       *os.File
	idx     []indexEnt
	bloom   *bloom
	dataEnd int64
	count   uint64
}

func openSSTable(id uint64, path string) (*sstable, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if st.Size() < footerSize {
		f.Close()
		return nil, fmt.Errorf("basalt: %s too small", path)
	}
	foot := make([]byte, footerSize)
	if _, err := f.ReadAt(foot, st.Size()-footerSize); err != nil {
		f.Close()
		return nil, err
	}
	if binary.LittleEndian.Uint64(foot[32:]) != sstMagic {
		f.Close()
		return nil, fmt.Errorf("basalt: %s bad magic", path)
	}
	idxOff := int64(binary.LittleEndian.Uint64(foot[0:]))
	bloomOff := int64(binary.LittleEndian.Uint64(foot[8:]))
	if idxOff < 0 || bloomOff < idxOff || bloomOff > st.Size()-footerSize {
		f.Close()
		return nil, fmt.Errorf("basalt: %s bad footer offsets", path)
	}
	meta := make([]byte, st.Size()-footerSize-idxOff)
	if _, err := f.ReadAt(meta, idxOff); err != nil {
		f.Close()
		return nil, err
	}
	if crc32.ChecksumIEEE(meta) != binary.LittleEndian.Uint32(foot[28:]) {
		f.Close()
		return nil, fmt.Errorf("basalt: %s index checksum mismatch", path)
	}
	t := &sstable{id: id, path: path, f: f, dataEnd: idxOff, count: binary.LittleEndian.Uint64(foot[16:])}
	bad := func() (*sstable, error) {
		f.Close()
		return nil, fmt.Errorf("basalt: %s malformed index", path)
	}
	ip := meta[:bloomOff-idxOff]
	n, k := binary.Uvarint(ip)
	if k <= 0 {
		return bad()
	}
	ip = ip[k:]
	for i := uint64(0); i < n; i++ {
		kl, k := binary.Uvarint(ip)
		if k <= 0 || uint64(len(ip)-k) < kl {
			return bad()
		}
		key := string(ip[k : k+int(kl)])
		ip = ip[k+int(kl):]
		off, k := binary.Uvarint(ip)
		if k <= 0 || int64(off) > idxOff {
			return bad()
		}
		ip = ip[k:]
		t.idx = append(t.idx, indexEnt{key, int64(off)})
	}
	if len(meta[bloomOff-idxOff:]) == 0 {
		return bad()
	}
	t.bloom = &bloom{bits: meta[bloomOff-idxOff:], k: binary.LittleEndian.Uint32(foot[24:])}
	return t, nil
}

func (t *sstable) close() { t.f.Close() }

// block returns the byte range [start,end) that may hold key.
func (t *sstable) block(key string) (int64, int64, bool) {
	i := sort.Search(len(t.idx), func(i int) bool { return t.idx[i].key > key })
	if i == 0 {
		return 0, 0, false
	}
	end := t.dataEnd
	if i < len(t.idx) {
		end = t.idx[i].off
	}
	return t.idx[i-1].off, end, true
}

func (t *sstable) get(key string) (entry, bool, error) {
	if !t.bloom.mayContain(key) {
		return entry{}, false, nil
	}
	s, e, ok := t.block(key)
	if !ok {
		return entry{}, false, nil
	}
	buf := make([]byte, e-s)
	if _, err := t.f.ReadAt(buf, s); err != nil {
		return entry{}, false, err
	}
	for len(buf) > 0 {
		en, n, err := parseEntry(buf)
		if err != nil {
			return entry{}, false, err
		}
		if en.key == key {
			return en, true, nil
		}
		if en.key > key {
			break
		}
		buf = buf[n:]
	}
	return entry{}, false, nil
}

// all returns every entry in [lo,hi) (hi=="" means unbounded).
func (t *sstable) scan(lo, hi string) ([]entry, error) {
	start := int64(0)
	if s, _, ok := t.block(lo); ok {
		start = s
	}
	buf := make([]byte, t.dataEnd-start)
	if _, err := t.f.ReadAt(buf, start); err != nil {
		return nil, err
	}
	var out []entry
	for len(buf) > 0 {
		en, n, err := parseEntry(buf)
		if err != nil {
			return nil, err
		}
		buf = buf[n:]
		if en.key < lo {
			continue
		}
		if hi != "" && en.key >= hi {
			break
		}
		out = append(out, en)
	}
	return out, nil
}
