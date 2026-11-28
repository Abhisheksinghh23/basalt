package basalt

import "hash/fnv"

type bloom struct {
	bits []byte
	k    uint32
}

func newBloom(n int) *bloom {
	m := n * 10
	if m < 64 {
		m = 64
	}
	return &bloom{bits: make([]byte, (m+7)/8), k: 7}
}

func hash2(key string) (uint32, uint32) {
	h := fnv.New64a()
	h.Write([]byte(key))
	s := h.Sum64()
	return uint32(s), uint32(s>>32) | 1
}

func (b *bloom) add(key string) {
	h1, h2 := hash2(key)
	m := uint32(len(b.bits) * 8)
	for i := uint32(0); i < b.k; i++ {
		p := (h1 + i*h2) % m
		b.bits[p/8] |= 1 << (p % 8)
	}
}

func (b *bloom) mayContain(key string) bool {
	h1, h2 := hash2(key)
	m := uint32(len(b.bits) * 8)
	for i := uint32(0); i < b.k; i++ {
		p := (h1 + i*h2) % m
		if b.bits[p/8]&(1<<(p%8)) == 0 {
			return false
		}
	}
	return true
}
