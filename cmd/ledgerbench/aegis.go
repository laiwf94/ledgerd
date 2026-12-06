package main

import "encoding/binary"

// TigerBeetle checksums every message header and body with AEGIS-128L used
// as a MAC with an all-zero key and nonce, keeping a 128-bit tag. The
// standard library has AES but no single AES round, which AEGIS is built
// from, so this file has a small table-driven AES round and the AEGIS-128L
// MAC on top of it. It is checked against TigerBeetle's own test vectors.

// aesBlock is a 16-byte AES state as four big-endian column words.
type aesBlock [4]uint32

var (
	aesSbox [256]byte
	aesTe   [4][256]uint32
	// aegisZero is the AEGIS-128L state after initialization with a zero
	// key and nonce, which every checksum starts from.
	aegisZero [8]aesBlock
)

func init() {
	// The S-box: the multiplicative inverse in GF(2^8) followed by the
	// affine map, walking p over the generator 3 and q over its inverse.
	p, q := byte(1), byte(1)
	for {
		hi := p & 0x80
		p ^= p << 1
		if hi != 0 {
			p ^= 0x1b
		}
		q ^= q << 1
		q ^= q << 2
		q ^= q << 4
		if q&0x80 != 0 {
			q ^= 0x09
		}
		aesSbox[p] = q ^ rotl8(q, 1) ^ rotl8(q, 2) ^ rotl8(q, 3) ^ rotl8(q, 4) ^ 0x63
		if p == 1 {
			break
		}
	}
	aesSbox[0] = 0x63
	for x := range 256 {
		s := aesSbox[x]
		s2 := xtime(s)
		w := uint32(s2)<<24 | uint32(s)<<16 | uint32(s)<<8 | uint32(s2^s)
		for i := range 4 {
			aesTe[i][x] = w>>(8*i) | w<<(32-8*i)
		}
	}
	c1 := blockFromBytes([]byte{0xdb, 0x3d, 0x18, 0x55, 0x6d, 0xc2, 0x2f, 0xf1, 0x20, 0x11, 0x31, 0x42, 0x73, 0xb5, 0x28, 0xdd})
	c2 := blockFromBytes([]byte{0x00, 0x01, 0x01, 0x02, 0x03, 0x05, 0x08, 0x0d, 0x15, 0x22, 0x37, 0x59, 0x90, 0xe9, 0x79, 0x62})
	// With key and nonce zero, key^nonce, key^c1 and key^c2 are 0, c1, c2.
	aegisZero = [8]aesBlock{{}, c1, c2, c1, {}, c2, c1, c2}
	for range 10 {
		aegisUpdate(&aegisZero, aesBlock{}, aesBlock{})
	}
}

func rotl8(b byte, n uint) byte { return b<<n | b>>(8-n) }

// xtime multiplies by x (2) in GF(2^8).
func xtime(b byte) byte {
	if b&0x80 != 0 {
		return b<<1 ^ 0x1b
	}
	return b << 1
}

func blockFromBytes(b []byte) aesBlock {
	_ = b[15]
	return aesBlock{
		binary.BigEndian.Uint32(b[0:]), binary.BigEndian.Uint32(b[4:]),
		binary.BigEndian.Uint32(b[8:]), binary.BigEndian.Uint32(b[12:]),
	}
}

// aesRound is one AES encryption round (SubBytes, ShiftRows, MixColumns,
// then the round key), as the AESENC instruction does it.
func aesRound(s, k aesBlock) aesBlock {
	return aesBlock{
		aesTe[0][s[0]>>24] ^ aesTe[1][byte(s[1]>>16)] ^ aesTe[2][byte(s[2]>>8)] ^ aesTe[3][byte(s[3])] ^ k[0],
		aesTe[0][s[1]>>24] ^ aesTe[1][byte(s[2]>>16)] ^ aesTe[2][byte(s[3]>>8)] ^ aesTe[3][byte(s[0])] ^ k[1],
		aesTe[0][s[2]>>24] ^ aesTe[1][byte(s[3]>>16)] ^ aesTe[2][byte(s[0]>>8)] ^ aesTe[3][byte(s[1])] ^ k[2],
		aesTe[0][s[3]>>24] ^ aesTe[1][byte(s[0]>>16)] ^ aesTe[2][byte(s[1]>>8)] ^ aesTe[3][byte(s[2])] ^ k[3],
	}
}

func xorBlock(a, b aesBlock) aesBlock {
	return aesBlock{a[0] ^ b[0], a[1] ^ b[1], a[2] ^ b[2], a[3] ^ b[3]}
}

// aegisUpdate is AEGIS-128L's state update with two message blocks.
func aegisUpdate(s *[8]aesBlock, d1, d2 aesBlock) {
	tmp := s[7]
	for i := 7; i > 0; i-- {
		s[i] = aesRound(s[i-1], s[i])
	}
	s[0] = xorBlock(aesRound(tmp, s[0]), d1)
	s[4] = xorBlock(s[4], d2)
}

// tbChecksum is TigerBeetle's checksum of b: the 128-bit AEGIS-128L MAC
// with a zero key, b absorbed as associated data, as little-endian bytes.
func tbChecksum(b []byte) [16]byte {
	s := aegisZero
	n := len(b)
	for len(b) >= 32 {
		aegisUpdate(&s, blockFromBytes(b[0:16]), blockFromBytes(b[16:32]))
		b = b[32:]
	}
	if len(b) > 0 {
		var pad [32]byte
		copy(pad[:], b)
		aegisUpdate(&s, blockFromBytes(pad[0:16]), blockFromBytes(pad[16:32]))
	}
	var sizes [16]byte
	binary.LittleEndian.PutUint64(sizes[0:], uint64(n)*8)
	tmp := xorBlock(blockFromBytes(sizes[:]), s[2])
	for range 7 {
		aegisUpdate(&s, tmp, tmp)
	}
	t := s[0]
	for i := 1; i < 7; i++ {
		t = xorBlock(t, s[i])
	}
	var out [16]byte
	for i, w := range t {
		binary.BigEndian.PutUint32(out[4*i:], w)
	}
	return out
}
