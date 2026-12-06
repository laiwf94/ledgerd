package main

import (
	"crypto/aes"
	"encoding/hex"
	"testing"
)

// TigerBeetle's checksum test vectors (src/vsr/checksum.zig), written as
// the tag's bytes in order.
func TestChecksumVectors(t *testing.T) {
	for _, tc := range []struct {
		in   []byte
		want string
	}{
		{make([]byte, 16), "f72ad48dd05dd1656133101cd4be3a26"},
		{nil, "83cc600dc4e3e7e62d4055826174f149"},
	} {
		got := tbChecksum(tc.in)
		if hex.EncodeToString(got[:]) != tc.want {
			t.Fatalf("checksum of %d zero bytes = %x, want %s", len(tc.in), got, tc.want)
		}
	}
}

func TestChecksumDistinguishesInputs(t *testing.T) {
	// Every length across the 32-byte absorb boundary, zero filled, and
	// every single-bit change of 64 bytes, give distinct checksums, as
	// TigerBeetle's stability test asserts of its own.
	seen := map[[16]byte]string{}
	add := func(name string, b []byte) {
		c := tbChecksum(b)
		if prev, ok := seen[c]; ok {
			t.Fatalf("%s and %s share checksum %x", name, prev, c)
		}
		seen[c] = name
	}
	for n := range 128 {
		add("zeros", make([]byte, n))
	}
	for bit := range 64 * 8 {
		b := make([]byte, 64)
		b[bit/8] = 1 << (bit % 8)
		add("bit", b)
	}
}

func TestSbox(t *testing.T) {
	for in, want := range map[byte]byte{0x00: 0x63, 0x01: 0x7c, 0x53: 0xed, 0xff: 0x16, 0x10: 0xca} {
		if aesSbox[in] != want {
			t.Fatalf("sbox[%#x] = %#x, want %#x", in, aesSbox[in], want)
		}
	}
}

// TestAESRoundMatchesAES runs a whole AES-128 encryption out of the round
// function (with a software key schedule) and compares it with crypto/aes.
func TestAESRoundMatchesAES(t *testing.T) {
	key, _ := hex.DecodeString("000102030405060708090a0b0c0d0e0f")
	pt, _ := hex.DecodeString("00112233445566778899aabbccddeeff")
	// Key schedule.
	var w [44]uint32
	for i := range 4 {
		w[i] = uint32(key[4*i])<<24 | uint32(key[4*i+1])<<16 | uint32(key[4*i+2])<<8 | uint32(key[4*i+3])
	}
	rcon := byte(1)
	for i := 4; i < 44; i++ {
		x := w[i-1]
		if i%4 == 0 {
			x = x<<8 | x>>24
			x = uint32(aesSbox[x>>24])<<24 | uint32(aesSbox[byte(x>>16)])<<16 | uint32(aesSbox[byte(x>>8)])<<8 | uint32(aesSbox[byte(x)])
			x ^= uint32(rcon) << 24
			rcon = xtime(rcon)
		}
		w[i] = w[i-4] ^ x
	}
	rk := func(r int) aesBlock { return aesBlock{w[4*r], w[4*r+1], w[4*r+2], w[4*r+3]} }
	s := xorBlock(blockFromBytes(pt), rk(0))
	for r := 1; r < 10; r++ {
		s = aesRound(s, rk(r))
	}
	// The last round has no MixColumns.
	var b [16]byte
	for c := range 4 {
		for r := range 4 {
			b[4*c+r] = aesSbox[byte(s[(c+r)%4]>>(24-8*r))]
		}
	}
	last := blockFromBytes(b[:])
	last = xorBlock(last, rk(10))
	var got [16]byte
	for i, v := range last {
		got[4*i], got[4*i+1], got[4*i+2], got[4*i+3] = byte(v>>24), byte(v>>16), byte(v>>8), byte(v)
	}
	c, _ := aes.NewCipher(key)
	var want [16]byte
	c.Encrypt(want[:], pt)
	if got != want {
		t.Fatalf("AES from rounds %x, crypto/aes %x", got, want)
	}
	if hex.EncodeToString(want[:]) != "69c4e0d86a7b0430d8cdb78070b4c55a" {
		t.Fatalf("FIPS-197 vector %x", want)
	}
}

// BenchmarkChecksum is the cost of checksumming one create_transfers
// request (a 256-byte header and a 256-byte body), which the TigerBeetle
// adapter pays twice a request: once to send and once to check the reply.
func BenchmarkChecksum(b *testing.B) {
	header := make([]byte, 240)
	body := make([]byte, 256)
	b.SetBytes(int64(len(header) + len(body)))
	for b.Loop() {
		tbChecksum(body)
		tbChecksum(header)
	}
}
