package wal

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
)

// Records are hash-chained. A record line written by this version is
//
//	<crc32c, 8 hex digits>:<SHA-256 of the previous record's line, 64 hex digits> <payload>\n
//
// where the CRC-32C covers everything between the colon and the newline.
// The hash covers the previous record's whole line, newline included, and so
// its own link to the record before it: changing any record, even with a
// recomputed checksum, breaks the link the next record carries. The first
// record of a log links to 32 zero bytes. Seals are not records and are not
// chained.
//
// Logs written before the chain hold unchained lines (`<crc32c> <payload>`,
// see Encode). They still read back, and the first chained record after them
// links to the last of them; once a log holds a chained record, an unchained
// one after it is damage. A torn write cannot produce a line whose checksum
// is right and whose link is wrong, so a broken link is damage even on the
// last line.
//
// Nothing comes after the newest record, so only something kept elsewhere
// can vouch for it: a snapshot taken at that record stores its hash, and
// Head and Inspect report it so an operator can keep it out of band.

// HashSize is the length of a record hash.
const HashSize = sha256.Size

// Hash is the SHA-256 of one record line, newline included.
type Hash [HashSize]byte

// String returns the hash as 64 lower-case hex digits.
func (h Hash) String() string { return hex.EncodeToString(h[:]) }

// LineHash returns the hash of a record line, newline included, which is
// what the next record links to.
func LineHash(line []byte) Hash { return sha256.Sum256(line) }

// EncodeChained frames one payload as a chained log line linked to prev,
// the hash of the line before it (zero for a log's first record).
func EncodeChained(dst []byte, prev Hash, payload []byte) []byte {
	start := len(dst)
	dst = append(dst, "00000000:"...)
	body := len(dst)
	dst = hex.AppendEncode(dst, prev[:])
	dst = append(dst, ' ')
	dst = append(dst, payload...)
	c := crc32.Checksum(dst[body:], crcTable)
	appendHex32(dst[start:start], c)
	return append(dst, '\n')
}

// chain follows the links while a log is read in order.
type chain struct {
	known   bool // head is the hash of the record before the next one
	head    Hash
	chained uint64 // index of the first chained record met, or 0
}

// startChain is the chain state before the record with index first: a log
// that starts at record 1 links to zero, and one that starts later (its
// older segments dropped) has a first link nothing in the log can check.
func startChain(first uint64) chain {
	return chain{known: first == 1}
}

// errChain marks a broken link, which no torn write can explain.
var errChain = errors.New("hash chain broken")

// follow checks one intact record line (newline included) against the
// chain and moves the chain past it. It returns the record's hash.
func (c *chain) follow(index uint64, line []byte, prev Hash, chained bool) (Hash, error) {
	switch {
	case chained && c.known && prev != c.head:
		return Hash{}, fmt.Errorf("%w: record %d links to %s, but the record before it hashes to %s", errChain, index, prev, c.head)
	case !chained && c.chained != 0:
		return Hash{}, fmt.Errorf("%w: record %d is not chained but record %d already was", errChain, index, c.chained)
	}
	if chained && c.chained == 0 {
		c.chained = index
	}
	h := LineHash(line)
	c.head, c.known = h, true
	return h, nil
}

// decode checks one line (without its newline) and returns its payload and,
// for a chained line, the hash it links to.
func decode(line []byte) (payload []byte, prev Hash, chained bool, err error) {
	if len(line) < 9 || (line[8] != ' ' && line[8] != ':') {
		return nil, prev, false, errors.New("malformed record")
	}
	sum, ok := parseHex32(line[:8]) // lower-case hex only, so each record has one encoding
	if !ok {
		return nil, prev, false, errors.New("malformed checksum")
	}
	body := line[9:]
	payload = body
	if line[8] == ':' {
		if len(body) < 2*HashSize+1 || body[2*HashSize] != ' ' || !lowerHex(body[:2*HashSize]) {
			return nil, prev, false, errors.New("malformed chain link")
		}
		hex.Decode(prev[:], body[:2*HashSize])
		payload, chained = body[2*HashSize+1:], true
	}
	if crc32.Checksum(body, crcTable) != sum {
		return nil, prev, false, errors.New("checksum mismatch")
	}
	return payload, prev, chained, nil
}

func lowerHex(b []byte) bool {
	for _, c := range b {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
