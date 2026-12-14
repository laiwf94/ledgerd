package ledger

// A large ledger's journal is billions of bytes, and a slice that big is
// copied whole each time append outgrows it: at 50 million entries the
// journal's slots alone are 3.2 GB, so growing them needs another 4 GB
// for a moment, and the collector its headroom on top. chunked stores an
// append-only sequence in fixed-size chunks instead, so growing it never
// copies more than one small chunk and never allocates more than one
// chunk at a time, whatever its length.
//
// A chunked value is also a consistent prefix of the one it was copied
// from, like a slice re-sliced to its length, so readers may keep a copy
// taken under the read lock and read it without the lock while the writer
// appends:
//
//   - an element is written once, past every copy's length, and never
//     again (set, for slots made by resize, is for the loader, before the
//     state is published);
//   - a chunk, once in the directory, is never changed in length or
//     replaced in place: every chunk is held at its full length, and a
//     small first chunk that has to grow is copied into a new directory;
//   - appending a chunk writes the directory only past every copy's
//     length.

const (
	chunkShift = 13 // elements per chunk, as a power of two: 8,192 jentry slots are 512 KiB
	chunkLen   = 1 << chunkShift
	chunkMask  = chunkLen - 1
	chunkFirst = 1 // the first chunk starts this small and doubles, so a short sequence stays small
)

// chunked is an append-only sequence of T. The zero value is empty and
// ready to use. It is not safe for concurrent writes.
type chunked[T any] struct {
	dir [][]T // every chunk is at its full length; all but the first hold chunkLen elements
	n   int
}

// len returns the number of elements.
func (c *chunked[T]) len() int { return c.n }

// at returns element i, which must be below len.
func (c *chunked[T]) at(i int) *T { return &c.dir[i>>chunkShift][i&chunkMask] }

// push appends v.
func (c *chunked[T]) push(v T) {
	k, o := c.n>>chunkShift, c.n&chunkMask
	switch {
	case k == len(c.dir):
		size := chunkLen
		if k == 0 {
			size = chunkFirst
		}
		c.dir = append(c.dir, make([]T, size))
	case o == len(c.dir[k]):
		// Only the first chunk is ever short; it doubles, into a new
		// directory, so copies keep the old one whole.
		grown := make([]T, min(2*len(c.dir[k]), chunkLen))
		copy(grown, c.dir[k])
		dir := make([][]T, len(c.dir), cap(c.dir))
		copy(dir, c.dir)
		dir[k] = grown
		c.dir = dir
	}
	c.dir[k][o] = v
	c.n++
}

// resize makes n zero elements in a sequence that is empty, allocating
// every chunk at once, for a loader that knows the count and fills the
// elements in any order with at.
func (c *chunked[T]) resize(n int) {
	if c.n != 0 {
		panic("ledger: resize of a non-empty chunked sequence")
	}
	if n == 0 {
		return
	}
	c.dir = make([][]T, 0, (n+chunkMask)>>chunkShift)
	for left := n; left > 0; left -= chunkLen {
		size := chunkLen
		if len(c.dir) == 0 && n < chunkLen {
			size = max(n, chunkFirst) // a small ledger's only chunk is short, and grows as push needs
		}
		c.dir = append(c.dir, make([]T, size))
	}
	c.n = n
}

// prefix returns a copy holding the first len elements, which stays the
// same while the original grows.
func (c *chunked[T]) prefix() chunked[T] {
	return chunked[T]{dir: c.dir[:len(c.dir):len(c.dir)], n: c.n}
}
