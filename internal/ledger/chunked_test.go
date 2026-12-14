package ledger

import (
	"sync"
	"testing"
)

func TestChunkedPush(t *testing.T) {
	var c chunked[int]
	n := 3*chunkLen + 17
	for i := range n {
		c.push(i)
		if c.len() != i+1 {
			t.Fatalf("len %d after %d pushes", c.len(), i+1)
		}
	}
	for i := range n {
		if *c.at(i) != i {
			t.Fatalf("at(%d) = %d", i, *c.at(i))
		}
	}
	for k, ch := range c.dir[1:] {
		if len(ch) != chunkLen {
			t.Fatalf("chunk %d holds %d", k+1, len(ch))
		}
	}
}

// TestChunkedResize covers the loader's path: every slot made at once,
// filled out of order, then pushed on from.
func TestChunkedResize(t *testing.T) {
	for _, n := range []int{0, 1, 5, chunkLen - 1, chunkLen, chunkLen + 1, 2*chunkLen + 3} {
		var c chunked[int]
		c.resize(n)
		if c.len() != n {
			t.Fatalf("n=%d: len %d", n, c.len())
		}
		for i := n - 1; i >= 0; i-- {
			*c.at(i) = i
		}
		for i := n; i < n+chunkLen+2; i++ {
			c.push(i)
		}
		for i := range c.len() {
			if *c.at(i) != i {
				t.Fatalf("n=%d: at(%d) = %d", n, i, *c.at(i))
			}
		}
	}
}

// TestChunkedPrefix checks that a prefix keeps reading what it had while
// the original grows, the first chunk included, as journals taken under
// the read lock and read without it rely on. Under -race it also checks
// that the writer never writes what a prefix reads.
func TestChunkedPrefix(t *testing.T) {
	var c chunked[int]
	var wg sync.WaitGroup
	for i := range 2*chunkLen + 5 {
		if i&(i-1) == 0 || i%1000 == 0 {
			p := c.prefix()
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := range p.len() {
					if *p.at(j) != j {
						t.Errorf("a prefix of %d reads %d at %d", p.len(), *p.at(j), j)
						return
					}
				}
			}()
		}
		c.push(i)
	}
	wg.Wait()
}
