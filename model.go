package main

import "sync"

type payload struct {
	data []byte
}

type chunk struct {
	payloads []*payload
}

var chunkPool = sync.Pool{
	New: func() interface{} {
		return &chunk{
			payloads: make([]*payload, 0),
		}
	},
}

func getChunk() *chunk {
	return chunkPool.Get().(*chunk)
}

// releaseChunk returns c to the pool. The payloads stay in c's backing array
// so the next user of c can reuse them (and their data buffers) via
// nextPayload instead of allocating or pooling each line separately.
func releaseChunk(c *chunk) {
	c.payloads = c.payloads[:0]
	chunkPool.Put(c)
}

// nextPayload appends an empty payload to c and returns it, reusing a payload
// left in c's backing array by an earlier fill when there is one.
func (c *chunk) nextPayload() *payload {
	n := len(c.payloads)
	if n < cap(c.payloads) {
		c.payloads = c.payloads[:n+1]
		if p := c.payloads[n]; p != nil {
			p.data = p.data[:0]
			return p
		}
	} else {
		c.payloads = append(c.payloads, nil)
	}
	p := &payload{}
	c.payloads[n] = p
	return p
}
