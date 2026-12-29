package main

import "sync"

type payload struct {
	data []byte
}

type chunk struct {
	payloads []*payload
}

var payloadPool = sync.Pool{
	New: func() interface{} {
		return new(&payload{})
	},
}

var chunkPool = sync.Pool{
	New: func() interface{} {
		return &chunk{
			payloads: make([]*payload, 0),
		}
	},
}

func getPayload() *payload {
	return payloadPool.Get().(*payload)
}

func releasePayload(p *payload) {
	p.data = p.data[:0]
	payloadPool.Put(p)
}

func getChunk() *chunk {
	return chunkPool.Get().(*chunk)
}

func releaseChunk(c *chunk) {
	c.payloads = c.payloads[:0]
	chunkPool.Put(c)
}
