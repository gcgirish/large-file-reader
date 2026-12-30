package main

import (
	"bufio"
	"log"
	"os"
	"sync/atomic"
)

var totalPayloadSize atomic.Int64

func process(fn string, nw int, cs int) int64 {
	fileReader, err := os.Open(fn)
	if err != nil {
		log.Fatal("error readining file ", err)
	}
	scanner := bufio.NewScanner(fileReader)

	chunkChannels := make([]chan chunk, nw)
	for i := range nw {
		chunkChannels[i] = make(chan chunk)
	}
	defer func() {
		for _, ch := range chunkChannels {
			close(ch)
		}
	}()

	// reader

	for i := range nw {
		go func(i int) {
			for {
				chunk, ok := <-chunkChannels[i]
				if !ok {
					log.Printf("channel closed for index: %v", i)
					break
				}
				if len(chunk.payloads) > 0 {
					totalPayloadSize.Add(int64(len(chunk.payloads)))
				}
				for _, p := range chunk.payloads {
					releasePayload(p)
				}
				releaseChunk(&chunk)
			}
		}(i)
	}

	// sender
	chanCnt := 0
	for scanner.Scan() {
		chunk := getChunk()
		for len(chunk.payloads) < cs {
			payload := getPayload()
			payload.data = append(payload.data, scanner.Bytes()...)
		}
		chunkChannels[chanCnt] <- *chunk
		chanCnt++
		if chanCnt == nw {
			chanCnt = 0
		}
	}
	if scanner.Err() != nil {
		log.Fatal("error reading scanner ", err)
	}

	return totalPayloadSize.Load()
}
