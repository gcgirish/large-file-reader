package main

import (
	"bufio"
	"log"
	"os"
	"sync"
	"sync/atomic"
)

var totalPayloadSize atomic.Int64

func process(fn string, nw int, cs int) int64 {
	fileReader, err := os.Open(fn)
	if err != nil {
		log.Fatal("error readining file ", err)
	}
	defer fileReader.Close()
	scanner := bufio.NewScanner(fileReader)

	chunkChan := make(chan *chunk, nw)

	var wg sync.WaitGroup
	for i := range nw {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for ch := range chunkChan {
				totalPayloadSize.Add(int64(len(ch.payloads)))
				for _, pl := range ch.payloads {
					releasePayload(pl)
				}
				releaseChunk(ch)
			}
		}(i)
	}

	go func() {
		defer close(chunkChan)
		for {
			ch := getChunk()
			for len(ch.payloads) < cs && scanner.Scan() {
				pl := getPayload()
				pl.data = pl.data[:0]
				pl.data = append(pl.data[:0], scanner.Bytes()...)
				ch.payloads = append(ch.payloads, pl)
			}

			if len(ch.payloads) > 0 {
				chunkChan <- ch
			} else {
				releaseChunk(ch)
				break
			}
		}
	}()

	wg.Wait()

	if scanner.Err() != nil {
		log.Fatal("error reading scanner ", scanner.Err())
	}
	return totalPayloadSize.Load()
}
