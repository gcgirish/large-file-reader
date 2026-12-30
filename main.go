package main

import (
	"flag"
	"fmt"
	"log"
)

func main() {
	fileName := flag.String("f", "dummy_1000000_rows.csv", "name of the file to read")
	numOfWorker := flag.Int("n", 5, "numer of workers")
	chunkSize := flag.Int("c", 5000, "number of lines to process at a time")

	flag.Parse()

	fmt.Printf("input args: file name -> %v, numer of workers -> %v, chunk size -> %v\n", *fileName, *numOfWorker, *chunkSize)

	log.Printf("read total payload: %v", process(*fileName, *numOfWorker, *chunkSize))
}
