package models

import (
	"sync"
	"testing"
)

func TestQueue(t *testing.T) {
	q := CreateQueue[uint64]()
	const iterations = 5_000_000

	var wg sync.WaitGroup
	wg.Go(func() {
		buf := make([]uint64, 16)
		for range iterations {
			_, err := q.Read(buf)
			if err != Q_OK {
				continue
			}
		}
	})

	for i := range iterations {
		if q.Write(uint64(i)) != Q_OK {
			continue
		}
	}

	wg.Wait()
}
