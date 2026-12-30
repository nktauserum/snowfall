package main

import (
	"log"
	"time"

	"github.com/nktauserum/snowfall"
)

func main() {
	t, err := snowfall.CreateTransport(":0")
	if err != nil {
		log.Fatalf("%v", err)
	}

	conn, err := t.Dial("localhost:8080")
	if err != nil {
		log.Fatalf("%v", err)
	}

	conn.Send([]byte{0xD, 0xE, 0xA, 0xD})
	time.Sleep(time.Millisecond * 100)
	conn.Close()
	time.Sleep(time.Millisecond * 100)
}
