package main

import (
	"log"

	"github.com/nktauserum/snowfall"
)

func main() {
	t, err := snowfall.CreateTransport(":8080")
	if err != nil {
		log.Fatalf("%v", err)
	}

	for {
		conn, err := t.Accept()
		if err != nil {
			log.Fatalf("%v", err)
		}

		log.Println("Accepted")

		idx, ok := conn.Receive()
		if !ok {
			break
		}

		log.Printf("Got idx %v", idx)
	}
}
