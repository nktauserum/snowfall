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

		go func() {
			buf := make([]byte, 1500)
			for {
				data, ok := conn.Receive(buf)
				if !ok {
					return
				}

				log.Printf("Got %#v", data)
			}
		}()
	}
}
