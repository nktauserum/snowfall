// Package snowfall provides a full implementation of the Snowfall Transport Protocol (UDP-based)
package snowfall

import (
	"net"

	"github.com/nktauserum/snowfall/models"
)

type Transport struct {
	conn net.PacketConn
	pool *models.Pool[Packet]

	acceptQueue     chan uint32
	connectionTable map[uint32]chan uint32 // consider add an alias like "buffer_index_t" or something
}

func CreateTransport(addr string) (*Transport, error) {
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}

	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return nil, err
	}

	t := &Transport{
		conn:            conn,
		pool:            models.CreatePool[Packet](),
		acceptQueue:     make(chan uint32),
		connectionTable: make(map[uint32]chan uint32),
	}

	go t.listen()

	return t, nil
}

func (t *Transport) listen() {
	var hint uint32
	var err error

	for {
		idx := t.pool.Acquire(hint)
		buf := t.pool.Get(idx)
		hint += 1

		buf.Size, buf.Address, err = t.conn.ReadFrom(buf.Payload[:])
		if err != nil {
			//log
			t.pool.Release(idx)
			continue
		}

		if buf.Size <= HeaderSize {
			//log
			t.pool.Release(idx)
			continue
		}

		header := Header(buf.Payload[:])

		switch header.Type() {
		case Handshake:
			t.acceptQueue <- idx
		case Data:
			conn, exists := t.connectionTable[header.ID()]
			if !exists {
				// TODO: handle the connection loss. Maybe, idk.
				t.pool.Release(idx)
				continue
			}

			conn <- idx
		default:
			// log, maybe
			t.pool.Release(idx)
		}
	}
}
