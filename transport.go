// Package snowfall provides a full implementation of the Snowfall Transport Protocol (UDP-based)
package snowfall

import (
	"net"
	"sync"
	"sync/atomic"

	"github.com/nktauserum/snowfall/models"
)

type Transport struct {
	conn net.PacketConn
	pool *models.Pool[Packet]

	acceptQueue      chan uint32
	connectionTable  map[uint32]chan uint32 // consider add an alias like "buffer_index_t" or something
	nextConnectionID atomic.Uint32
	mtx              sync.RWMutex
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
			t.mtx.RLock()
			conn, exists := t.connectionTable[header.ID()]
			t.mtx.RUnlock()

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

func (t *Transport) Accept() (*Connection, error) {
	select {
	case idx := <-t.acceptQueue:
		ch := make(chan uint32)
		connectionID := t.nextConnectionID.Add(1)

		t.mtx.Lock()
		t.connectionTable[connectionID] = ch
		t.mtx.Unlock()

		buf := t.pool.Get(idx)

		conn := &Connection{
			incoming: ch,
			queue: models.CreateQueue[uint32](),
		}

		addr := buf.Address
		conn.remoteAddr.Store(&addr)

		requestHeader := Header(buf.Payload[:])

		responseIdx := t.pool.Acquire(requestHeader.ID())
		responseBuf := t.pool.Get(responseIdx)

		responseHeader := Header(responseBuf.Payload[:])

		responseHeader.SetID(requestHeader.ID())
		responseHeader.SetType(Handshake)

		t.conn.WriteTo(responseBuf.Payload[:HeaderSize], buf.Address)

		t.pool.Release(responseIdx)
		t.pool.Release(idx)

		return conn, nil
	}
}
