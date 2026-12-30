// Package snowfall provides a full implementation of the Snowfall Transport Protocol (UDP-based)
package snowfall

import (
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nktauserum/spruce-go"
)

type Transport struct {
	conn net.PacketConn
	pool *spruce.Pool[Packet]

	acceptQueue      chan uint32
	connectionTable  map[uint32]*Connection // consider add an alias like "buffer_index_t" or something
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
		pool:            spruce.CreatePool[Packet](),
		acceptQueue:     make(chan uint32, 1024),
		connectionTable: make(map[uint32]*Connection),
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

		log.Printf("Packet %#v, idx %v\n", buf.Payload[:buf.Size], idx)

		if buf.Size < HeaderSize {
			log.Printf("error size: %v\n", buf.Size)
			t.pool.Release(idx)
			continue
		}

		header := Header(buf.Payload[:])

		t.mtx.RLock()
		conn, exists := t.connectionTable[header.TransmitID()]
		t.mtx.RUnlock()

		if !exists {
			if header.Type() == Handshake {
				t.acceptQueue <- idx
				log.Printf("New accept request from %v\n", buf.Address)
				continue
			}

			log.Printf("Packet from an unknown connection: %v\n", buf.Address)
			t.pool.Release(idx)
			continue
		}

		log.Printf("Packet from connection rx#%v tx#%v: %v %v\n", header.ReceiveID(), header.TransmitID(), buf.Address, buf.Payload[:buf.Size])

		if header.Type() == Close { // TODO: after an authentication, ofc
			time.Sleep(time.Millisecond * 5) // TODO: move to external goroutine or something
			close(conn.incoming)
			close(conn.outgoing)

			t.mtx.Lock()
			delete(t.connectionTable, header.TransmitID())
			t.mtx.Unlock()

			t.pool.Release(idx)
			log.Printf("Connection #rx%v #tx%v closed\n", header.ReceiveID(), header.TransmitID())

			continue
		}

		conn.incoming <- idx
	}
}

func (t *Transport) Accept() (*Connection, error) {
	select {
	case idx := <-t.acceptQueue:
		defer t.pool.Release(idx)

		log.Printf("Accept: idx %v\n", idx)
		ch := make(chan uint32, 1024)
		connectionID := t.nextConnectionID.Add(1)

		buf := t.pool.Get(idx)
		requestHeader := Header(buf.Payload[:])

		conn := &Connection{
			incoming:   ch,
			outgoing:   make(chan uint32, 1024),
			receiveID:  connectionID,
			transmitID: requestHeader.ReceiveID(),
			pool:       spruce.CreatePool[Packet](),
			sharedPool: t.pool,
			lastPacket: time.NewTimer(keepAliveInterval),
		}

		addr := buf.Address
		conn.remoteAddr.Store(&addr)

		t.mtx.Lock()
		t.connectionTable[connectionID] = conn
		t.mtx.Unlock()

		go conn.transmit(t.conn)

		responseIdx := conn.pool.Acquire(requestHeader.TransmitID())
		responseBuf := conn.pool.Get(responseIdx)

		responseHeader := Header(responseBuf.Payload[:])

		responseHeader.SetReceiveID(connectionID)
		responseHeader.SetTransmitID(requestHeader.ReceiveID())
		responseHeader.SetType(Handshake)

		responseBuf.Size = HeaderSize
		responseBuf.Address = addr

		conn.outgoing <- responseIdx

		log.Printf("Accept: response (idx %v) to conn %v\n", responseIdx, connectionID)

		return conn, nil
	}
}

func (t *Transport) Dial(addr string) (*Connection, error) {
	clientAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}

	ch := make(chan uint32, 1024)
	connID := t.nextConnectionID.Add(1)

	conn := &Connection{
		incoming:   ch,
		outgoing:   make(chan uint32, 1024),
		pool:       spruce.CreatePool[Packet](),
		receiveID:  connID,
		sharedPool: t.pool,
		lastPacket: time.NewTimer(keepAliveInterval),
	}

	var naddr net.Addr = clientAddr
	conn.remoteAddr.Store(&naddr)

	t.mtx.Lock()
	t.connectionTable[connID] = conn
	t.mtx.Unlock()

	idx := conn.pool.Acquire(connID)
	buf := conn.pool.Get(idx)

	handshake := Header(buf.Payload[:])
	handshake.SetReceiveID(connID)
	handshake.SetType(Handshake)

	buf.Size = HeaderSize
	buf.Address = naddr

	go conn.transmit(t.conn)

	conn.outgoing <- idx

	timer := time.NewTimer(time.Second * 3)

loop:
	for {
		select {
		case respIdx := <-conn.incoming:
			defer t.pool.Release(respIdx)

			respBuf := t.pool.Get(respIdx)
			hdr := Header(respBuf.Payload[:])
			tp := hdr.Type()
			id := hdr.ReceiveID()

			if tp == Handshake {
				log.Printf("Got handshake response! ID: %v\n", id)
				conn.transmitID = id
				break loop
			}
			continue
		case <-timer.C:
		}

		return nil, ErrHandshakeTimeout
	}

	return conn, nil
}
