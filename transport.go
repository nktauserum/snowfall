// Package snowfall provides a full implementation of the Snowfall Transport Protocol (UDP-based)
package snowfall

import (
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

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
		acceptQueue:     make(chan uint32, 1024),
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

		if buf.Size < HeaderSize {
			//log
			t.pool.Release(idx)
			continue
		}

		header := Header(buf.Payload[:])

		log.Printf("Packet %#v, idx %v\n", buf.Payload[:buf.Size], idx)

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

		log.Printf("Packet from connection #%v: %v\n", header.TransmitID(), buf.Address)

		conn <- idx
	}
}

func (t *Transport) Accept() (*Connection, error) {
	select {
	case idx := <-t.acceptQueue:
		defer t.pool.Release(idx)

		log.Printf("Accept: idx %v\n", idx)
		ch := make(chan uint32, 1024)
		connectionID := t.nextConnectionID.Add(1)

		t.mtx.Lock()
		t.connectionTable[connectionID] = ch
		t.mtx.Unlock()

		buf := t.pool.Get(idx)
		requestHeader := Header(buf.Payload[:])

		conn := &Connection{
			incoming:   ch,
			queue:      models.CreateQueue[uint32](),
			receiveID:  connectionID,
			transmitID: requestHeader.ReceiveID(),
		}

		addr := buf.Address
		conn.remoteAddr.Store(&addr)

		responseIdx := t.pool.Acquire(requestHeader.TransmitID())
		responseBuf := t.pool.Get(responseIdx)
		defer t.pool.Release(responseIdx)

		responseHeader := Header(responseBuf.Payload[:])

		responseHeader.SetReceiveID(connectionID)
		responseHeader.SetTransmitID(requestHeader.ReceiveID())
		responseHeader.SetType(Handshake)

		t.conn.WriteTo(responseBuf.Payload[:HeaderSize], buf.Address)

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
		incoming:  ch,
		queue:     models.CreateQueue[uint32](),
		receiveID: connID,
	}

	var naddr net.Addr = clientAddr
	conn.remoteAddr.Store(&naddr)

	t.mtx.Lock()
	t.connectionTable[connID] = ch
	t.mtx.Unlock()

	idx := t.pool.Acquire(connID)
	buf := t.pool.Get(idx)

	handshake := Header(buf.Payload[:])
	handshake.SetReceiveID(connID)
	handshake.SetType(Handshake)

	_, err = t.conn.WriteTo(buf.Payload[:HeaderSize], clientAddr)
	if err != nil {
		return nil, err
	}

	timer := time.NewTimer(time.Second*3)

loop:
	for {
		select {
		case respIdx := <-conn.incoming:
			respBuf := t.pool.Get(respIdx)
			hdr := Header(respBuf.Payload[:])
			tp := hdr.Type()
			id := hdr.ReceiveID()

			t.pool.Release(respIdx)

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

func (t *Transport) Send(conn *Connection, data []byte) {
	idx := t.pool.Acquire(uint32(data[0]))
	buf := t.pool.Get(idx)

	hdr := Header(buf.Payload[:])
	hdr.SetReceiveID(conn.receiveID)
	hdr.SetTransmitID(conn.transmitID)
	hdr.SetType(Data)

	copy(buf.Payload[HeaderSize:], data)

	addr := *conn.remoteAddr.Load()
	t.conn.WriteTo(buf.Payload[:HeaderSize+len(data)], addr)

	log.Printf("Sending to %v %v bytes", addr, HeaderSize+len(data))
	t.pool.Release(idx)
}
