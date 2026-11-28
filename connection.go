package snowfall

import (
	"log"
	"net"
	"sync/atomic"

	"github.com/nktauserum/spruce-go"
)

type Connection struct {
	receiveID, transmitID uint32
	incoming, outgoing    chan uint32
	remoteAddr            atomic.Pointer[net.Addr]

	pool *spruce.Pool[Packet]
}

func (c *Connection) transmit(conn net.PacketConn) {
	for idx := range c.outgoing {
		defer c.pool.Release(idx)
		buf := c.pool.Get(idx)

		conn.WriteTo(buf.Payload[:buf.Size], buf.Address)
		log.Printf("Sending to %v %v bytes", buf.Address, buf.Size)
	}
}

func (c *Connection) Receive(buffer []byte) ([]byte, bool) {
	idx, ok := <-c.incoming
	got := c.pool.Get(idx)

	if got.Size-HeaderSize > len(buffer) {
		return nil, false
	}

	copy(buffer, got.Payload[HeaderSize:got.Size]) // soon we'll have decryption, etc

	return buffer, ok
}

func (c *Connection) Send(data []byte) error {
	return c.sendPacket(data, Data)
}

func (c *Connection) Close() error {
	return c.sendPacket(nil, Close)
}

func (c *Connection) sendPacket(data []byte, t PacketType) error {
	idx := c.pool.Acquire(0) // TODO: consider just nil-checking here
	buf := c.pool.Get(idx)

	hdr := Header(buf.Payload[:])
	hdr.SetReceiveID(c.receiveID)
	hdr.SetTransmitID(c.transmitID)
	hdr.SetType(t)

	if data != nil {
		if len(data) > MaxPacketSize-HeaderSize {
			return ErrDataTooLarge
		}

		copy(buf.Payload[HeaderSize:], data)
	}

	buf.Address = *c.remoteAddr.Load()
	buf.Size = HeaderSize + len(data)

	c.outgoing <- idx
	return nil
}
