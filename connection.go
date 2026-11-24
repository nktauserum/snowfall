package snowfall

import (
	"log"
	"net"
	"sync/atomic"

	"github.com/nktauserum/snowfall/models"
)

type Connection struct {
	receiveID, transmitID uint32
	incoming, outgoing    chan uint32
	remoteAddr            atomic.Pointer[net.Addr]

	pool *models.Pool[Packet]
}

func (c *Connection) transmit(conn net.PacketConn) {
	for idx := range c.outgoing {
		defer c.pool.Release(idx)
		buf := c.pool.Get(idx)

		conn.WriteTo(buf.Payload[:buf.Size], buf.Address)
		log.Printf("Sending to %v %v bytes", buf.Address, buf.Size)
	}
}

func (c *Connection) Receive() (uint32, bool) {
	idx, ok := <-c.incoming
	return idx, ok
}

func (c *Connection) Data(idx uint32) *Packet {
	return c.pool.Get(idx)
}

func (c *Connection) Send(data []byte) error {
	idx := c.pool.Acquire(uint32(data[0]))
	buf := c.pool.Get(idx)

	hdr := Header(buf.Payload[:])
	hdr.SetReceiveID(c.receiveID)
	hdr.SetTransmitID(c.transmitID)
	hdr.SetType(Data)

	if len(data) > MaxPacketSize-HeaderSize {
		return ErrDataTooLarge
	}

	copy(buf.Payload[HeaderSize:], data)

	buf.Address = *c.remoteAddr.Load()
	buf.Size = HeaderSize + len(data)

	c.outgoing <- idx

	return nil
}
