package snowfall

import (
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nktauserum/spruce-go"
)

const keepAliveInterval = time.Second * 5

type Connection struct {
	receiveID, transmitID uint32
	remoteAddr            atomic.Pointer[net.Addr]
	lastPacket            *time.Timer

	incoming, outgoing chan uint32
	wg                 sync.WaitGroup

	pool, sharedPool *spruce.Pool[Packet]
}

func (c *Connection) transmit(conn net.PacketConn) {
	c.wg.Add(1)

	for {
		select {
		case <-c.lastPacket.C:
			c.Ping()
		case idx, ok := <-c.outgoing:
			if !ok {
				c.wg.Done()
				return
			}

			buf := c.pool.Get(idx)

			conn.WriteTo(buf.Payload[:buf.Size], buf.Address)
			log.Printf("Sending to %v %v bytes", buf.Address, buf.Size)
			c.pool.Release(idx)
		}
	}
}

func (c *Connection) Receive(buffer []byte) ([]byte, bool) {
	idx, ok := <-c.incoming
	if !ok {
		return nil, false
	}
	got := c.sharedPool.Get(idx)

	copy(buffer, got.Payload[HeaderSize:got.Size]) // soon we'll have decryption, etc
	c.sharedPool.Release(idx)

	return buffer[:got.Size-HeaderSize], ok
}

func (c *Connection) Send(data []byte) error {
	return c.sendPacket(data, Data)
}

func (c *Connection) Ping() error {
	return c.sendPacket(nil, Ping)
}

func (c *Connection) Close() error {
	err := c.sendPacket(nil, Close)
	if err != nil {
		return err
	}

	close(c.outgoing)
	c.wg.Wait()
	return nil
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
