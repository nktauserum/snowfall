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
	filter Filter
	counter atomic.Uint64

	incoming, outgoing, processed chan uint32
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

func (c *Connection) receive() {
	c.wg.Add(1)

	for {
		select {
		case idx, ok := <-c.incoming:
			if !ok {
				c.wg.Done()
				return
			}

			buf := c.sharedPool.Get(idx)
			header := Header(buf.Payload[:])

			if !c.filter.ValidateCounter(header.Index(), ^uint64(0)) {
				c.sharedPool.Release(idx)
				continue
			}

			switch header.Type() {
			case Close: // TODO: after an authentication, ofc
				time.Sleep(time.Millisecond * 5) // TODO: move to external goroutine or something
				close(c.incoming)
				close(c.outgoing)

				// is it really necessary?
				// t.mtx.Lock()
				// delete(t.connectionTable, header.TransmitID())
				// t.mtx.Unlock()

				log.Printf("Connection #rx%v #tx%v closed\n", header.ReceiveID(), header.TransmitID())
				c.sharedPool.Release(idx)

			case Data:
				c.processed <- idx
			}
		}
	}
}

func (c *Connection) Receive(buffer []byte) ([]byte, bool) {
	idx, ok := <-c.processed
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

	close(c.incoming)
	close(c.outgoing)
	close(c.processed)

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
	hdr.SetIndex(c.counter.Add(1))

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
