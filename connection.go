package snowfall

import (
	"net"
	"sync/atomic"

	"github.com/nktauserum/snowfall/models"
)

type Connection struct {
	receiveID, transmitID uint32
	incoming              chan uint32
	remoteAddr            atomic.Pointer[net.Addr]

	queue *models.Queue[uint32]
	pool  *models.Pool[Packet]
}

func (c *Connection) Receive() (uint32, bool) {
	idx, ok := <-c.incoming
	return idx, ok
}

func (c *Connection) Data(idx uint32) *Packet {
	return c.pool.Get(idx)
}
