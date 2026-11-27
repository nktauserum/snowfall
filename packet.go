package snowfall

import (
	"encoding/binary"
	"net"
)

type Packet struct {
	Size    int
	Address net.Addr
	Payload [1500]byte
}

/*
Snowfall packet structure:
1. Packet Type:	what kind of packet it is?
2. Receive ID: unique identificator of the connection
3. Transmit ID: another one
4. Packet Index: continuous number represents the number of the packet in the connection stream
*/

const HeaderSize = 1 + 4 + 4 + 8
const MaxPacketSize = 1500 - HeaderSize

type Header []byte // must be equal or less HeaderSize, else panic

type PacketType uint8

const (
	Data PacketType = iota
	Handshake
	Ping
	Close
)

func (p Header) Type() PacketType {
	return PacketType(p[0])
}

func (p Header) ReceiveID() uint32 {
	return binary.BigEndian.Uint32(p[1:])
}

func (p Header) TransmitID() uint32 {
	return binary.BigEndian.Uint32(p[5:])
}

func (p Header) Index() uint64 {
	return binary.BigEndian.Uint64(p[9:])
}

func (p Header) SetType(t PacketType) {
	p[0] = uint8(t)
}

func (p Header) SetReceiveID(id uint32) {
	binary.BigEndian.PutUint32(p[1:], id)
}

func (p Header) SetTransmitID(id uint32) {
	binary.BigEndian.PutUint32(p[5:], id)
}

func (p Header) SetIndex(idx uint64) {
	binary.BigEndian.PutUint64(p[5:], idx)
}
