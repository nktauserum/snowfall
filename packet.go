package snowfall

import "encoding/binary"

// type pool models.Pool[Packet]

/*
Snowfall packet structure:
1. Packet Type:	what kind of packet it is?
2. Connection ID: unique identificator of the connection
3. Packet Index: continuous number represents the number of the packet in the connection stream
*/

const HeaderSize = 1 + 4 + 8

type Header []byte // must be equal or less HeaderSize, else panic

func (p Header) Type() uint8 {
	return p[0]
}

func (p Header) ID() uint32 {
	return binary.BigEndian.Uint32(p[1:5])
}

func (p Header) Index() uint64 {
	return binary.BigEndian.Uint64(p[5:13])
}

