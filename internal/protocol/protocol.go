package protocol

import (
	"encoding/binary"
	"io"
)

// HeaderSize matches the GSE IPC frame header: 4B type + 8B padding + 4B bodyLen + 8B padding.
const HeaderSize = 24

// Subset of GSE message types observed on the agent<->collector IPC link.
const (
	MsgTypeAgentRegister   uint32 = 0
	MsgTypeAgentUnregister uint32 = 1
	MsgTypeAgentHeartbeat  uint32 = 2
	MsgTypeAgentMetric     uint32 = 3
	MsgTypeAgentEvent      uint32 = 4
	MsgTypeAgentLog        uint32 = 5
	MsgTypeGetAgentInfo uint32 = 10
)

type Header struct {
	MsgType uint32
	BodyLen uint32
}

func ParseHeader(r io.Reader) (Header, []byte, error) {
	buf := make([]byte, HeaderSize)
	if _, err := io.ReadFull(r, buf); err != nil {
		return Header{}, nil, err
	}
	h := Header{
		MsgType: binary.BigEndian.Uint32(buf[0:4]),
		BodyLen: binary.BigEndian.Uint32(buf[12:16]),
	}
	if h.BodyLen == 0 {
		return h, nil, nil
	}
	body := make([]byte, h.BodyLen)
	if _, err := io.ReadFull(r, body); err != nil {
		return Header{}, nil, err
	}
	return h, body, nil
}
