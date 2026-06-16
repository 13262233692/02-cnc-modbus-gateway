package modbus

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net"
	"sync"
	"time"
)

const (
	FuncCodeReadHoldingRegisters = 0x03
	FuncCodeReadInputRegisters   = 0x04
	MBAPHeaderLength             = 7
	DefaultTimeout               = 2 * time.Second
)

type MBAPHeader struct {
	TransactionID uint16
	ProtocolID    uint16
	Length        uint16
	UnitID        byte
}

type ADU struct {
	Header MBAPHeader
	PDU    []byte
}

type Client struct {
	conn    net.Conn
	host    string
	port    int
	mu      sync.Mutex
	timeout time.Duration
	txnID   uint16
}

func NewClient(host string, port int) *Client {
	return &Client{
		host:    host,
		port:    port,
		timeout: DefaultTimeout,
	}
}

func (c *Client) Connect() error {
	addr := net.JoinHostPort(c.host, fmt.Sprintf("%d", c.port))
	conn, err := net.DialTimeout("tcp", addr, c.timeout)
	if err != nil {
		return fmt.Errorf("connect modbus tcp failed: %w", err)
	}
	c.conn = conn
	return nil
}

func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

func (c *Client) IsConnected() bool {
	return c.conn != nil
}

func (c *Client) nextTxnID() uint16 {
	c.txnID++
	if c.txnID == 0 {
		c.txnID = 1
	}
	return c.txnID
}

func (c *Client) buildADU(slaveID byte, pdu []byte) []byte {
	txnID := c.nextTxnID()
	length := uint16(len(pdu) + 1)
	adu := make([]byte, MBAPHeaderLength+len(pdu))
	binary.BigEndian.PutUint16(adu[0:2], txnID)
	binary.BigEndian.PutUint16(adu[2:4], 0x0000)
	binary.BigEndian.PutUint16(adu[4:6], length)
	adu[6] = slaveID
	copy(adu[MBAPHeaderLength:], pdu)
	return adu
}

func (c *Client) parseADU(data []byte) (*ADU, error) {
	if len(data) < MBAPHeaderLength {
		return nil, errors.New("data too short for MBAP header")
	}
	adu := &ADU{
		Header: MBAPHeader{
			TransactionID: binary.BigEndian.Uint16(data[0:2]),
			ProtocolID:    binary.BigEndian.Uint16(data[2:4]),
			Length:        binary.BigEndian.Uint16(data[4:6]),
			UnitID:        data[6],
		},
	}
	pduLen := int(adu.Header.Length) - 1
	if len(data) < MBAPHeaderLength+pduLen {
		return nil, errors.New("data truncated in PDU")
	}
	adu.PDU = make([]byte, pduLen)
	copy(adu.PDU, data[MBAPHeaderLength:MBAPHeaderLength+pduLen])
	return adu, nil
}

func (c *Client) ReadHoldingRegisters(slaveID byte, address, quantity uint16) ([]uint16, error) {
	return c.readRegisters(slaveID, FuncCodeReadHoldingRegisters, address, quantity)
}

func (c *Client) ReadInputRegisters(slaveID byte, address, quantity uint16) ([]uint16, error) {
	return c.readRegisters(slaveID, FuncCodeReadInputRegisters, address, quantity)
}

func (c *Client) readRegisters(slaveID byte, funcCode, address, quantity uint16) ([]uint16, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn == nil {
		return nil, errors.New("not connected")
	}

	pdu := make([]byte, 5)
	pdu[0] = byte(funcCode)
	binary.BigEndian.PutUint16(pdu[1:3], address)
	binary.BigEndian.PutUint16(pdu[3:5], quantity)

	adu := c.buildADU(slaveID, pdu)
	if err := c.conn.SetDeadline(time.Now().Add(c.timeout)); err != nil {
		return nil, err
	}
	if _, err := c.conn.Write(adu); err != nil {
		return nil, fmt.Errorf("write adu failed: %w", err)
	}

	respHeader := make([]byte, MBAPHeaderLength)
	if _, err := c.conn.Read(respHeader); err != nil {
		return nil, fmt.Errorf("read response header failed: %w", err)
	}
	respADU, err := c.parseADU(respHeader)
	if err != nil {
		return nil, err
	}
	pduLen := int(respADU.Header.Length) - 1
	respPDU := make([]byte, pduLen)
	if _, err := c.conn.Read(respPDU); err != nil {
		return nil, fmt.Errorf("read response pdu failed: %w", err)
	}
	respADU.PDU = respPDU

	if len(respADU.PDU) < 2 {
		return nil, errors.New("response pdu too short")
	}
	if respADU.PDU[0] != byte(funcCode) {
		if respADU.PDU[0]&0x80 != 0 {
			if len(respADU.PDU) >= 2 {
				return nil, fmt.Errorf("modbus exception code: 0x%02X", respADU.PDU[1])
			}
			return nil, errors.New("modbus exception")
		}
		return nil, fmt.Errorf("unexpected function code: 0x%02X", respADU.PDU[0])
	}
	byteCount := int(respADU.PDU[1])
	if len(respADU.PDU) < 2+byteCount {
		return nil, errors.New("response data truncated")
	}
	data := respADU.PDU[2 : 2+byteCount]
	regs := make([]uint16, byteCount/2)
	for i := 0; i < len(regs); i++ {
		regs[i] = binary.BigEndian.Uint16(data[i*2 : i*2+2])
	}
	return regs, nil
}

func ToUint16BE(data []byte) uint16 {
	return binary.BigEndian.Uint16(data)
}

func ToUint16LE(data []byte) uint16 {
	return binary.LittleEndian.Uint16(data)
}

func ToUint32BE(data []byte) uint32 {
	return binary.BigEndian.Uint32(data)
}

func ToUint32LE(data []byte) uint32 {
	return binary.LittleEndian.Uint32(data)
}

func ToUint32BADC(data []byte) uint32 {
	if len(data) < 4 {
		return 0
	}
	swapped := make([]byte, 4)
	swapped[0] = data[2]
	swapped[1] = data[3]
	swapped[2] = data[0]
	swapped[3] = data[1]
	return binary.BigEndian.Uint32(swapped)
}

func ToInt16BE(data []byte) int16 {
	return int16(binary.BigEndian.Uint16(data))
}

func ToInt16LE(data []byte) int16 {
	return int16(binary.LittleEndian.Uint16(data))
}

func ToInt32BE(data []byte) int32 {
	return int32(binary.BigEndian.Uint32(data))
}

func ToInt32LE(data []byte) int32 {
	return int32(binary.LittleEndian.Uint32(data))
}

func ToInt32BADC(data []byte) int32 {
	return int32(ToUint32BADC(data))
}

func ToFloat32BE(data []byte) float32 {
	bits := binary.BigEndian.Uint32(data)
	return math.Float32frombits(bits)
}

func ToFloat32LE(data []byte) float32 {
	bits := binary.LittleEndian.Uint32(data)
	return math.Float32frombits(bits)
}

func ToFloat32BADC(data []byte) float32 {
	bits := ToUint32BADC(data)
	return math.Float32frombits(bits)
}

func ToFloat64BE(data []byte) float64 {
	bits := binary.BigEndian.Uint64(data)
	return math.Float64frombits(bits)
}

func ToFloat64LE(data []byte) float64 {
	bits := binary.LittleEndian.Uint64(data)
	return math.Float64frombits(bits)
}

func RegistersToBytes(regs []uint16) []byte {
	data := make([]byte, len(regs)*2)
	for i, r := range regs {
		binary.BigEndian.PutUint16(data[i*2:i*2+2], r)
	}
	return data
}

func ConvertValue(data []byte, dataType, byteOrder string) (interface{}, error) {
	switch dataType {
	case "uint16":
		switch byteOrder {
		case "LE":
			return ToUint16LE(data), nil
		default:
			return ToUint16BE(data), nil
		}
	case "int16":
		switch byteOrder {
		case "LE":
			return ToInt16LE(data), nil
		default:
			return ToInt16BE(data), nil
		}
	case "uint32":
		switch byteOrder {
		case "LE":
			return ToUint32LE(data), nil
		case "BADC":
			return ToUint32BADC(data), nil
		default:
			return ToUint32BE(data), nil
		}
	case "int32":
		switch byteOrder {
		case "LE":
			return ToInt32LE(data), nil
		case "BADC":
			return ToInt32BADC(data), nil
		default:
			return ToInt32BE(data), nil
		}
	case "float32":
		if len(data) < 4 {
			return nil, errors.New("insufficient data for float32")
		}
		switch byteOrder {
		case "LE":
			return ToFloat32LE(data), nil
		case "BADC":
			return ToFloat32BADC(data), nil
		default:
			return ToFloat32BE(data), nil
		}
	case "float64":
		if len(data) < 8 {
			return nil, errors.New("insufficient data for float64")
		}
		switch byteOrder {
		case "LE":
			return ToFloat64LE(data), nil
		default:
			return ToFloat64BE(data), nil
		}
	default:
		return nil, fmt.Errorf("unsupported data type: %s", dataType)
	}
}
