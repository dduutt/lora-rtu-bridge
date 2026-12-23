// Package modbus implements pure-function Modbus TCP <-> (4B NodeID + RTU) codec
// and stream frame assembly. Functions are ordered along the real packet flow:
// 1. Validate inbound request
// 2. Build downlink frame (TCP -> Gateway)
// 3. Parse & verify uplink byte stream (Gateway -> RTU)
// 4. Build Modbus TCP response / exception (RTU -> TCP)
// 5. CRC-16 helpers
package modbus

import (
	"bytes"
	"encoding/binary"
)

const (
	FCReadHolding   byte = 0x03
	FCReadExc       byte = 0x83
	MaxReadQuantity      = 85

	ExcIllegalFunction byte = 0x01
	ExcIllegalDataVal  byte = 0x03
	ExcGatewayNoResp   byte = 0x0B

	nodeIDLen       = 4
	maxSplitKeep    = nodeIDLen - 1
	excRespLen      = 5
	crcLen          = 2
	minFrameWithCRC = 4
	tcpMBAPUnitLen  = 7
)

// --- 1. Validate inbound Modbus TCP read request ---

func ValidateReadRequest(fc byte, qty uint16) byte {
	if fc != FCReadHolding {
		return ExcIllegalFunction
	}
	if qty == 0 || qty > MaxReadQuantity {
		return ExcIllegalDataVal
	}
	return 0
}

// --- 2. Build downlink frame: 4B NodeID + 6B RTU(0x03) + 2B CRC-16 ---

func BuildDownlinkFrame(nodeID [4]byte, meterAddr byte, startAddr, qty uint16) []byte {
	rtu := AppendCRC([]byte{
		meterAddr, FCReadHolding,
		byte(startAddr >> 8), byte(startAddr),
		byte(qty >> 8), byte(qty),
	})
	frame := make([]byte, 0, nodeIDLen+len(rtu))
	frame = append(frame, nodeID[:]...)
	return append(frame, rtu...)
}

// --- 3. Parse & verify uplink byte stream from gateway ---

type StreamResult struct {
	Done      bool
	OK        bool
	Reason    string
	RTU       []byte // full RTU frame including CRC when OK
	Glued     int    // count of stripped inner nodeIDs
	Discarded []byte // leading noise / foreign bytes trimmed before nodeID
	NewRaw    []byte // updated raw buffer to keep for next read
}

// ParseStreamResp synchronizes to nodeID across arbitrary TCP Read boundaries,
// runs clean CheckRTU first (zero false-stripping when payload happens to contain
// nodeID bytes), and only strips inner nodeID headers when CheckRTU fails.
func ParseStreamResp(raw []byte, nodeID [4]byte, meterAddr byte, qty uint16) StreamResult {
	idx := bytes.Index(raw, nodeID[:])
	if idx < 0 {
		keep := min(len(raw), maxSplitKeep)
		var discarded []byte
		if len(raw) > keep {
			discarded = append([]byte(nil), raw[:len(raw)-keep]...)
		}
		return StreamResult{
			Done:      false,
			Discarded: discarded,
			NewRaw:    append([]byte(nil), raw[len(raw)-keep:]...),
		}
	}

	var discarded []byte
	if idx > 0 {
		discarded = append([]byte(nil), raw[:idx]...)
		raw = raw[idx:]
	}

	payload := raw[nodeIDLen:]
	done, ok, reason := CheckRTU(payload, meterAddr, qty)
	if !done {
		return StreamResult{Done: false, Discarded: discarded, NewRaw: raw}
	}
	if ok {
		return StreamResult{Done: true, OK: true, Reason: reason, RTU: payload, Discarded: discarded}
	}

	// Fallback: strip glued inner nodeID headers and re-evaluate.
	cleaned, stripped := stripInnerNodeID(payload, nodeID)
	if stripped > 0 {
		cDone, cOK, cReason := CheckRTU(cleaned, meterAddr, qty)
		if !cDone {
			return StreamResult{Done: false, Glued: stripped, Discarded: discarded, NewRaw: raw}
		}
		return StreamResult{
			Done:      true,
			OK:        cOK,
			Reason:    cReason,
			RTU:       condBytes(cOK, cleaned),
			Glued:     stripped,
			Discarded: discarded,
		}
	}

	// Guard against an inner nodeID split mid-header inside the first 3 bytes.
	if isHeaderMismatch(reason) && len(payload) < 3+nodeIDLen && hasNodeIDPrefixSuffix(payload, nodeID) {
		return StreamResult{Done: false, Discarded: discarded, NewRaw: raw}
	}

	return StreamResult{Done: true, OK: false, Reason: reason, Discarded: discarded}
}

func isHeaderMismatch(reason string) bool {
	return reason == "addr-mismatch" || reason == "fc-mismatch" || reason == "bytecount-mismatch"
}

func condBytes(ok bool, b []byte) []byte {
	if ok {
		return b
	}
	return nil
}

// CheckRTU validates a stripped Modbus RTU response buffer for a 0x03 request.
// Returns done=false when more bytes are still needed.
func CheckRTU(buf []byte, meterAddr byte, qty uint16) (done bool, ok bool, reason string) {
	if len(buf) == 0 {
		return false, false, ""
	}
	if buf[0] != meterAddr {
		return true, false, "addr-mismatch"
	}
	if len(buf) == 1 {
		return false, false, ""
	}

	switch buf[1] {
	case FCReadExc:
		return checkLenAndCRC(buf, excRespLen, "exception")

	case FCReadHolding:
		expectedByteCount := int(qty) * 2
		if len(buf) >= 3 && int(buf[2]) != expectedByteCount {
			return true, false, "bytecount-mismatch"
		}
		return checkLenAndCRC(buf, 3+expectedByteCount+crcLen, "ok")

	default:
		return true, false, "fc-mismatch"
	}
}

func checkLenAndCRC(buf []byte, expectedLen int, okReason string) (done bool, ok bool, reason string) {
	if len(buf) > expectedLen {
		return true, false, "too-long"
	}
	if len(buf) < expectedLen {
		return false, false, ""
	}
	if !VerifyCRC(buf) {
		return true, false, "crc-fail"
	}
	return true, true, okReason
}

func stripInnerNodeID(buf []byte, nodeID [4]byte) ([]byte, int) {
	if !bytes.Contains(buf, nodeID[:]) {
		return buf, 0
	}
	out := make([]byte, 0, len(buf))
	count := 0
	rem := buf
	for {
		idx := bytes.Index(rem, nodeID[:])
		if idx < 0 {
			out = append(out, rem...)
			break
		}
		out = append(out, rem[:idx]...)
		rem = rem[idx+nodeIDLen:]
		count++
	}
	return out, count
}

func hasNodeIDPrefixSuffix(buf []byte, nodeID [4]byte) bool {
	maxK := min(len(buf), maxSplitKeep)
	for k := 1; k <= maxK; k++ {
		if bytes.Equal(buf[len(buf)-k:], nodeID[:k]) {
			return true
		}
	}
	return false
}

// --- 4. Build Modbus TCP response / exception ---

func BuildTCPException(txID uint16, unitID, fc, excCode byte) []byte {
	resp := make([]byte, tcpMBAPUnitLen+2)
	binary.BigEndian.PutUint16(resp[0:2], txID)
	binary.BigEndian.PutUint16(resp[2:4], 0)
	binary.BigEndian.PutUint16(resp[4:6], 3)
	resp[6] = unitID
	resp[7] = fc | 0x80
	resp[8] = excCode
	return resp
}

func BuildTCPResponse(txID uint16, unitID byte, rtuNoCRC []byte) []byte {
	pduLen := len(rtuNoCRC) - 1 // exclude slave addr
	resp := make([]byte, tcpMBAPUnitLen+pduLen)
	binary.BigEndian.PutUint16(resp[0:2], txID)
	binary.BigEndian.PutUint16(resp[2:4], 0)
	binary.BigEndian.PutUint16(resp[4:6], uint16(1+pduLen))
	resp[6] = unitID
	copy(resp[tcpMBAPUnitLen:], rtuNoCRC[1:])
	return resp
}

// --- 5. CRC-16 helpers (Modbus RTU, polynomial 0xA001, low byte first) ---

func CRC16(data []byte) uint16 {
	var crc uint16 = 0xFFFF
	for _, b := range data {
		crc ^= uint16(b)
		for i := 0; i < 8; i++ {
			if crc&1 != 0 {
				crc = (crc >> 1) ^ 0xA001
			} else {
				crc >>= 1
			}
		}
	}
	return crc
}

func AppendCRC(frame []byte) []byte {
	crc := CRC16(frame)
	return append(frame, byte(crc), byte(crc>>8))
}

func VerifyCRC(frame []byte) bool {
	if len(frame) < minFrameWithCRC {
		return false
	}
	want := CRC16(frame[:len(frame)-crcLen])
	got := binary.LittleEndian.Uint16(frame[len(frame)-crcLen:])
	return want == got
}
