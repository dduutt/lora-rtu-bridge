package modbus

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func makeValidRTU(addr byte, qty uint16, fill byte) []byte {
	byteCount := int(qty) * 2
	frame := make([]byte, 3+byteCount)
	frame[0] = addr
	frame[1] = FCReadHolding
	frame[2] = byte(byteCount)
	for i := 0; i < byteCount; i++ {
		frame[3+i] = fill + byte(i)
	}
	return AppendCRC(frame)
}

func feedChunks(chunks [][]byte, nodeID [4]byte, meterAddr byte, qty uint16) StreamResult {
	var raw []byte
	var res StreamResult
	for _, ch := range chunks {
		raw = append(raw, ch...)
		res = ParseStreamResp(raw, nodeID, meterAddr, qty)
		if res.Done {
			return res
		}
		raw = res.NewRaw
	}
	return res
}

func TestDownlinkAndValidation(t *testing.T) {
	nodeID := [4]byte{0x00, 0x20, 0x97, 0x13}
	for _, qty := range []uint16{1, 29, 85} {
		dl := BuildDownlinkFrame(nodeID, 3, 0x0100, qty)
		if len(dl) != 12 {
			t.Fatalf("qty=%d: want 12B downlink, got %d", qty, len(dl))
		}
		if !bytes.Equal(dl[:4], nodeID[:]) {
			t.Fatalf("qty=%d: nodeID mismatch", qty)
		}
		if dl[4] != 3 || dl[5] != FCReadHolding || !VerifyCRC(dl[4:]) {
			t.Fatalf("qty=%d: invalid RTU payload/CRC %X", qty, dl)
		}
		gotQty := binary.BigEndian.Uint16(dl[8:10])
		if gotQty != qty {
			t.Fatalf("qty mismatch: want %d got %d", qty, gotQty)
		}
	}

	if got := ValidateReadRequest(0x04, 1); got != ExcIllegalFunction {
		t.Fatalf("want 0x01, got 0x%02X", got)
	}
	if got := ValidateReadRequest(0x03, 0); got != ExcIllegalDataVal {
		t.Fatalf("want 0x03 for qty=0, got 0x%02X", got)
	}
	if got := ValidateReadRequest(0x03, 86); got != ExcIllegalDataVal {
		t.Fatalf("want 0x03 for qty=86, got 0x%02X", got)
	}
	if got := ValidateReadRequest(0x03, 85); got != 0 {
		t.Fatalf("want 0 for qty=85, got 0x%02X", got)
	}
}

func TestCheckRTUAndException(t *testing.T) {
	exc := AppendCRC([]byte{0x01, 0x83, 0x02})
	done, ok, reason := CheckRTU(exc, 1, 29)
	if !done || !ok || reason != "exception" {
		t.Fatalf("expected valid 0x83 exception, got done=%v ok=%v reason=%s", done, ok, reason)
	}
	tcpExc := BuildTCPResponse(0x1234, 9, exc[:len(exc)-2])
	wantTCP := []byte{0x12, 0x34, 0x00, 0x00, 0x00, 0x03, 0x09, 0x83, 0x02}
	if !bytes.Equal(tcpExc, wantTCP) {
		t.Fatalf("unexpected TCP exception passthrough: got %X want %X", tcpExc, wantTCP)
	}

	cases := []struct {
		name string
		buf  []byte
		want string
	}{
		{"addr mismatch", []byte{0x02}, "addr-mismatch"},
		{"fc mismatch", []byte{0x01, 0x04}, "fc-mismatch"},
		{"bytecount mismatch", []byte{0x01, 0x03, 0x10}, "bytecount-mismatch"},
		{"too long exc", []byte{0x01, 0x83, 0x02, 0x00, 0x00, 0x00}, "too-long"},
		{"crc fail", append([]byte{0x01, 0x03, 0x02, 0xAA, 0xBB}, 0x00, 0x00), "crc-fail"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			qty := uint16(29)
			if tc.name == "crc fail" {
				qty = 1
			}
			done, ok, reason := CheckRTU(tc.buf, 1, qty)
			if !done || ok || reason != tc.want {
				t.Fatalf("want done=true ok=false reason=%s, got %v %v %s", tc.want, done, ok, reason)
			}
		})
	}
}

func TestParseStreamSplitPackets(t *testing.T) {
	nodeID := [4]byte{0x00, 0x20, 0x97, 0x13}
	rtu := makeValidRTU(1, 29, 0x11) // 63B

	withHdr := func(part []byte) []byte {
		return append(append([]byte(nil), nodeID[:]...), part...)
	}

	splits := []int{1, 3, 4, 8, 34, 52, 62}
	for _, s := range splits {
		chunks := [][]byte{withHdr(rtu[:s]), withHdr(rtu[s:])}
		res := feedChunks(chunks, nodeID, 1, 29)
		if !res.Done || !res.OK || !bytes.Equal(res.RTU, rtu) {
			t.Fatalf("split %d+%d failed: %+v", s, len(rtu)-s, res)
		}
	}

	chunks3 := [][]byte{withHdr(rtu[:10]), withHdr(rtu[10:37]), withHdr(rtu[37:])}
	res3 := feedChunks(chunks3, nodeID, 1, 29)
	if !res3.Done || !res3.OK || !bytes.Equal(res3.RTU, rtu) {
		t.Fatalf("3-segment split failed: %+v", res3)
	}

	full := withHdr(rtu)
	resHdrSplit := feedChunks([][]byte{full[:2], full[2:15], full[15:]}, nodeID, 1, 29)
	if !resHdrSplit.Done || !resHdrSplit.OK || !bytes.Equal(resHdrSplit.RTU, rtu) {
		t.Fatalf("nodeID split across Reads failed: %+v", resHdrSplit)
	}
}

func TestParseStreamGluedAndEdgeCases(t *testing.T) {
	nodeID := [4]byte{0x00, 0x20, 0x97, 0x13}
	rtu := makeValidRTU(1, 29, 0x22) // 63B

	// 1. Full 71B glued inner nodeID (e.g. after 01 03 3A)
	glued71 := make([]byte, 0, 71)
	glued71 = append(glued71, nodeID[:]...)
	glued71 = append(glued71, rtu[:3]...)
	glued71 = append(glued71, nodeID[:]...)
	glued71 = append(glued71, rtu[3:]...)
	res := feedChunks([][]byte{glued71}, nodeID, 1, 29)
	if !res.Done || !res.OK || res.Glued != 1 || !bytes.Equal(res.RTU, rtu) {
		t.Fatalf("71B glued packet failed: %+v", res)
	}

	// 2. Inner nodeID split across two Reads inside first 3 bytes
	gluedCross := make([]byte, 0, 71)
	gluedCross = append(gluedCross, nodeID[:]...)
	gluedCross = append(gluedCross, rtu[:2]...)
	gluedCross = append(gluedCross, nodeID[:]...)
	gluedCross = append(gluedCross, rtu[2:]...)
	resCross := feedChunks([][]byte{gluedCross[:8], gluedCross[8:]}, nodeID, 1, 29)
	if !resCross.Done || !resCross.OK || resCross.Glued != 1 || !bytes.Equal(resCross.RTU, rtu) {
		t.Fatalf("cross-Read inner nodeID failed: %+v", resCross)
	}

	// 3. Inner nodeID happens to bring payload to exactly 63B before remaining 4B tail
	mid63 := make([]byte, 0, 71)
	mid63 = append(mid63, nodeID[:]...)
	mid63 = append(mid63, rtu[:20]...)
	mid63 = append(mid63, nodeID[:]...)
	mid63 = append(mid63, rtu[20:]...)
	resMid := feedChunks([][]byte{mid63[:67], mid63[67:]}, nodeID, 1, 29)
	if !resMid.Done || !resMid.OK || resMid.Glued != 1 || !bytes.Equal(resMid.RTU, rtu) {
		t.Fatalf("glued hitting exact 63B before tail failed: %+v", resMid)
	}

	// 4. Two full responses glued together (134B) must fail as too-long
	twoFrames := make([]byte, 0, 134)
	twoFrames = append(twoFrames, nodeID[:]...)
	twoFrames = append(twoFrames, rtu...)
	twoFrames = append(twoFrames, nodeID[:]...)
	twoFrames = append(twoFrames, rtu...)
	res134 := feedChunks([][]byte{twoFrames}, nodeID, 1, 29)
	if !res134.Done || res134.OK || res134.Reason != "too-long" {
		t.Fatalf("134B double frame should fail as too-long, got %+v", res134)
	}

	// 5. Payload naturally containing nodeID bytes (zero false-stripping)
	coincide := make([]byte, 3+29*2)
	coincide[0] = 1
	coincide[1] = FCReadHolding
	coincide[2] = 58
	copy(coincide[11:15], nodeID[:])
	coincide = AppendCRC(coincide)
	fullCoincide := append(append([]byte(nil), nodeID[:]...), coincide...)
	resCoin := feedChunks([][]byte{fullCoincide}, nodeID, 1, 29)
	if !resCoin.Done || !resCoin.OK || resCoin.Glued != 0 || !bytes.Equal(resCoin.RTU, coincide) {
		t.Fatalf("payload containing nodeID should pass untouched: %+v", resCoin)
	}

	// 6. Leading ASCII noise & foreign nodeID discarded cleanly
	foreign := []byte{0x00, 0x20, 0x99, 0x99, 0x01, 0x03, 0x02, 0x00, 0x01, 0x79, 0x84}
	noise := []byte("\r\nERR-1\r\n")
	validFull := append(append([]byte(nil), nodeID[:]...), rtu...)
	resNoise := feedChunks([][]byte{noise, foreign, validFull}, nodeID, 1, 29)
	if !resNoise.Done || !resNoise.OK || !bytes.Equal(resNoise.RTU, rtu) {
		t.Fatalf("noise + foreign nodeID should be skipped cleanly: %+v", resNoise)
	}
}
