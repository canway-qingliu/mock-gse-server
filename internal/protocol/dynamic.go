package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode"
)

type GseDynamicMsgHeadExtra struct {
	Index      uint64
	Flags      uint32
	MetaLen    uint32
	MetaMaxLen uint32
	MetaCount  uint32
}

type GseCommonMsgHead struct {
	MsgType uint32
	DataID  int32
	UTCTime uint32
	BodyLen uint32
	Resv    [2]uint32
}

// ParseDynamicMsg finds the first '{' or '[' in the body and tries JSON,
// then falls back to binary struct.
func ParseDynamicMsg(data []byte) string {
	// Find first '{' or '[' byte (skip leading binary header / nulls)
	for i, b := range data {
		if b == '{' || b == '[' {
			var v any
			if err := json.Unmarshal(data[i:], &v); err == nil {
				out, _ := json.MarshalIndent(v, "", "  ")
				return string(out)
			}
			break
		}
	}

	// Fallback: parse as binary GseDynamicMsg
	if len(data) < 48 {
		return fmt.Sprintf(`{"error":"too short: %d bytes"}`, len(data))
	}

	var head GseCommonMsgHead
	binary.Read(bytes.NewReader(data[0:24]), binary.BigEndian, &head)

	var extra GseDynamicMsgHeadExtra
	binary.Read(bytes.NewReader(data[24:48]), binary.BigEndian, &extra)

	result := map[string]any{
		"type":    head.MsgType,
		"dataID":  head.DataID,
		"time":    time.Unix(int64(head.UTCTime), 0).Format(time.RFC3339),
		"bodyLen": head.BodyLen,
	}
	if extra.Index != 0 {
		result["index"] = extra.Index
	}
	if extra.Flags != 0 {
		result["flags"] = fmt.Sprintf("0x%X", extra.Flags)
	}

	metaStart := 48
	metaLen := int(extra.MetaLen)
	if metaLen == 0 || metaLen > int(extra.MetaMaxLen) {
		metaLen = int(extra.MetaMaxLen)
	}
	metaEnd := metaStart + metaLen
	if metaEnd > len(data) {
		metaEnd = len(data)
	}
	metaBytes := data[metaStart:metaEnd]

	pos := 0
	validPairs := 0
	meta := make(map[string]string)
	for pos+8 <= len(metaBytes) {
		keyLen := binary.LittleEndian.Uint32(metaBytes[pos : pos+4])
		valLen := binary.LittleEndian.Uint32(metaBytes[pos+4 : pos+8])
		pos += 8

		if keyLen == 0 && valLen == 0 {
			continue
		}
		if keyLen > 256 || valLen > 4096 || pos+int(keyLen)+int(valLen) > len(metaBytes) {
			break
		}

		key := cleanString(metaBytes[pos : pos+int(keyLen)])
		pos += int(keyLen)
		val := cleanString(metaBytes[pos : pos+int(valLen)])
		pos += int(valLen)

		if key != "" {
			meta[key] = val
			validPairs++
		}
		if validPairs >= int(extra.MetaCount) {
			break
		}
	}
	if len(meta) > 0 {
		result["meta"] = meta
	}

	dataStart := 48 + int(extra.MetaMaxLen)
	if dataStart > len(data) {
		dataStart = metaEnd
	}
	if dataStart < len(data) {
		if s := cleanString(data[dataStart:]); s != "" {
			result["data"] = s
		}
	}

	out, _ := json.MarshalIndent(result, "", "  ")
	return string(out)
}

func cleanString(b []byte) string {
	start := 0
	for start < len(b) && (b[start] == 0 || unicode.IsSpace(rune(b[start]))) {
		start++
	}
	end := len(b)
	for end > start && (b[end-1] == 0 || unicode.IsSpace(rune(b[end-1]))) {
		end--
	}
	if start >= end {
		return ""
	}
	return strings.TrimSpace(string(b[start:end]))
}
