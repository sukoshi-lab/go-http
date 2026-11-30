package h3

// SETTINGS identifiers (RFC 9204 Section 5, RFC 9114 Section 7.2.8).
const (
	settingQpackMaxTableCapacity = 0x1
	settingQpackBlockedStreams   = 0x7
)

// appendSettings encodes the client SETTINGS payload. A QPACK table capacity
// of zero tells the peer to encode responses with the static table only.
func appendSettings(b []byte) []byte {
	b = appendVarint(b, settingQpackMaxTableCapacity)
	b = appendVarint(b, 0)
	b = appendVarint(b, settingQpackBlockedStreams)
	b = appendVarint(b, 0)
	return b
}
