package h2c

import "sync/atomic"

type InflowCtrl interface {
	ResetInitialBalance(sz uint32) bool
	CheckAndPay(sz uint32) bool
	Refund(sz uint32) uint32
}

type OutflowCtrl interface {
	Available() bool
	Pay(sz uint32) uint32
	Refund(sz uint32) bool
}

// RFC 7540 Section 6.9.1.
const maxFlowControlWindow = 2<<30 - 1

// RFC 9113 Section 6.9.2.
const initialConnectionWindow = 65535

// connWindowIncrement raises the connection receive window to the stream
// window size (4 MiB, see the controller's initial SETTINGS).
const connWindowIncrement = 4<<20 - initialConnectionWindow

type inflow struct {
	// RFC rfc7540 6.5.2
	// Values above the maximum flow-control window size of 2^31-1 MUST be treated
	// as a connection error (Section 5.4.1) of type FLOW_CONTROL_ERROR.
	//
	// window is the receive window, kept modulo 2^32. A valid window is at
	// most maxFlowControlWindow; a subtraction that borrows wraps the value
	// above it, which is exactly the flow-control violation signal. A
	// violation is fatal for the connection or stream, so there is no rollback.
	window uint32
	queued uint32
}

func (fm *inflow) ResetInitialBalance(sz uint32) bool {
	atomic.StoreUint32(&fm.window, sz)
	return true
}

// received DATA and sending the data into process buffer
func (fm *inflow) CheckAndPay(sz uint32) bool {
	return atomic.AddUint32(&fm.window, -sz) <= maxFlowControlWindow
}

// golang/x/net/http2 says so
const inflowMinRefresh = 4 << 10

// return the token to the sender, after buffer is consumed
//
// Two goroutines may refund at the same time (the caller reading the body and
// the frame loop dropping padding). Whoever swaps the queued counter to zero
// owns the batch and reports it; the other sees zero and reports nothing, so
// the credit is never double counted.
func (fm *inflow) Refund(sz uint32) uint32 {
	if atomic.AddUint32(&fm.queued, sz) < inflowMinRefresh {
		return 0
	}
	claimed := atomic.SwapUint32(&fm.queued, 0)
	if claimed == 0 {
		return 0
	}
	if claimed > maxFlowControlWindow {
		panic("flow control update exceeds maximum window size")
	}
	atomic.AddUint32(&fm.window, claimed)
	return claimed
}

type outflow struct {
	// RFC rfc7540 6.5.2
	// Values above the maximum flow-control window size of 2^31-1 MUST be treated
	// as a connection error (Section 5.4.1) of type FLOW_CONTROL_ERROR.
	//
	// so we can maintain incoming remains with int32 instead of uint32
	// to track negative values
	n int32
}

func (fm *outflow) Available() bool {
	// rfc7540 6.9.2.
	// A change to SETTINGS_INITIAL_WINDOW_SIZE can cause the available space
	// in a flow-control window to become negative. A sender MUST track the
	// negative flow-control window and MUST NOT send new flow-controlled frames
	// until it receives WINDOW_UPDATE frames that cause the flow-control
	// window to become positive.
	return fm.n > 0
}

func (fm *outflow) Pay(sz uint32) uint32 {
	got := sz
	if avail := uint32(fm.n); avail < sz {
		got = avail
	}
	fm.n -= int32(got)
	return got
}

func (fm *outflow) Refund(sz uint32) bool {
	sum := fm.n + int32(sz)
	// smart overflow detection that works for negative incrs from golang.org/x/net
	if (sum > int32(sz)) == (fm.n > 0) {
		fm.n = sum
		return true
	}
	return false
}
