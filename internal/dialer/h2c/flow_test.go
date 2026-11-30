package h2c

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestInflowRefundConcurrent(t *testing.T) {
	var fm inflow
	fm.ResetInitialBalance(initialConnectionWindow)

	const goroutines, each = 8, 10000
	var reported int64
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < each; j++ {
				atomic.AddInt64(&reported, int64(fm.Refund(1)))
			}
		}()
	}
	wg.Wait()

	// every byte is either reported in a WINDOW_UPDATE or still queued
	if got := reported + int64(atomic.LoadUint32(&fm.queued)); got != goroutines*each {
		t.Fatalf("credited %d bytes, refunded %d", got, goroutines*each)
	}
	if want := int64(initialConnectionWindow) + reported; int64(atomic.LoadUint32(&fm.window)) != want {
		t.Fatalf("window = %d, want %d", atomic.LoadUint32(&fm.window), want)
	}
}

func TestInflowPayRefund(t *testing.T) {
	var fm inflow
	fm.ResetInitialBalance(100)

	if !fm.CheckAndPay(60) {
		t.Fatal("pay 60 failed")
	}
	if inc := fm.Refund(60); inc != 0 {
		t.Fatalf("refund below threshold reported %d", inc)
	}
	if !fm.CheckAndPay(30) {
		t.Fatal("pay 30 failed")
	}
	// the window is 10 here; borrowing past zero is the violation signal
	if fm.CheckAndPay(11) {
		t.Fatal("overdraft succeeded")
	}
}
