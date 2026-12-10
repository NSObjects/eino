/*
 * Copyright 2025 CloudWeGo Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package internal

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestUnboundedChan_Send(t *testing.T) {
	ch := NewUnboundedChan[string]()

	// Test sending a value
	ch.Send("test")
	if len(ch.buffer) != 1 {
		t.Errorf("buffer length should be 1, got %d", len(ch.buffer))
	}
	if ch.buffer[0] != "test" {
		t.Errorf("expected 'test', got '%s'", ch.buffer[0])
	}

	// Test sending multiple values
	ch.Send("test2")
	ch.Send("test3")
	if len(ch.buffer) != 3 {
		t.Errorf("buffer length should be 3, got %d", len(ch.buffer))
	}
}

func TestUnboundedChan_SendPanic(t *testing.T) {
	ch := NewUnboundedChan[int]()
	ch.Close()

	// Test sending to closed channel should panic
	defer func() {
		if r := recover(); r == nil {
			t.Error("sending to closed channel should panic")
		}
	}()

	ch.Send(1)
}

func TestUnboundedChan_Receive(t *testing.T) {
	ch := NewUnboundedChan[int]()

	// Send values
	ch.Send(1)
	ch.Send(2)

	// Test receiving values
	val, ok := ch.Receive()
	if !ok {
		t.Error("receive should succeed")
	}
	if val != 1 {
		t.Errorf("expected 1, got %d", val)
	}

	val, ok = ch.Receive()
	if !ok {
		t.Error("receive should succeed")
	}
	if val != 2 {
		t.Errorf("expected 2, got %d", val)
	}
}

func TestUnboundedChan_ReceiveFromClosed(t *testing.T) {
	ch := NewUnboundedChan[int]()
	ch.Close()

	// Test receiving from closed, empty channel
	val, ok := ch.Receive()
	if ok {
		t.Error("receive from closed, empty channel should return ok=false")
	}
	if val != 0 {
		t.Errorf("expected zero value, got %d", val)
	}

	// Test receiving from closed channel with values
	ch = NewUnboundedChan[int]()
	ch.Send(42)
	ch.Close()

	val, ok = ch.Receive()
	if !ok {
		t.Error("receive should succeed")
	}
	if val != 42 {
		t.Errorf("expected 42, got %d", val)
	}

	// After consuming all values
	val, ok = ch.Receive()
	if ok {
		t.Error("receive from closed, empty channel should return ok=false")
	}
}

func TestUnboundedChan_ReceiveReleasesReferences(t *testing.T) {
	for _, closed := range []bool{false, true} {
		t.Run(fmt.Sprintf("closed=%t", closed), func(t *testing.T) {
			ch := NewUnboundedChan[*int]()
			first, second := 1, 2
			ch.Send(&first)
			ch.Send(&second)
			// Keep the backing array visible to check retention deterministically,
			// without depending on GC timing or finalizers.
			backing := ch.buffer
			if closed {
				ch.Close()
			}

			for i, want := range []*int{&first, &second} {
				got, ok := ch.Receive()
				if !ok || got != want {
					t.Fatalf("Receive() = (%v, %t), want (%v, true)", got, ok, want)
				}
				if backing[i] != nil {
					t.Fatalf("buffer retains received value at index %d", i)
				}
			}
		})
	}
}

func TestUnboundedChan_Close(t *testing.T) {
	ch := NewUnboundedChan[int]()

	// Test closing
	ch.Close()
	if !ch.closed {
		t.Error("channel should be marked as closed")
	}

	// Test double closing (should not panic)
	ch.Close()
}

func TestUnboundedChan_Concurrency(t *testing.T) {
	ch := NewUnboundedChan[int]()
	const numSenders = 5
	const numReceivers = 3
	const messagesPerSender = 100

	var rwg, swg sync.WaitGroup
	rwg.Add(numReceivers)
	swg.Add(numSenders)

	// Start senders
	for i := 0; i < numSenders; i++ {
		go func(id int) {
			defer swg.Done()
			for j := 0; j < messagesPerSender; j++ {
				ch.Send(id*messagesPerSender + j)
				time.Sleep(time.Microsecond) // Small delay to increase concurrency chance
			}
		}(i)
	}

	// Start receivers
	received := make([]int, 0, numSenders*messagesPerSender)
	var mu sync.Mutex

	for i := 0; i < numReceivers; i++ {
		go func() {
			defer rwg.Done()
			for {
				val, ok := ch.Receive()
				if !ok {
					return
				}
				mu.Lock()
				received = append(received, val)
				mu.Unlock()
			}
		}()
	}

	// Wait for senders to finish
	swg.Wait()
	ch.Close()

	// Wait for all goroutines to finish
	rwg.Wait()

	// Verify we received all messages
	if len(received) != numSenders*messagesPerSender {
		t.Errorf("expected %d messages, got %d", numSenders*messagesPerSender, len(received))
	}

	// Create a map to check for duplicates and missing values
	receivedMap := make(map[int]bool)
	for _, val := range received {
		receivedMap[val] = true
	}

	if len(receivedMap) != numSenders*messagesPerSender {
		t.Error("duplicate or missing messages detected")
	}
}

func TestUnboundedChan_BlockingReceive(t *testing.T) {
	ch := NewUnboundedChan[int]()

	// Test that Receive blocks when channel is empty
	receiveDone := make(chan bool)
	go func() {
		ch.Receive()
		receiveDone <- true
	}()

	// Check that receive is blocked
	select {
	case <-receiveDone:
		t.Error("Receive should block on empty channel")
	case <-time.After(50 * time.Millisecond):
		// This is expected
	}

	// Send a value to unblock
	ch.Send(1)

	// Now receive should complete
	select {
	case <-receiveDone:
		// This is expected
	case <-time.After(50 * time.Millisecond):
		t.Error("Receive should have unblocked")
	}
}

// receiveObservedContext reports when a receiver checks cancellation under the
// queue lock. Tests can coordinate state transitions without sleeps.
type receiveObservedContext struct {
	context.Context
	entered chan struct{}
	once    sync.Once
}

func (c *receiveObservedContext) Err() error {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Err()
}

func awaitReceiveSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(3 * time.Second):
		t.Fatal("receiver did not reach the expected state")
	}
}

func TestUnboundedChan_ReceiveWithContextCloseBroadcast(t *testing.T) {
	ch := NewUnboundedChan[int]()
	defer ch.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const receivers = 8
	type result struct {
		value int
		ok    bool
	}
	results := make(chan result, receivers)
	for i := 0; i < receivers; i++ {
		observed := &receiveObservedContext{Context: ctx, entered: make(chan struct{})}
		go func() {
			v, ok := ch.ReceiveWithContext(observed)
			results <- result{v, ok}
		}()
		awaitReceiveSignal(t, observed.entered)
	}
	// Every waiter has checked the open, empty queue while holding its mutex.
	ch.Close()
	for i := 0; i < receivers; i++ {
		select {
		case got := <-results:
			if got.ok || got.value != 0 {
				t.Fatalf("closed receive = %+v", got)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("Close failed to wake every receiver")
		}
	}
}

func TestUnboundedChan_ReceiveWithContextCancellation(t *testing.T) {
	ch := NewUnboundedChan[*int]()
	defer ch.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	observed := &receiveObservedContext{Context: ctx, entered: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		v, ok := ch.ReceiveWithContext(observed)
		if ok || v != nil {
			t.Errorf("canceled receive = (%v, %t)", v, ok)
		}
	}()
	awaitReceiveSignal(t, observed.entered)
	cancel()
	awaitReceiveSignal(t, done)

	value := 7
	ch.Send(&value)
	backing := ch.buffer
	if v, ok := ch.ReceiveWithContext(ctx); ok || v != nil {
		t.Fatalf("pre-canceled receive consumed value: (%v, %t)", v, ok)
	}
	ch.Close()
	active, stop := context.WithCancel(context.Background())
	defer stop()
	if v, ok := ch.ReceiveWithContext(active); !ok || v != &value {
		t.Fatalf("buffered receive = (%v, %t)", v, ok)
	}
	if backing[0] != nil {
		t.Fatal("consumed slot retained pointer")
	}
	if v, ok := ch.ReceiveWithContext(active); ok || v != nil {
		t.Fatalf("closed empty receive = (%v, %t)", v, ok)
	}
}

func TestUnboundedChan_ReceiveWithContextMixedConsumers(t *testing.T) {
	ch := NewUnboundedChan[int]()
	defer ch.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const count = 128
	const consumers = 8
	results := make(chan int, count)
	done := make(chan struct{}, consumers)
	for i := 0; i < consumers; i++ {
		withContext := i%2 == 0
		go func() {
			defer func() { done <- struct{}{} }()
			for {
				var v int
				var ok bool
				if withContext {
					v, ok = ch.ReceiveWithContext(ctx)
				} else {
					v, ok = ch.Receive()
				}
				if !ok {
					return
				}
				results <- v
			}
		}()
	}
	for i := 0; i < count; i++ {
		if i%2 == 0 {
			ch.Send(i)
		} else if !ch.TrySend(i) {
			t.Fatal("TrySend failed on open queue")
		}
	}
	ch.Close()
	for i := 0; i < consumers; i++ {
		awaitReceiveSignal(t, done)
	}
	close(results)
	seen := make(map[int]bool, count)
	for v := range results {
		if seen[v] {
			t.Fatalf("duplicate value %d", v)
		}
		seen[v] = true
	}
	if len(seen) != count {
		t.Fatalf("received %d values, want %d", len(seen), count)
	}
}

func TestUnboundedChan_ReceiveWithContextDeadline(t *testing.T) {
	ch := NewUnboundedChan[int]()
	defer ch.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if v, ok := ch.ReceiveWithContext(ctx); ok || v != 0 {
			t.Errorf("deadline receive = (%d, %t)", v, ok)
		}
	}()
	awaitReceiveSignal(t, done)
	if ctx.Err() != context.DeadlineExceeded {
		t.Fatalf("expected deadline exceeded, got %v", ctx.Err())
	}
}

func TestUnboundedChan_AbandonReleasesBufferedAndFutureSends(t *testing.T) {
	ch := NewUnboundedChan[int]()
	ch.Send(1)
	ch.Send(2)
	var values []int
	ch.Abandon(func(v int) {
		// A callback must be able to reenter without holding the queue lock.
		if ch.TrySend(100) {
			t.Error("abandoned queue accepted TrySend")
		}
		values = append(values, v)
	})
	ch.Send(3)
	ch.Abandon(func(int) { t.Error("discard callback replaced") })
	if len(values) != 3 || values[0] != 1 || values[1] != 2 || values[2] != 3 {
		t.Fatalf("unexpected discarded values: %v", values)
	}
	if len(ch.buffer) != 0 {
		t.Fatal("abandoned queue retained data")
	}
	if _, ok := ch.Receive(); ok {
		t.Fatal("abandoned queue returned a value")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, ok := ch.ReceiveWithContext(ctx); ok {
		t.Fatal("abandoned queue returned a value with context")
	}
	ch.Close()
}

func TestUnboundedChan_AbandonConcurrentSends(t *testing.T) {
	ch := NewUnboundedChan[int]()
	const count = 128
	discarded := make(chan int, count)
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(v int) {
			defer wg.Done()
			ch.Send(v)
		}(i)
	}
	ch.Abandon(func(v int) { discarded <- v })
	wg.Wait()
	ch.Close()
	close(discarded)
	seen := make(map[int]bool, count)
	for v := range discarded {
		if seen[v] {
			t.Fatalf("discarded value %d twice", v)
		}
		seen[v] = true
	}
	if len(seen) != count {
		t.Fatalf("discarded %d values, want %d", len(seen), count)
	}
}

func TestUnboundedChan_AbandonWakesWaiters(t *testing.T) {
	ch := NewUnboundedChan[int]()
	defer ch.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	observed := &receiveObservedContext{Context: ctx, entered: make(chan struct{})}
	done := make(chan struct{}, 2)
	go func() {
		if _, ok := ch.ReceiveWithContext(observed); ok {
			t.Error("abandoned queue returned a value")
		}
		done <- struct{}{}
	}()
	awaitReceiveSignal(t, observed.entered)
	go func() {
		if _, ok := ch.Receive(); ok {
			t.Error("abandoned queue returned a value")
		}
		done <- struct{}{}
	}()
	ch.Abandon(func(int) {})
	awaitReceiveSignal(t, done)
	awaitReceiveSignal(t, done)
}
