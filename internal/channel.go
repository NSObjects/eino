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
	"sync"
)

// UnboundedChan represents a channel with unlimited capacity
type UnboundedChan[T any] struct {
	buffer   []T           // Internal buffer to store data
	mutex    sync.Mutex    // Mutex to protect buffer access
	notEmpty *sync.Cond    // Condition variable to wait for data
	changed  chan struct{} // Lazily created broadcast channel for cancellable waiters.
	closed   bool          // Indicates if the channel has been closed
	discard  func(T)       // Non-nil after the receiver abandons the queue.
}

// NewUnboundedChan initializes and returns an UnboundedChan
func NewUnboundedChan[T any]() *UnboundedChan[T] {
	ch := &UnboundedChan[T]{}
	ch.notEmpty = sync.NewCond(&ch.mutex)
	return ch
}

// Send puts an item into the channel
func (ch *UnboundedChan[T]) Send(value T) {
	ch.mutex.Lock()
	if ch.closed {
		ch.mutex.Unlock()
		panic("send on closed channel")
	}
	if discard := ch.discard; discard != nil {
		ch.mutex.Unlock()
		discard(value)
		return
	}

	ch.buffer = append(ch.buffer, value)
	ch.notEmpty.Signal() // Wake up one goroutine waiting to receive
	ch.broadcastLocked()
	ch.mutex.Unlock()
}

// TrySend attempts to put an item into the channel.
// Returns false if the channel is closed or abandoned; the caller retains
// ownership of the value on failure.
func (ch *UnboundedChan[T]) TrySend(value T) bool {
	ch.mutex.Lock()
	defer ch.mutex.Unlock()

	if ch.closed || ch.discard != nil {
		return false
	}

	ch.buffer = append(ch.buffer, value)
	ch.notEmpty.Signal()
	ch.broadcastLocked()
	return true
}

// Receive gets an item from the channel (blocks if empty).
// Returns (value, true) if an item was received.
// Returns (zero, false) if the channel was closed with no data remaining.
func (ch *UnboundedChan[T]) Receive() (T, bool) {
	ch.mutex.Lock()
	defer ch.mutex.Unlock()

	for len(ch.buffer) == 0 && !ch.closed && ch.discard == nil {
		ch.notEmpty.Wait()
	}

	if len(ch.buffer) == 0 {
		var zero T
		return zero, false
	}

	return ch.popLocked(), true
}

// ReceiveWithContext receives a value or returns the zero value and false
// when ctx is canceled or the closed queue is empty. Cancellation observed
// before removing a value leaves that value in the queue. A nil context or
// one without a Done channel uses the ordinary blocking Receive path.
// Cancellation affects only this receive, not the queue or other waiters.
func (ch *UnboundedChan[T]) ReceiveWithContext(ctx context.Context) (T, bool) {
	if ctx == nil || ctx.Done() == nil {
		return ch.Receive()
	}

	var zero T
	for {
		ch.mutex.Lock()
		if ctx.Err() != nil {
			ch.mutex.Unlock()
			return zero, false
		}
		if len(ch.buffer) > 0 {
			val := ch.popLocked()
			ch.mutex.Unlock()
			return val, true
		}
		if ch.closed || ch.discard != nil {
			ch.mutex.Unlock()
			return zero, false
		}
		if ch.changed == nil {
			ch.changed = make(chan struct{})
		}
		changed := ch.changed
		ch.mutex.Unlock()

		select {
		case <-ctx.Done():
			return zero, false
		case <-changed:
			// Recheck the queue under the lock; another waiter may win.
		}
	}
}

// broadcastLocked wakes every waiter on the current generation. Allocate a
// new generation only if a receiver subsequently needs to block.
func (ch *UnboundedChan[T]) broadcastLocked() {
	if ch.changed != nil {
		close(ch.changed)
		ch.changed = nil
	}
}

// popLocked removes the first buffered item. The caller holds ch.mutex.
func (ch *UnboundedChan[T]) popLocked() T {
	val := ch.buffer[0]
	// Release references held by the consumed slot in the backing array.
	var zero T
	ch.buffer[0] = zero
	ch.buffer = ch.buffer[1:]
	return val
}

// Abandon stops receiving and disposes of buffered values and subsequent Send
// values using discard. Unlike Close it does not signal that the producer has
// finished; producers can continue sending until they close the queue.
// TrySend instead returns false and leaves disposal to its caller.
// The callback must be non-nil and safe for concurrent calls. It runs outside
// the queue lock; the first Abandon call owns cleanup, later calls are no-ops.
func (ch *UnboundedChan[T]) Abandon(discard func(T)) {
	if discard == nil {
		panic("nil discard callback")
	}
	ch.mutex.Lock()
	if ch.discard != nil {
		ch.mutex.Unlock()
		return
	}
	ch.discard = discard
	pending := ch.buffer
	ch.buffer = nil
	ch.notEmpty.Broadcast()
	ch.broadcastLocked()
	ch.mutex.Unlock()

	for _, value := range pending {
		discard(value)
	}
}

// Close marks the channel as closed
func (ch *UnboundedChan[T]) Close() {
	ch.mutex.Lock()
	defer ch.mutex.Unlock()

	if !ch.closed {
		ch.closed = true
		ch.notEmpty.Broadcast()
		ch.broadcastLocked()
	}
}
