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

package adk

import (
	"context"
	"sync"
)

type sessionStreamScopeKey struct{}

// sessionStreamScope owns only history readers created in an opt-in run.
// Tracking readers rather than sessions also covers parallel lanes and nested
// AgentTools, without traversing or mutating shared history on cancellation.
type sessionStreamScope struct {
	mu      sync.Mutex
	stopped bool
	readers map[*sessionStreamLease]struct{}
}

type sessionStreamLease struct {
	scope *sessionStreamScope
	once  sync.Once
	close func()
}

func (s *sessionStreamScope) track(closeReader func()) func() {
	lease := &sessionStreamLease{scope: s, close: closeReader}
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		lease.release()
		return lease.release
	}
	if s.readers == nil {
		s.readers = make(map[*sessionStreamLease]struct{})
	}
	s.readers[lease] = struct{}{}
	s.mu.Unlock()
	return lease.release
}

func (l *sessionStreamLease) release() {
	l.once.Do(func() {
		l.close()
		l.close = nil
		l.scope.mu.Lock()
		delete(l.scope.readers, l)
		l.scope.mu.Unlock()
	})
}

func (s *sessionStreamScope) stop() {
	s.mu.Lock()
	s.stopped = true
	readers := s.readers
	s.readers = nil
	s.mu.Unlock()
	for lease := range readers {
		lease.release()
	}
}

// trackSessionStream is called only after the framework creates its own
// independent history reader and configures automatic close. The original
// caller and callback readers have different ownership.
func trackSessionStream[M MessageType](ctx context.Context, event *TypedAgentEvent[M]) (context.Context, func()) {
	scope, _ := ctx.Value(sessionStreamScopeKey{}).(*sessionStreamScope)
	if scope == nil || !hasMessageOutput(event) {
		return nil, nil
	}
	mv := event.Output.MessageOutput
	if !mv.IsStreaming || mv.MessageStream == nil {
		return nil, nil
	}
	waitCtx, _ := ctx.Value(eventConsumerWaitContextKey{}).(context.Context)
	return waitCtx, scope.track(mv.MessageStream.Close)
}
