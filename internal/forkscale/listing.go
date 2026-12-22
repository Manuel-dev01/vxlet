package forkscale

import (
	"context"
	"sync"
	"time"

	"github.com/Manuel-dev01/vxlet/virtax-go/client"
)

// fresh is how old an answer may be that is given again.
const fresh = time.Second

// listing is a List of the API whose answer is shared: fifty pods that ask at one moment cost one call.
// What it gives is not to be changed.
type listing[T any] struct {
	ctx  context.Context // ends the calls
	call func(context.Context) ([]T, error)

	mu   sync.Mutex
	last *answer[T]
}

// answer is one call of a listing. Its items and error are there once done is closed.
type answer[T any] struct {
	began time.Time
	done  chan struct{}
	items []T
	err   error
}

func (a *answer[T]) isDone() bool {
	select {
	case <-a.done:
		return true
	default:
		return false
	}
}

func (l *listing[T]) get(ctx context.Context) ([]T, error) {
	l.mu.Lock()
	one := l.last
	if one == nil || one.isDone() && time.Since(one.began) > fresh {
		one = &answer[T]{began: time.Now(), done: make(chan struct{})}
		l.last = one
		go l.fill(one)
	}
	l.mu.Unlock()
	select {
	case <-one.done:
		return one.items, one.err
	case <-ctx.Done():
		return nil, client.FromError(ctx.Err())
	}
}

func (l *listing[T]) fill(one *answer[T]) {
	ctx, cancel := context.WithTimeout(l.ctx, callTime)
	defer cancel()
	one.items, one.err = l.call(ctx)
	if one.err != nil {
		l.mu.Lock()
		if l.last == one {
			l.last = nil // the next one asks again
		}
		l.mu.Unlock()
	}
	close(one.done)
}

// forget is for after a change: whoever asks from now on gets an answer that knows of it.
func (l *listing[T]) forget() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.last = nil
}

// peek is the last answer however old it is, without a call.
func (l *listing[T]) peek() []T {
	l.mu.Lock()
	one := l.last
	l.mu.Unlock()
	if one == nil || !one.isDone() || one.err != nil {
		return nil
	}
	return one.items
}
