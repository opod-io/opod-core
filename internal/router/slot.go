package router

import "context"

// slot is the worker slot a request holds at the leader's admission gate. The
// router cannot import the gate, so the caller that took the slot leaves the
// two operations on the context (WithSlot).
//
// A request holds its slot only while a try of it may be running. While it
// waits to retry it runs nowhere: a slot kept through the wait is one the
// engine sits idle for and another request queues for. Sixteen requests in a
// 5 s wait held all nine places of an idle worker, and a chat that takes 0.1 s
// took 4.3 s (design-partner cell, 2026-12-25, PLAN T10.45); a gang admits
// fewer, so fewer waits block all its cards.
type slot struct {
	give func()
	take func(context.Context) bool
}

type slotKey struct{}

// WithSlot puts the slot the request holds on ctx. give returns it, and does
// nothing when it is already returned; take asks for one again, waits as any
// new request does, and says whether it got one. Both are called from the
// goroutine that called Chat or Embed, before that call returns.
func WithSlot(ctx context.Context, give func(), take func(context.Context) bool) context.Context {
	return context.WithValue(ctx, slotKey{}, slot{give: give, take: take})
}

// waitToRetry waits out the backoff before try number retry of a candidate,
// holding no slot meanwhile, and takes one again for the try. gated says the
// candidate is the model the slot was taken for: a fallback model runs on
// workers that slot does not count, so no slot is asked for again.
//
// last is what the previous try said. It comes back as the request's error,
// also when no slot came (noSlot: the model is not tried again): the caller
// hears its last try, not the gate. A caller that left in the meantime gets
// ctx's error instead.
func waitToRetry(ctx context.Context, retry, initialMS int, gated bool, last error) (noSlot bool, err error) {
	if initialMS <= 0 {
		return false, last // retried at once: there is no wait to give the slot back for
	}
	s, held := ctx.Value(slotKey{}).(slot)
	if held {
		s.give()
	}
	if err := waitBackoff(ctx, retry, initialMS); err != nil {
		return false, err
	}
	if held && gated {
		noSlot = !s.take(ctx)
	}
	if err := ctx.Err(); err != nil {
		return noSlot, err
	}
	return noSlot, last
}
