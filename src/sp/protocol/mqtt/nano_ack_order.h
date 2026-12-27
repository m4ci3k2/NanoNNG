//
// Ordered release of held PUBACKs (persist-before-ack), see nmq_mqtt.c.
// Kept in a header with no pipe or socket dependency so that it can be unit tested.
//
// This software is supplied under the terms of the MIT License, a
// copy of which should be located in the distribution where this
// file was obtained (LICENSE.txt).  A copy of the license may also be
// found online at https://opensource.org/licenses/MIT.
//

#ifndef NANO_ACK_ORDER_H
#define NANO_ACK_ORDER_H

#include "core/nng_impl.h"

struct nano_sock;

typedef struct nano_ack_token {
	nni_atomic_int         refs;
	struct nano_sock      *s;
	uint32_t               pipe_id;
	uint64_t               seq;     // per-pipe arrival order
	bool                   ordered; // send only after all earlier PUBACKs of the pipe
	nni_msg               *ack;
	struct nano_ack_token *next;
} nano_ack_token;

// Out-of-order releases wait in a list sorted by sequence. Normally it has 0-2 entries; it
// only grows if the head of the line is stuck (a bridged copy that never becomes durable), and
// then it is bounded: at NANO_ACK_DONE_MAX entries ordering is given up for the backlog (the
// waiting acks are sent in order, the stuck one is sent whenever it arrives). A PUBACK sent
// late or out of order is harmless; an unbounded list or a PUBACK never sent is not.
#define NANO_ACK_DONE_MAX 65536

typedef struct {
	uint64_t        assign;   // next sequence number to hand out
	uint64_t        next;     // next sequence number to send
	nano_ack_token *done;     // released ahead of their turn, sorted by seq
	size_t          done_len;
} nano_ack_order;

typedef void (*nano_ack_emit_fn)(void *ctx, nni_msg *ack);

static inline uint64_t
nano_ack_order_assign(nano_ack_order *o)
{
	return o->assign++;
}

static inline void
nano_ack_order_pop_ready(nano_ack_order *o, nano_ack_emit_fn emit, void *ctx)
{
	while (o->done != NULL && o->done->seq == o->next) {
		nano_ack_token *n = o->done;
		o->done           = n->next;
		o->done_len--;
		o->next++;
		emit(ctx, n->ack);
		nni_free(n, sizeof(*n));
	}
}

// Takes ownership of t (frees it, hands t->ack to emit, or keeps it in the list).
static inline void
nano_ack_order_release(
    nano_ack_order *o, nano_ack_token *t, nano_ack_emit_fn emit, void *ctx)
{
	if (!t->ordered || t->seq < o->next) {
		// unordered mode, or the stuck head arriving after the backlog was drained
		emit(ctx, t->ack);
		nni_free(t, sizeof(*t));
		return;
	}
	if (t->seq == o->next) {
		o->next++;
		emit(ctx, t->ack);
		nni_free(t, sizeof(*t));
		nano_ack_order_pop_ready(o, emit, ctx);
		return;
	}
	nano_ack_token **pp = &o->done;
	while (*pp != NULL && (*pp)->seq < t->seq) {
		pp = &(*pp)->next;
	}
	t->next = *pp;
	*pp     = t;
	o->done_len++;
	if (o->done_len >= NANO_ACK_DONE_MAX) {
		// the head is wedged: send what is waiting, in order, and stop waiting for it
		while (o->done != NULL) {
			nano_ack_token *n = o->done;
			o->done           = n->next;
			o->done_len--;
			o->next = n->seq + 1;
			emit(ctx, n->ack);
			nni_free(n, sizeof(*n));
		}
	}
}

// The pipe is gone: acks that can no longer be sent are dropped; the publisher resends.
// Returns how many were dropped.
static inline size_t
nano_ack_order_fini(nano_ack_order *o)
{
	size_t n_dropped = 0;
	while (o->done != NULL) {
		nano_ack_token *n = o->done;
		o->done           = n->next;
		nni_msg_free(n->ack);
		nni_free(n, sizeof(*n));
		n_dropped++;
	}
	o->done_len = 0;
	return n_dropped;
}

#endif
