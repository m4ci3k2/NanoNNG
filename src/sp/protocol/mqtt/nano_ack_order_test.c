//
// Tests for the ordered release of held PUBACKs (nano_ack_order.h).
//
// This software is supplied under the terms of the MIT License, a
// copy of which should be located in the distribution where this
// file was obtained (LICENSE.txt).  A copy of the license may also be
// found online at https://opensource.org/licenses/MIT.
//

#include "core/nng_impl.h"
#include "nano_ack_order.h"
#include <nuts.h>

#define MAXOUT 70000

static uint64_t g_out[MAXOUT];
static size_t   g_nout;

static void
emit(void *ctx, nni_msg *ack)
{
	NNI_ARG_UNUSED(ctx);
	// the ack message carries its sequence number in the body
	uint64_t seq;
	memcpy(&seq, nni_msg_body(ack), sizeof(seq));
	if (g_nout < MAXOUT) {
		g_out[g_nout++] = seq;
	}
	nni_msg_free(ack);
}

static nano_ack_token *
mk(nano_ack_order *o, bool ordered)
{
	nano_ack_token *t = nni_zalloc(sizeof(*t));
	NUTS_TRUE(t != NULL);
	t->ordered = ordered;
	t->seq     = nano_ack_order_assign(o);
	NUTS_TRUE(nni_msg_alloc(&t->ack, sizeof(uint64_t)) == 0);
	memcpy(nni_msg_body(t->ack), &t->seq, sizeof(uint64_t));
	return t;
}

void
test_ack_order_in_order(void)
{
	nano_ack_order o;
	memset(&o, 0, sizeof(o));
	g_nout = 0;
	for (int i = 0; i < 5; i++) {
		nano_ack_order_release(&o, mk(&o, true), emit, NULL);
	}
	NUTS_TRUE(g_nout == 5);
	for (size_t i = 0; i < g_nout; i++) {
		NUTS_TRUE(g_out[i] == i);
	}
	NUTS_TRUE(o.done == NULL && o.done_len == 0);
}

void
test_ack_order_out_of_order(void)
{
	nano_ack_order  o;
	nano_ack_token *t[6];
	memset(&o, 0, sizeof(o));
	g_nout = 0;
	for (int i = 0; i < 6; i++) {
		t[i] = mk(&o, true);
	}
	int order[] = { 3, 1, 5, 0, 2, 4 };
	for (int k = 0; k < 6; k++) {
		nano_ack_order_release(&o, t[order[k]], emit, NULL);
		if (k == 0 || k == 1 || k == 2) {
			NUTS_TRUE(g_nout == 0); // 0 has not been released yet
		}
	}
	NUTS_TRUE(g_nout == 6);
	for (size_t i = 0; i < g_nout; i++) {
		NUTS_TRUE(g_out[i] == i);
	}
	NUTS_TRUE(o.done == NULL && o.done_len == 0);
}

void
test_ack_order_unordered_mode(void)
{
	nano_ack_order  o;
	nano_ack_token *a, *b;
	memset(&o, 0, sizeof(o));
	g_nout = 0;
	a = mk(&o, false);
	b = mk(&o, false);
	nano_ack_order_release(&o, b, emit, NULL); // later one first, nothing waits
	nano_ack_order_release(&o, a, emit, NULL);
	NUTS_TRUE(g_nout == 2 && g_out[0] == 1 && g_out[1] == 0);
}

void
test_ack_order_wedged_head_is_bounded(void)
{
	nano_ack_order  o;
	nano_ack_token *head;
	memset(&o, 0, sizeof(o));
	g_nout = 0;
	head = mk(&o, true); // seq 0 never released for now
	for (size_t i = 1; i < NANO_ACK_DONE_MAX; i++) {
		nano_ack_order_release(&o, mk(&o, true), emit, NULL);
		NUTS_TRUE(o.done_len == i);
	}
	NUTS_TRUE(g_nout == 0);
	// one more fills the list: the backlog is sent, in order, and the list is empty again
	nano_ack_order_release(&o, mk(&o, true), emit, NULL);
	NUTS_TRUE(g_nout == NANO_ACK_DONE_MAX);
	for (size_t i = 0; i < g_nout; i++) {
		NUTS_TRUE(g_out[i] == i + 1);
	}
	NUTS_TRUE(o.done == NULL && o.done_len == 0);
	// the stuck head finally arrives: sent at once, not queued forever
	nano_ack_order_release(&o, head, emit, NULL);
	NUTS_TRUE(g_nout == NANO_ACK_DONE_MAX + 1 && g_out[g_nout - 1] == 0);
	NUTS_TRUE(o.done == NULL);
}

void
test_ack_order_fini_frees_waiting(void)
{
	nano_ack_order o;
	memset(&o, 0, sizeof(o));
	g_nout = 0;
	(void) mk(&o, true); // seq 0, never released: leaked on purpose, it is not in the list
	nano_ack_order_release(&o, mk(&o, true), emit, NULL);
	nano_ack_order_release(&o, mk(&o, true), emit, NULL);
	NUTS_TRUE(o.done_len == 2 && g_nout == 0);
	NUTS_TRUE(nano_ack_order_fini(&o) == 2);
	NUTS_TRUE(o.done == NULL && o.done_len == 0 && g_nout == 0);
}

NUTS_TESTS = {
	{ "ack order in order", test_ack_order_in_order },
	{ "ack order out of order", test_ack_order_out_of_order },
	{ "ack order unordered mode", test_ack_order_unordered_mode },
	{ "ack order wedged head is bounded", test_ack_order_wedged_head_is_bounded },
	{ "ack order fini frees waiting", test_ack_order_fini_frees_waiting },
	{ NULL, NULL },
};
