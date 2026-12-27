//
// Copyright 2024 NanoMQ Team, Inc. <jaylin@emqx.io>
//
// This software is supplied under the terms of the MIT License, a
// copy of which should be located in the distribution where this
// file was obtained (LICENSE.txt).  A copy of the license may also be
// found online at https://opensource.org/licenses/MIT.
//

#include "core/nng_impl.h"
#include "sqlite_handler.h"
#include "nng/protocol/mqtt/mqtt.h"
#include "nng/supplemental/sqlite/sqlite3.h"
#include "supplemental/mqtt/mqtt_msg.h"
#include "supplemental/mqtt/mqtt_qos_db_api.h"
#include "nng/protocol/mqtt/mqtt_parser.h"
#include "nng/mqtt/mqtt_client.h"

// MQTT client implementation.
//
// 1. MQTT client sockets have a single implicit dialer, and cannot
//    support creation of additional dialers or listeners.
// 2. Send sends PUBLISH messages.
// 3. Receive is used to receive published data from the server.

#define NNG_MQTT_SELF 0
#define NNG_MQTT_SELF_NAME "mqtt-client"
#define NNG_MQTT_PEER 0
#define NNG_MQTT_PEER_NAME "mqtt-server"

typedef struct mqtt_sock_s mqtt_sock_t;
typedef struct mqtt_pipe_s mqtt_pipe_t;
typedef struct mqtt_ctx_s  mqtt_ctx_t;

static void mqtt_sock_init(void *arg, nni_sock *sock);
static void mqtt_sock_fini(void *arg);
static void mqtt_sock_open(void *arg);
static void mqtt_sock_send(void *arg, nni_aio *aio);
static void mqtt_sock_recv(void *arg, nni_aio *aio);
static void mqtt_send_cb(void *arg);
static void mqtt_recv_cb(void *arg);
static void mqtt_timer_cb(void *arg);
#ifdef NNG_SUPP_SQLITE
static void mqtt_replay_free_prefetched(mqtt_sock_t *s);
#endif
static void mqtt_flush_cb(void *arg);

static int  mqtt_pipe_init(void *arg, nni_pipe *pipe, void *s);
static void mqtt_pipe_fini(void *arg);
static int  mqtt_pipe_start(void *arg);
static void mqtt_pipe_stop(void *arg);
static int  mqtt_pipe_close(void *arg);

static void mqtt_ctx_init(void *arg, void *sock);
static void mqtt_ctx_fini(void *arg);
static void mqtt_ctx_send(void *arg, nni_aio *aio);
static void mqtt_ctx_recv(void *arg, nni_aio *aio);
static void mqtt_cancel_send(nni_aio *aio, void *arg, int rv);

typedef nng_mqtt_packet_type packet_type_t;

#if defined(NNG_SUPP_SQLITE)
static void *mqtt_sock_get_sqlite_option(mqtt_sock_t *s);
#endif

// A mqtt_ctx_s is our per-ctx protocol private state.
struct mqtt_ctx_s {
	mqtt_sock_t * mqtt_sock;
	nni_aio *     saio; // send aio
	nni_aio *     raio; // recv aio
	nni_list_node sqnode;
	nni_list_node rqnode;
};

// A mqtt_pipe_s is our per-pipe protocol private structure.
struct mqtt_pipe_s {
	nni_atomic_bool closed;			// indicates mqtt connection status
	nni_pipe *      pipe;
	mqtt_sock_t *   mqtt_sock;

	nni_id_map      recv_unack;    // recv messages unacknowledged
	nni_aio         send_aio;      // send aio to the underlying transport
	nni_aio         recv_aio;      // recv aio to the underlying transport
	nni_aio         time_aio;      // timer aio to resend unack msg
	nni_lmq         recv_messages; // recv messages queue
	nni_lmq         send_messages; // send messages queue
	uint16_t        rid;           // index of resending packet id
	bool            busy;
	uint8_t         pingcnt;
	nni_msg        *pingmsg;
#ifdef NNG_HAVE_MQTT_BROKER
	conn_param *cparam;
#endif
};

// A mqtt_sock_s is our per-socket protocol private structure.
struct mqtt_sock_s {
	bool            retry_qos_0;	// define if flush QoS 0 msg to disk
	nni_mtx         mtx;    		// more fine grained mutual exclusion
	uint8_t         mqtt_ver;       // mqtt version.
	nni_atomic_bool closed;
	nni_atomic_int  next_packet_id; // next packet id to use
	nni_duration    retry;
	nni_duration    keepalive; // mqtt keepalive
	nni_duration    timeleft;  // left time to send next ping
	mqtt_ctx_t      master; // to which we delegate send/recv calls
	mqtt_pipe_t    *mqtt_pipe;
	nni_sock       *nsock;
	nni_list        recv_queue; // ctx pending to receive
	nni_list        send_queue; // ctx pending to send (only offline msg)
	reason_code     disconnect_code; // disconnect reason code
	property       *dis_prop;        // disconnect property
	nni_id_map      sent_unack;      // send messages unacknowledged
#ifdef NNG_SUPP_SQLITE
	nni_mqtt_sqlite_option *sqlite_opt;
	// streaming replay of the offline cache
	int64_t   rp_cursor;       // id of the last row handed out
	nni_msg  *rp_msgs[256];    // prefetched rows, not yet sent
	int64_t   rp_ids[256];
	int       rp_head;
	int       rp_count;
	int64_t  *rp_pid_row;      // [65536] packet id -> row id of an unacked replayed msg
	int       rp_inflight;
	int64_t   rp_del[256];     // acked rows waiting to be deleted
	int       rp_ndel;
	int       rp_live_run;     // live sends since the last replay send (fair scheduling)
	int64_t   rp_sending_row;  // QoS 0 row being written right now, deleted when the write completes
	nni_time  rp_progress;     // last time a replayed msg was sent or acked (stall detection)
	nni_time  rp_warn;         // rate limit for storage warnings
#endif
	// user defined option
	nni_aio  flush_aio;        // flush of the offline cache (ack-after-durable)
	nni_time retry_wait;
	uint8_t  timeout_backoff;
#ifdef NNG_ENABLE_STATS
	nni_stat_item st_rcv_max;
	nni_stat_item mqtt_reconnect;
	nni_stat_item msg_resend;
	nni_stat_item msg_send_drop;
	nni_stat_item msg_recv_drop;
#endif
};

/******************************************************************************
 *                              Sock Implementation                           *
 ******************************************************************************/

static void
mqttv5_sock_init(void *arg, nni_sock *sock)
{
	mqtt_sock_t *s = arg;
	mqtt_sock_init(arg, sock);
	s->mqtt_ver = MQTT_PROTOCOL_VERSION_v5;
}

static void
mqtt_sock_init(void *arg, nni_sock *sock)
{
	mqtt_sock_t *s = arg;

	nni_atomic_init_bool(&s->closed);
	nni_atomic_set_bool(&s->closed, false);
	nni_atomic_set(&s->next_packet_id, 1);
	nni_aio_init(&s->flush_aio, mqtt_flush_cb, s);

	// this is "semi random" start for request IDs.
	s->retry      = NNI_SECOND * 5;
	s->retry_wait = NNI_SECOND * 3;
	s->keepalive  = NNI_SECOND * 10; // default mqtt keepalive
	s->timeleft   = NNI_SECOND * 10;

	s->timeout_backoff = 1;
	s->nsock           = sock;

	nni_mtx_init(&s->mtx);
	mqtt_ctx_init(&s->master, s);

	s->mqtt_ver  = MQTT_PROTOCOL_VERSION_v311;
	s->mqtt_pipe = NULL;
	NNI_LIST_INIT(&s->recv_queue, mqtt_ctx_t, rqnode);
	NNI_LIST_INIT(&s->send_queue, mqtt_ctx_t, sqnode);

	nni_id_map_init(&s->sent_unack, 0x0000u, 0xffffu, true);

#ifdef NNG_ENABLE_STATS
	static const nni_stat_info mqtt_reconnect = {
		.si_name   = "mqtt_client_reconnect",
		.si_desc   = "MQTT reconnect times",
		.si_type   = NNG_STAT_COUNTER,
		.si_unit   = NNG_UNIT_EVENTS,
		.si_atomic = true,
	};
	nni_stat_init(&s->mqtt_reconnect, &mqtt_reconnect);
	static const nni_stat_info msg_resend = {
		.si_name   = "mqtt_msg_resend",
		.si_desc   = "MQTT message resend times",
		.si_type   = NNG_STAT_COUNTER,
		.si_unit   = NNG_UNIT_MESSAGES,
		.si_atomic = true,
	};
	nni_stat_init(&s->msg_resend, &msg_resend);
	static const nni_stat_info msg_send_drop = {
		.si_name   = "mqtt_msg_send_drop",
		.si_desc   = "uplink msg dropped",
		.si_type   = NNG_STAT_COUNTER,
		.si_unit   = NNG_UNIT_MESSAGES,
		.si_atomic = true,
	};
	nni_stat_init(&s->msg_send_drop, &msg_send_drop);
	static const nni_stat_info msg_recv_drop = {
		.si_name   = "mqtt_msg_recv_drop",
		.si_desc   = "downlink msg dropped",
		.si_type   = NNG_STAT_COUNTER,
		.si_unit   = NNG_UNIT_MESSAGES,
		.si_atomic = true,
	};
	nni_stat_init(&s->msg_recv_drop, &msg_recv_drop);
	nni_sock_add_stat(s->nsock, &s->mqtt_reconnect);
	nni_sock_add_stat(s->nsock, &s->msg_resend);
	nni_sock_add_stat(s->nsock, &s->msg_send_drop);
	nni_sock_add_stat(s->nsock, &s->msg_recv_drop);
#endif
}

static void
mqtt_sock_fini(void *arg)
{
	mqtt_sock_t *s = arg;
	nni_aio_stop(&s->flush_aio);
	nni_aio_fini(&s->flush_aio);
	nni_id_map_fini(&s->sent_unack);
#ifdef NNG_SUPP_SQLITE
	mqtt_replay_free_prefetched(s);
	if (s->rp_pid_row != NULL) {
		nni_free(s->rp_pid_row, 65536 * sizeof(int64_t));
		s->rp_pid_row = NULL;
	}
	// graceful stop: persist what is still staged in RAM
	if (sqlite_is_enabled(s->sqlite_opt) &&
	    !nni_lmq_empty(&s->sqlite_opt->offline_cache)) {
		sqlite_flush_offline_cache(s->sqlite_opt);
		if (!nni_lmq_empty(&s->sqlite_opt->offline_cache)) {
			log_error("offline cache: %zu staged messages could not be persisted at shutdown and are lost",
			    nni_lmq_len(&s->sqlite_opt->offline_cache));
		}
	}
	nni_mqtt_sqlite_db_fini(s->sqlite_opt);
	nng_mqtt_free_sqlite_opt(s->sqlite_opt);
#endif
	mqtt_ctx_fini(&s->master);

	nni_mtx_fini(&s->mtx);
}

// A held PUBACK waits for the next flush, so this tick is the latency floor of
// ack_after_durable. 1 ms: one commit per tick covers everything staged meanwhile.
#define MQTT_FLUSH_TICK_MS 1
// While ack_after_durable is off the timer has nothing to do: wake up rarely, so that it
// still notices the feature being switched on, at no measurable cost per socket.
#define MQTT_FLUSH_IDLE_TICK_MS 100

static void
mqtt_flush_cb(void *arg)
{
	mqtt_sock_t *s = arg;

	if (nni_aio_result(&s->flush_aio) != 0 || nni_atomic_get_bool(&s->closed)) {
		return;
	}
#if defined(NNG_SUPP_SQLITE)
	// Held PUBACKs are released when their messages are committed, so a half-empty
	// staging cache must not wait for the next message: flush it every tick.
	if (nng_nano_ack_after_durable()) {
		nni_mtx_lock(&s->mtx);
		nni_mqtt_sqlite_option *sq = mqtt_sock_get_sqlite_option(s);
		if (sqlite_is_enabled(sq) && !nni_lmq_empty(&sq->offline_cache)) {
			sqlite_flush_offline_cache(sq);
		}
		nni_mtx_unlock(&s->mtx);
		nni_sleep_aio(MQTT_FLUSH_TICK_MS, &s->flush_aio);
		return;
	}
#endif
	nni_sleep_aio(MQTT_FLUSH_IDLE_TICK_MS, &s->flush_aio);
}

static void
mqtt_sock_open(void *arg)
{
	mqtt_sock_t *s = arg;
	nni_sleep_aio(MQTT_FLUSH_IDLE_TICK_MS, &s->flush_aio);
}

static int
mqtt_sock_get_disconnect_prop(void *arg, void *v, size_t *szp, nni_opt_type t)
{
	mqtt_sock_t *s = arg;
	int          rv;

	nni_mtx_lock(&s->mtx);
	rv = nni_copyout_ptr(s->dis_prop, v, szp, t);
	nni_mtx_unlock(&s->mtx);
	return (rv);
}

static int
mqtt_sock_get_disconnect_code(void *arg, void *v, size_t *sz, nni_opt_type t)
{
	NNI_ARG_UNUSED(sz);
	mqtt_sock_t *s = arg;
	int          rv;

	nni_mtx_lock(&s->mtx);
	rv = nni_copyin_int(
	    v, &s->disconnect_code, sizeof(reason_code), 0, 256, t);
	nni_mtx_unlock(&s->mtx);
	return (rv);
}

#ifdef NNG_SUPP_SQLITE
static void *
mqtt_sock_get_sqlite_option(mqtt_sock_t *s)
{
	return (s->sqlite_opt);
}
#endif

static int
mqtt_sock_set_retry_interval(void *arg, const void *v, size_t sz, nni_opt_type t)
{
	mqtt_sock_t *s = arg;
	nni_duration    tmp;
	int rv;

	if ((rv = nni_copyin_ms(&tmp, v, sz, t)) == 0) {
		s->retry = tmp > 600000 ? 360000 : tmp;
	}
	return (rv);
}

static int
mqtt_sock_set_retry_wait(void *arg, const void *v, size_t sz, nni_opt_type t)
{
	mqtt_sock_t *s = arg;
	nni_time    tmp;
	int rv;

	if ((rv = nni_copyin_u64(&tmp, v, sz, t)) == 0) {
		s->retry_wait = tmp;
	}
	return (rv);
}

static int
mqtt_sock_set_retry_qos_0(void *arg, const void *v, size_t sz, nni_opt_type t)
{
	mqtt_sock_t *s = arg;
	bool tmp;
	int rv;

	if ((rv = nni_copyin_bool(&tmp, v, sz, t)) == 0) {
		s->retry_qos_0 = tmp;
	}
	return (rv);
}

static int
mqtt_sock_get_pipeid(void *arg, void *buf, size_t *szp, nni_type t)
{
	// For MQTT Client, only has one pipe
	mqtt_sock_t *s = arg;
	uint32_t     pid;
	if (s->mqtt_pipe == NULL) {
		pid = 0xffffffff;
		nni_copyout_u64(pid, buf, szp, t);
		return NNG_ECLOSED;
	}

	nni_pipe *npipe = s->mqtt_pipe->pipe;
	pid = nni_pipe_id(npipe);

	return (nni_copyout_u64(pid, buf, szp, t));
}
static int
mqtt_sock_set_sqlite_option(void *arg, const void *v, size_t sz, nni_opt_type t)
{
	NNI_ARG_UNUSED(sz);
#if defined(NNG_SUPP_SQLITE)
	mqtt_sock_t *s = arg;
	if (t == NNI_TYPE_POINTER) {
		nni_mtx_lock(&s->mtx);
		s->sqlite_opt = *(nni_mqtt_sqlite_option **) v;
		nni_mtx_unlock(&s->mtx);
		return (0);
	}
#else
	NNI_ARG_UNUSED(arg);
	NNI_ARG_UNUSED(v);
	NNI_ARG_UNUSED(t);
#endif
	return NNG_EUNREACHABLE;
}

static void
mqtt_sock_close(void *arg)
{
	mqtt_sock_t *s = arg;
	mqtt_ctx_t * ctx;
	nni_aio *    aio;
	nni_msg *    msg;

	nni_atomic_set_bool(&s->closed, true);
	// clean ctx queue when pipe was closed.
	while ((ctx = nni_list_first(&s->send_queue)) != NULL) {
		// Pipe was closed.  just push an error back to the
		// entire socket, because we only have one pipe
		nni_list_remove(&s->send_queue, ctx);
		aio       = ctx->saio;
		ctx->saio = NULL;
		msg       = nni_aio_get_msg(aio);
		nni_aio_set_msg(aio, NULL);
		nni_aio_finish_error(aio, NNG_ECLOSED);
		nni_msg_free(msg);
	}
	while ((ctx = nni_list_first(&s->recv_queue)) != NULL) {
		// Pipe was closed.  just push an error back to the
		// entire socket, because we only have one pipe
		nni_list_remove(&s->recv_queue, ctx);
		aio       = ctx->raio;
		ctx->raio = NULL;
		// there should be no msg waiting
		nni_aio_finish_error(aio, NNG_ECLOSED);
	}
	nni_id_map_foreach(&s->sent_unack, mqtt_close_unack_aio_cb);
}

static void
mqtt_sock_send(void *arg, nni_aio *aio)
{
	mqtt_sock_t *s = arg;
	mqtt_ctx_send(&s->master, aio);
}

static void
mqtt_sock_recv(void *arg, nni_aio *aio)
{
	mqtt_sock_t *s = arg;
	mqtt_ctx_recv(&s->master, aio);
}

/******************************************************************************
 *                              Pipe Implementation                           *
 ******************************************************************************/

static int
mqtt_pipe_init(void *arg, nni_pipe *pipe, void *s)
{
	mqtt_pipe_t *p = arg;

	nni_atomic_init_bool(&p->closed);
	nni_atomic_set_bool(&p->closed, true);
	p->pipe      = pipe;
	p->mqtt_sock = s;
	p->rid       = 1;
	p->pingcnt   = 0;
	p->pingmsg   = NULL;
	nni_msg_alloc(&p->pingmsg, 0);
	if (!p->pingmsg) {
		log_error("Error in create a pingmsg");
		return NNG_ENOMEM;
	} else {
		uint8_t buf[2];
		buf[0] = 0xC0;
		buf[1] = 0x00;
		nni_msg_header_append(p->pingmsg, buf, 2);
	}

	nni_aio_init(&p->send_aio, mqtt_send_cb, p);
	nni_aio_init(&p->recv_aio, mqtt_recv_cb, p);
	nni_aio_init(&p->time_aio, mqtt_timer_cb, p);
	// Packet IDs are 16 bits
	// We start at a random point, to minimize likelihood of
	// accidental collision across restarts.
	nni_id_map_init(&p->recv_unack, 0x0000u, 0xffffu, true);
	nni_lmq_init(&p->recv_messages, NNG_MAX_RECV_LMQ);
	nni_lmq_init(&p->send_messages, NNG_MAX_SEND_LMQ);
#ifdef NNG_HAVE_MQTT_BROKER
	p->cparam = NULL;
#endif

	return (0);
}

static void
mqtt_pipe_fini(void *arg)
{
	mqtt_pipe_t *p = arg;
	nni_msg *    msg;

	if ((msg = nni_aio_get_msg(&p->recv_aio)) != NULL) {
		nni_aio_set_msg(&p->recv_aio, NULL);
		nni_msg_free(msg);
	}
	if ((msg = nni_aio_get_prov_data(&p->recv_aio)) != NULL) {
		nni_aio_set_prov_data(&p->recv_aio, NULL);
		nni_msg_free(msg);
	}
	if ((msg = nni_aio_get_msg(&p->send_aio)) != NULL) {
		nni_aio_set_msg(&p->send_aio, NULL);
		nni_msg_free(msg);
#ifdef NNG_ENABLE_STATS
		nni_stat_inc(&p->mqtt_sock->msg_send_drop, 1);
#endif
	}

	if (p->pingmsg)
		nni_msg_free(p->pingmsg);

	nni_aio_fini(&p->send_aio);
	nni_aio_fini(&p->recv_aio);
	nni_aio_fini(&p->time_aio);

	nni_id_map_fini(&p->recv_unack);
	nni_lmq_fini(&p->recv_messages);
	nni_lmq_fini(&p->send_messages);
}

static inline int
mqtt_pipe_recv_msgq_putq(mqtt_pipe_t *p, nni_msg *msg)
{
	int rv = nni_lmq_put(&p->recv_messages, msg);
	if (rv != 0) {
		// resize to ensure we do not lost messages or just let it go?
		// add option to drop messages
		// if (0 !=
		//     nni_lmq_resize(&p->recv_messages,
		//         nni_lmq_len(&p->recv_messages) * 2)) {
		// 	// drop the message when no memory available
		// 	nni_msg_free(msg);
		// 	return;
		// }
		// nni_lmq_put(&p->recv_messages, msg);
		nni_msg_free(msg);
#ifdef NNG_ENABLE_STATS
		nni_stat_inc(&p->mqtt_sock->msg_recv_drop, 1);
#endif
	}
	return rv;
}


#if defined(NNG_SUPP_SQLITE)
/* Stage a message in the RAM part of the offline cache (flushed to SQLite in batches). A full
 * queue is flushed first; the message is only dropped if it still cannot be queued, which
 * means SQLite keeps failing and the RAM queue is full. */
static void
mqtt_offline_stage(nni_mqtt_sqlite_option *sq, nni_msg *msg)
{
	if (nni_lmq_put(&sq->offline_cache, msg) != 0) {
		sqlite_flush_offline_cache(sq);
		if (nni_lmq_put(&sq->offline_cache, msg) != 0) {
			log_error("offline cache: RAM queue full and SQLite not writable, message dropped");
			nni_msg_free(msg);
			return;
		}
	}
	if (nni_lmq_full(&sq->offline_cache)) {
		sqlite_flush_offline_cache(sq);
	}
}

/* ---- streaming replay of the SQLite offline cache (see patches/apply_replay_patch.py) ---- */
#define MQTT_REPLAY_BATCH    256 /* rows prefetched per SELECT */
#define MQTT_REPLAY_WINDOW   256 /* replayed QoS1 msgs in flight */
#define MQTT_REPLAY_DELBATCH 128 /* acked rows deleted per transaction */
#define MQTT_REPLAY_FAIR     16  /* live sends in a row before one replay send is tried */
#define MQTT_REPLAY_ACK_TIMEOUT (60 * NNI_SECOND) /* no PUBACK for this long: reconnect */

/* Delete the acked rows. All or nothing: on failure the ids stay pending and are tried again
 * with the next batch, so an acked message is never forgotten (at worst it is sent twice). */
static int
mqtt_replay_flush_del(mqtt_sock_t *s)
{
	nni_mqtt_sqlite_option *sqlite = mqtt_sock_get_sqlite_option(s);
	if (s->rp_ndel == 0) {
		return 0;
	}
	if (sqlite == NULL || sqlite->db == NULL) {
		return -1;
	}
	int rc = nni_mqtt_qos_db_remove_client_offline_msg_batch(
	    sqlite->db, s->rp_del, s->rp_ndel);
	if (rc != 0) {
		nni_time now = nni_clock();
		if (now - s->rp_warn > 10 * NNI_SECOND) {
			s->rp_warn = now;
			log_warn("offline cache: deleting %d acked rows failed (sqlite rc %d), will retry", s->rp_ndel, rc);
		}
		return rc;
	}
	s->rp_ndel = 0;
	return 0;
}

/* Remember an acked row for deletion. If the list is full and cannot be flushed the row is
 * simply left in the table: it will be sent again after the next reconnect (duplicate, no loss). */
static void
mqtt_replay_del_add(mqtt_sock_t *s, int64_t row)
{
	if (s->rp_ndel >= (int) (sizeof(s->rp_del) / sizeof(s->rp_del[0]))) {
		if (mqtt_replay_flush_del(s) != 0) {
			return;
		}
	}
	s->rp_del[s->rp_ndel++] = row;
	if (s->rp_ndel >= MQTT_REPLAY_DELBATCH) {
		(void) mqtt_replay_flush_del(s);
	}
}

/* Free the prefetched rows; they are still in the table. Also used by mqtt_sock_fini. */
static void
mqtt_replay_free_prefetched(mqtt_sock_t *s)
{
	while (s->rp_count > 0) {
		nni_msg_free(s->rp_msgs[s->rp_head]);
		s->rp_head++;
		s->rp_count--;
	}
	s->rp_head = 0;
}

/* Called with s->mtx held, when a pipe goes up or down. Rows that were sent but not
 * acknowledged are still in the DB, so they are sent again later (at-least-once). */
static void
mqtt_replay_reset(mqtt_sock_t *s)
{
	(void) mqtt_replay_flush_del(s);
	mqtt_replay_free_prefetched(s);
	s->rp_cursor      = 0;
	s->rp_inflight    = 0;
	s->rp_sending_row = 0;
	if (s->rp_pid_row != NULL) {
		memset(s->rp_pid_row, 0, 65536 * sizeof(int64_t));
	}
}

/* Hand the next cached message to the pipe. s->mtx held. Returns true if one was sent. */
static bool
mqtt_replay_send_next(mqtt_sock_t *s, mqtt_pipe_t *p)
{
	nni_mqtt_sqlite_option *sqlite = mqtt_sock_get_sqlite_option(s);
	nni_msg                *msg;
	int64_t                 row;
	uint16_t                pid = 0;
	uint8_t                 qos;

	if (p == NULL || p->busy || nni_atomic_get_bool(&p->closed) ||
	    !sqlite_is_enabled(sqlite) || sqlite->db == NULL) {
		return false;
	}
	if (s->rp_inflight >= MQTT_REPLAY_WINDOW) {
		return false;
	}
	if (s->rp_pid_row == NULL) {
		s->rp_pid_row = nni_zalloc(65536 * sizeof(int64_t));
		if (s->rp_pid_row == NULL) {
			return false;
		}
	}
again:
	if (s->rp_count == 0) {
		if (!nni_lmq_empty(&sqlite->offline_cache)) {
			sqlite_flush_offline_cache(sqlite);
		}
		s->rp_head = 0;
		for (int tries = 0; tries < 8 && s->rp_count == 0; tries++) {
			int64_t last = s->rp_cursor;
			int     cnt  = nni_mqtt_qos_db_get_client_offline_msg_batch(
                            sqlite->db, s->rp_cursor, sqlite->bridge_name,
                            MQTT_REPLAY_BATCH, s->rp_msgs, s->rp_ids, &last);
			if (cnt < 0) {
				// storage error: not the same as "cache empty", try again on the next event
				nni_time now = nni_clock();
				if (now - s->rp_warn > 10 * NNI_SECOND) {
					s->rp_warn = now;
					log_warn("offline cache: reading the next batch failed, will retry");
				}
				return false;
			}
			if (cnt > 0) {
				s->rp_count = cnt;
			} else if (last > s->rp_cursor) {
				s->rp_cursor = last; // only undecodable rows: skip past them (they stay in the table)
			} else {
				return false; // empty
			}
		}
		if (s->rp_count == 0) {
			return false;
		}
	}
	msg = s->rp_msgs[s->rp_head];
	row = s->rp_ids[s->rp_head];

	qos = nni_mqtt_msg_get_publish_qos(msg);
	if (qos == 2) {
		/* This client has no outbound QoS 2 state machine (PUBREC is dropped, no PUBREL is
		 * sent), so a replayed QoS 2 message could never complete: it would hold a window slot
		 * and force a reconnect every MQTT_REPLAY_ACK_TIMEOUT. Leave the row, say so, go on. */
		nni_time now = nni_clock();
		if (now - s->rp_warn > 10 * NNI_SECOND) {
			s->rp_warn = now;
			log_warn("offline cache: QoS 2 rows are not replayed by this client, skipped (left in the table)");
		}
		s->rp_head++;
		s->rp_count--;
		s->rp_cursor = row;
		nni_msg_free(msg);
		goto again;
	}
	if (qos > 0) {
		/* fresh packet id: not used by live traffic nor by another replayed msg */
		for (int tries = 0; tries < 65535; tries++) {
			uint16_t cand = mqtt_get_next_packet_id(&s->next_packet_id);
			if (cand != 0 && s->rp_pid_row[cand] == 0 &&
			    nni_id_get(&s->sent_unack, cand) == NULL) {
				pid = cand;
				break;
			}
		}
		if (pid == 0) {
			return false; /* try again later; msg stays prefetched */
		}
		/* patch the id inside the already-encoded body: topic len(2) topic id(2) ... */
		uint8_t *b = nni_msg_body(msg);
		size_t   l = nni_msg_len(msg);
		if (l < 2) {
			goto bad;
		}
		size_t tlen = ((size_t) b[0] << 8) | b[1];
		if (l < 2 + tlen + 2) {
			goto bad;
		}
		b[2 + tlen]     = (uint8_t) (pid >> 8);
		b[2 + tlen + 1] = (uint8_t) (pid & 0xff);
		nni_mqtt_msg_set_packet_id(msg, pid);
	}
	s->rp_head++;
	s->rp_count--;
	s->rp_cursor = row;
	if (qos > 0) {
		if (s->rp_inflight == 0) {
			s->rp_progress = nni_clock(); // the ack clock starts when the window was empty
		}
		s->rp_pid_row[pid] = row;
		s->rp_inflight++;
	} else {
		/* QoS 0 has no ack: the row may go only when the write has completed
		 * (mqtt_send_cb); a failed write leaves it in the table. */
		s->rp_sending_row = row;
	}
	nni_msg_set_timestamp(msg, nni_clock());
	p->busy = true;
	nni_aio_set_msg(&p->send_aio, msg);
	nni_pipe_send(p->pipe, &p->send_aio);
#ifdef NNG_ENABLE_STATS
	nni_stat_inc(&s->msg_resend, 1);
#endif
	return true;

bad:
	/* malformed body: skip it for this connection, leave the row and say so */
	log_warn("offline cache: row %lld has a malformed body, skipped (left in the table)", (long long) row);
	s->rp_head++;
	s->rp_count--;
	s->rp_cursor = row;
	nni_msg_free(msg);
	return false;
}

/* PUBACK (QoS 1) or PUBCOMP received. s->mtx held. Returns true if the id belonged to a
 * replayed message. The client does not implement the outbound QoS 2 exchange (PUBREC is
 * dropped, PUBCOMP is treated like PUBACK everywhere), replay follows the same convention. */
static bool
mqtt_replay_on_ack(mqtt_sock_t *s, uint16_t pid)
{
	int64_t row;
	if (s->rp_pid_row == NULL || (row = s->rp_pid_row[pid]) == 0) {
		return false;
	}
	s->rp_pid_row[pid] = 0;
	s->rp_inflight--;
	s->rp_progress = nni_clock();
	mqtt_replay_del_add(s, row);
	return true;
}
#endif

// Should be called with mutex lock hold. and it will unlock mtx.
// flag indicates if need to skip msg in sqlite 1: check sqlite 0: only aio
static inline void
mqtt_send_msg(nni_aio *aio, mqtt_ctx_t *arg)
{
	mqtt_ctx_t *     ctx   = arg;
	mqtt_sock_t *    s     = ctx->mqtt_sock;
	mqtt_pipe_t *    p     = s->mqtt_pipe;
	uint16_t         ptype = 0, packet_id = 0;
	uint8_t          qos   = 0;
	nni_msg *        msg   = NULL;
	nni_msg *        tmsg  = NULL;
	nni_aio *        taio  = NULL;
	bool             awaiting_ack = false;
	int              send_result = 0;

	if (p == NULL || nni_atomic_get_bool(&p->closed) || aio == NULL) {
		//pipe closed, should never gets here
		// sending msg on a closed pipe
		goto out;
	}
	msg = nni_aio_get_msg(aio);
	if (msg == NULL) {
		// cached msgs are replayed by mqtt_replay_send_next() (acked before deleted)
		goto out;
	}

	nni_msg_set_timestamp(msg, nni_clock());
	ptype = nni_mqtt_msg_get_packet_type(msg);
	switch (ptype) {
	case NNG_MQTT_CONNECT:
	case NNG_MQTT_PINGREQ:
	case NNG_MQTT_DISCONNECT:
		break;

	case NNG_MQTT_PUBLISH:
		qos = nni_mqtt_msg_get_publish_qos(msg);
		if (0 == qos) {
			break; // QoS 0 need no packet id
		}
		// FALLTHROUGH
	case NNG_MQTT_SUBSCRIBE:
	case NNG_MQTT_UNSUBSCRIBE:
		packet_id = nni_mqtt_msg_get_packet_id(msg);
		taio = nni_id_get(&s->sent_unack, packet_id);
		if (taio != NULL) {
			log_warn("Warning : msg %d lost due to "
			                "packetID duplicated!", packet_id);
			nni_id_remove(&s->sent_unack, packet_id);
			nni_aio_set_prov_data(taio, NULL);
			nni_msg_free(nni_aio_get_msg(taio));
#ifdef NNG_ENABLE_STATS
			nni_stat_inc(&s->msg_send_drop, 1);
#endif
			nni_aio_set_msg(taio, NULL);
			nni_aio_finish_error(taio, NNG_ECANCELED);
		}
		if (0 != nni_id_set(&s->sent_unack, packet_id, aio)) {
			log_warn("QoS aio caching failed. Proceed to send directly");
			send_result = NNG_ECANCELED;
		} else {
			int rv;
			if ((rv = nni_aio_schedule(aio, mqtt_cancel_send, s)) != 0) {
				log_warn("Cancel_Func scheduling failed, send abort!");
				nni_id_remove(&s->sent_unack, packet_id);
				if (ptype == NNG_MQTT_SUBSCRIBE) {
					nni_aio_set_msg(aio, msg);	// only preserve subscribe msg
				} else {
					nni_aio_set_msg(aio, NULL);
					nni_msg_free(msg);	// User need to realloc this msg again
				}
				nni_mtx_unlock(&s->mtx);
#ifdef NNG_ENABLE_STATS
				nni_stat_inc(&s->msg_send_drop, 1);
#endif
				if (ptype == NNG_MQTT_SUBSCRIBE)
					nni_aio_finish_error(aio, rv);
				else
					nni_aio_finish(aio, rv, 0);
				return;
			}
			// pass proto_data to cached aio, either it is freed in ack or in cancel
			nni_aio_set_prov_data(aio, nni_msg_get_proto_data(msg));
			nni_msg_clone(msg);
			awaiting_ack = true;
		}
		break;

	default:
		nni_mtx_unlock(&s->mtx);
		nni_aio_set_msg(aio, NULL);
		nni_msg_free(msg);
		log_warn("Malformed msg dropped!");
#ifdef NNG_ENABLE_STATS
		nni_stat_inc(&s->msg_send_drop, 1);
#endif
		nni_aio_finish_error(aio, NNG_EPROTO);
		return;
	}
	if (!awaiting_ack) {
		nni_aio_set_msg(aio, NULL);
	}
	if (!p->busy) {
		p->busy = true;
		nni_aio_set_msg(&p->send_aio, msg);
		nni_aio_bump_count(
		    aio, nni_msg_header_len(msg) + nni_msg_len(msg));
		nni_pipe_send(p->pipe, &p->send_aio);
		goto out;
	}
	if (s->retry_qos_0 || qos > 0) {
		if (nni_lmq_full(&p->send_messages)) {
			if (qos > 0 || ptype == NNG_MQTT_SUBSCRIBE ||
			    ptype == NNG_MQTT_UNSUBSCRIBE) {
				(void) nni_lmq_get(&p->send_messages, &tmsg);
#if defined(NNG_SUPP_SQLITE)
				{
					nni_mqtt_sqlite_option *sq = mqtt_sock_get_sqlite_option(s);
					if (sqlite_is_enabled(sq) &&
					    nni_mqtt_msg_get_packet_type(tmsg) == NNG_MQTT_PUBLISH &&
					    nni_mqtt_msg_get_publish_qos(tmsg) > 0) {
						// spill to disk, replayed later
						mqtt_offline_stage(sq, tmsg);
						tmsg = NULL;
					}
				}
#endif
				if (tmsg != NULL) {
					log_warn("Cached Message lost! pipe is busy and lmq is full\n");
					nni_msg_free(tmsg);
				}
#ifdef NNG_ENABLE_STATS
				nni_stat_inc(&s->msg_send_drop, 1);
				log_info("inflight window size %d",
					nng_lmq_len(&p->send_messages));
#endif
			} else {
#ifdef NNG_ENABLE_STATS
				nni_stat_inc(&s->msg_send_drop, 1);
#endif
				log_warn("QoS 0 Message lost due to full cache lmq");
			}
		}

		if (0 != nni_lmq_put(&p->send_messages, msg)) {
			nni_msg_free(msg);
#ifdef NNG_ENABLE_STATS
			nni_stat_inc(&s->msg_send_drop, 1);
#endif
			log_warn("Message lost while enqueing");
		}
	} else {
#ifdef NNG_ENABLE_STATS
		nni_stat_inc(&s->msg_send_drop, 1);
#endif
		nni_msg_free(msg);
		log_warn("QoS 0 message dropped due to pipe busy");
	}
out:
	nni_mtx_unlock(&s->mtx);
	if (!awaiting_ack && aio != NULL) {
		nni_aio_finish(aio, send_result, 0);
	}
	return;
}

static int
mqtt_pipe_start(void *arg)
{
	mqtt_pipe_t *p = arg;
	mqtt_sock_t *s = p->mqtt_sock;
	mqtt_ctx_t  *c = NULL;

	nni_mtx_lock(&s->mtx);
	nni_atomic_set_bool(&p->closed, false);
	s->mqtt_pipe       = p;
	s->disconnect_code = NNG_MQTT_SUCCESS;
	s->dis_prop        = NULL;
	p->busy			   = false;
#if defined(NNG_SUPP_SQLITE)
	mqtt_replay_reset(s);
#endif

	if ((c = nni_list_first(&s->send_queue)) != NULL) {
		nni_aio *aio = c->saio;
		nni_list_remove(&s->send_queue, c);
		c->saio = NULL;
		nni_pipe_recv(p->pipe, &p->recv_aio);
		mqtt_send_msg(aio, c);
		nni_sleep_aio(s->retry, &p->time_aio);
		return (0);
	}
	nni_pipe_recv(p->pipe, &p->recv_aio);
	nni_mtx_unlock(&s->mtx);
	// initiate the global resend timer
	nni_sleep_aio(s->retry, &p->time_aio);
#ifdef NNG_ENABLE_STATS
	nni_stat_inc(&s->mqtt_reconnect, 1);
#endif
	return (0);
}

static void
mqtt_pipe_stop(void *arg)
{
	mqtt_pipe_t *p = arg;
	nni_aio_stop(&p->send_aio);
	nni_aio_stop(&p->recv_aio);
	nni_aio_stop(&p->time_aio);
}

static int
mqtt_pipe_close(void *arg)
{
	mqtt_pipe_t *p = arg;
	mqtt_sock_t *s = p->mqtt_sock;

	nni_mtx_lock(&s->mtx);
	nni_atomic_set_bool(&p->closed, true);
	s->mqtt_pipe = NULL;
	nni_aio_close(&p->send_aio);
	nni_aio_close(&p->recv_aio);
	nni_aio_close(&p->time_aio);

#if defined(NNG_SUPP_SQLITE)
	mqtt_replay_reset(s);
	// flush to disk
	if (!nni_lmq_empty(&p->send_messages)) {
		log_info("cached msg into sqlite");
		sqlite_flush_lmq(
		    mqtt_sock_get_sqlite_option(s), &p->send_messages);
	}
#endif
	nni_lmq_flush(&p->send_messages);
#ifdef NNG_HAVE_MQTT_BROKER
	nni_aio     *user_aio;

	if (p->cparam == NULL) {
		nni_mtx_unlock(&s->mtx);
		return 0;
	}

	// Return disconnect event to broker, only when compiled with nanomq
	bool notified = false;
	mqtt_ctx_t *ctx;
	// event msg with retain flag, only for bridging
	nni_msg *tmsg = nano_msg_notify(p->cparam, SERVER_SHUTTING_DOWN, 1, false);
	if (tmsg != NULL) {
		nni_msg_set_cmd_type(tmsg, CMD_DISCONNECT_EV);
		// The one notification recipient owns this connection reference.
		conn_param_clone(p->cparam);
		nni_msg_set_conn_param(tmsg, p->cparam);
	}
	// return error to all receving aio
	// emulate disconnect notify msg as a normal publish
	while ((ctx = nni_list_first(&s->recv_queue)) != NULL) {
		nni_list_remove(&s->recv_queue, ctx);
		user_aio  = ctx->raio;
		ctx->raio = NULL;
		if (!notified && tmsg != NULL) {
			notified = true;
			nni_aio_set_msg(user_aio, tmsg);
			// Only one receiver owns the disconnect notification.
			nni_aio_finish_sync(user_aio, NNG_ECONNSHUT, 0);
		} else {
			// Error-only receivers must never borrow that message.
			nni_aio_set_msg(user_aio, NULL);
			nni_aio_finish_error(user_aio, NNG_ECLOSED);
		}
	}
	if (!notified && tmsg != NULL) {
		log_warn("disconnect msg of bridging is lost due to no ctx on receving");
		nni_msg_free(tmsg);
		conn_param_free(p->cparam);
	}
	// particular for NanoSDK in bridging
	nni_lmq_flush_cp(&p->recv_messages, true);
	nni_id_map_foreach(&p->recv_unack, mqtt_close_unack_msg_cb);
	// choose to preserve QoS msg state cross connections
	// nni_id_map_foreach(&s->sent_unack, mqtt_close_unack_aio_cb);
#endif
	nni_mtx_unlock(&s->mtx);

	return 0;
}

// Timer callback, we use it for retransmitting.
static void
mqtt_timer_cb(void *arg)
{
	mqtt_pipe_t *p = arg;
	mqtt_sock_t *s = p->mqtt_sock;

	if (nng_aio_result(&p->time_aio) != 0) {
		log_info("Timer aio error!");
		return;
	}
	nni_mtx_lock(&s->mtx);
	if (NULL == p || nni_atomic_get_bool(&p->closed)) {
		nni_mtx_unlock(&s->mtx);
		return;
	}

	if (p->pingcnt >= s->timeout_backoff) {	// expose it
		log_warn("MQTT Timeout and disconnect");
		nni_mtx_unlock(&s->mtx);
		s->disconnect_code = KEEP_ALIVE_TIMEOUT;
		nni_pipe_close(p->pipe);
		return;
	}

#if defined(NNG_SUPP_SQLITE)
	// A replayed message whose PUBACK never comes occupies a window slot for good. MQTT does not
	// retransmit on a live connection, so reconnect: the rows are still in the table.
	if (s->rp_inflight > 0 && nni_clock() - s->rp_progress > MQTT_REPLAY_ACK_TIMEOUT) {
		log_warn("offline cache: no PUBACK for replayed messages for %d s, reconnecting",
		    (int) (MQTT_REPLAY_ACK_TIMEOUT / NNI_SECOND));
		nni_mtx_unlock(&s->mtx);
		nni_pipe_close(p->pipe);
		return;
	}
#endif
	// Update left time to send pingreq
	s->timeleft -= s->retry;

	if (s->timeleft <= 0) {
		p->pingcnt ++;
		s->timeleft = s->keepalive;

		if (!p->busy && !nni_aio_busy(&p->send_aio) && p->pingmsg) {
			p->busy = true;
			// send pingreq
			nni_msg_clone(p->pingmsg);
			nni_aio_set_msg(&p->send_aio, p->pingmsg);
			log_debug("PROTOCOL: send PINGREQ");
			nni_pipe_send(p->pipe, &p->send_aio);
			nni_mtx_unlock(&s->mtx);
			log_debug("Send pingreq (sock%p)(%dms)", s, s->keepalive);
			nni_sleep_aio(s->retry, &p->time_aio);
			return;
		}
	}

	// start message resending
	nni_aio *taio = NULL;
	uint16_t pid;
	taio = nni_id_get_min(&s->sent_unack, &pid);
	if (taio != NULL) {
		uint16_t ptype;
		nni_msg *msg  = nni_aio_get_msg(taio);
		nni_time now  = nni_clock();
		nni_time time = now - nni_msg_get_timestamp(msg);
		if (time > s->retry_wait && msg != NULL) {
			ptype = nni_mqtt_msg_get_packet_type(msg);
			if (ptype == NNG_MQTT_PUBLISH) {		
				uint8_t *header = nni_msg_header(msg);
				*header |= 0X08;
			}
			log_debug("trying to resend QoS msg %d", pid);
			nni_msg_clone(msg);
#ifdef NNG_ENABLE_STATS
			nni_stat_inc(&s->msg_resend, 1);
#endif
			if (!p->busy) {
				p->busy = true;
				nni_aio_set_msg(&p->send_aio, msg);
				log_info("resending QoS msg %d", pid);
				nni_pipe_send(p->pipe, &p->send_aio);
				nni_msg_set_timestamp(msg, now);
				nni_mtx_unlock(&s->mtx);
				nni_sleep_aio(s->retry, &p->time_aio);
				return;
			} else {
				if (nni_lmq_put(&p->send_messages, msg) != 0) {
					log_info("%d resend canceld due to full lmq", pid);
					nni_msg_free(msg);
#ifdef NNG_ENABLE_STATS
					nni_stat_inc(&s->msg_send_drop, 1);
#endif
				}
			}
		}
	}
#if defined(NNG_SUPP_SQLITE)
	mqtt_replay_flush_del(s);
	(void) mqtt_replay_send_next(s, p);
#endif
	nni_mtx_unlock(&s->mtx);
	nni_sleep_aio(s->retry, &p->time_aio);
	return;
}

static void
mqtt_send_cb(void *arg)
{
	mqtt_pipe_t *p   = arg;
	mqtt_sock_t *s   = p->mqtt_sock;
	mqtt_ctx_t * c   = NULL;
	nni_msg *    msg = NULL;
	int          rv;

	if ((rv = nni_aio_result(&p->send_aio)) != 0) {
		// We failed to send... clean up and deal with it.
		nni_msg_free(nni_aio_get_msg(&p->send_aio));
#ifdef NNG_ENABLE_STATS
		nni_stat_inc(&s->msg_send_drop, 1);
#endif
		nni_aio_set_msg(&p->send_aio, NULL);
#if defined(NNG_SUPP_SQLITE)
		// a replayed QoS 0 row whose write failed stays in the table. Only the current pipe
		// owns rp_sending_row: a completion of an older pipe must not touch the new one's.
		nni_mtx_lock(&s->mtx);
		if (s->mqtt_pipe == p) {
			s->rp_sending_row = 0;
		}
		nni_mtx_unlock(&s->mtx);
#endif
		log_warn("MQTT client send error %d!", rv);
		if (s->disconnect_code == 0)
			s->disconnect_code = 0x8B;
		nni_pipe_close(p->pipe);
		return;
	}
	nni_mtx_lock(&s->mtx);
	if (s->mqtt_pipe != p || nni_atomic_get_bool(&s->closed) ||
	    nni_atomic_get_bool(&p->closed)) {
		// This occurs if the mqtt_pipe_close has been called.
		// In that case we don't want any more processing.
		nni_mtx_unlock(&s->mtx);
		return;
	}
	p->busy     = false;
#if defined(NNG_SUPP_SQLITE)
	// Here p is the current, open pipe (the stale-pipe return is above), so rp_sending_row was
	// set by a send on this pipe: a write completing after a close never reaches this point.
	if (s->rp_sending_row != 0) {
		// the QoS 0 write completed: the replayed row can go
		mqtt_replay_del_add(s, s->rp_sending_row);
		s->rp_sending_row = 0;
	}
#endif

#if defined(NNG_SUPP_SQLITE)
	// Fair scheduling: after MQTT_REPLAY_FAIR live sends in a row, one replay send goes first,
	// so continuous live traffic cannot starve the replay.
	if (s->rp_live_run >= MQTT_REPLAY_FAIR) {
		s->rp_live_run = 0;
		(void) mqtt_replay_send_next(s, p);
		if (p->busy) {
			nni_mtx_unlock(&s->mtx);
			return;
		}
	}
#endif
	// Check cached ctx in nni_list first
	// these ctxs are triggered before the pipe is established
	if ((c = nni_list_first(&s->send_queue)) != NULL) {
#if defined(NNG_SUPP_SQLITE)
		s->rp_live_run++;
#endif
		nni_aio *aio = c->saio;
		nni_list_remove(&s->send_queue, c);
		c->saio = NULL;
		mqtt_send_msg(aio, c);
		return;
	}
	if (nni_lmq_get(&p->send_messages, &msg) == 0) {
#if defined(NNG_SUPP_SQLITE)
		s->rp_live_run++;
#endif
		p->busy = true;
		nni_aio_set_msg(&p->send_aio, msg);
		nni_pipe_send(p->pipe, &p->send_aio);
		nni_mtx_unlock(&s->mtx);
		return;
	}
#if defined(NNG_SUPP_SQLITE)
	s->rp_live_run = 0;
	(void) mqtt_replay_send_next(s, p);
	if (p->busy) {
		nni_mtx_unlock(&s->mtx);
		return;
	}
#endif

	p->busy = false;
	nni_mtx_unlock(&s->mtx);
	return;
}

// The socket lock serializes acknowledgments with send cancellation.
static void
mqtt_finish_ack(mqtt_sock_t *s, uint16_t id, nni_aio *aio, nni_msg *reply)
{
	nni_id_remove(&s->sent_unack, id);
	nni_aio_set_prov_data(aio, NULL);
	nni_msg_free(nni_aio_get_msg(aio));
	nni_aio_set_msg(aio, reply);
	nni_aio_finish(aio, 0, 0);
}

// A complete PUBACK can reach us after pipe_close. The transport already
// validated the body. Resolve only the matching QoS 1 send, without
// restarting I/O or changing the state of a replacement pipe.
static bool
mqtt_finish_closed_puback(mqtt_sock_t *s, nni_msg *msg)
{
	uint16_t id;
	nni_aio *aio;
	nni_msg *sent;

	if (s->mqtt_pipe != NULL || nni_msg_header_len(msg) < 2 ||
	    *(uint8_t *) nni_msg_header(msg) != CMD_PUBACK ||
	    nni_msg_len(msg) < 2 ||
	    (s->mqtt_ver == MQTT_PROTOCOL_VERSION_v311 && nni_msg_len(msg) != 2)) {
		return (false);
	}
	NNI_GET16((uint8_t *) nni_msg_body(msg), id);
	if ((aio = nni_id_get(&s->sent_unack, id)) == NULL ||
	    (sent = nni_aio_get_msg(aio)) == NULL ||
	    nni_mqtt_msg_get_packet_type(sent) != NNG_MQTT_PUBLISH ||
	    nni_mqtt_msg_get_publish_qos(sent) != 1) {
		return (false);
	}
	mqtt_finish_ack(s, id, aio, NULL);
	return (true);
}

static void
mqtt_recv_cb(void *arg)
{
	int          rv;
	mqtt_pipe_t *p          = arg;
	mqtt_sock_t *s          = p->mqtt_sock;
	nni_aio     *user_aio   = NULL;
	nni_msg     *cached_msg = NULL;
	nni_msg     *msg	    = NULL;
	nni_msg     *ack_msg    = NULL;
	mqtt_ctx_t  *ctx;

	if ((rv = nni_aio_result(&p->recv_aio)) != 0) {
		log_warn("MQTT client recv error %d!", rv);
		s->disconnect_code = 0x8B; // TODO hardcode, Different with code in v5
		nni_pipe_close(p->pipe);
		return;
	}

	nni_mtx_lock(&s->mtx);
	msg = nni_aio_get_msg(&p->recv_aio);
	ack_msg = nni_aio_get_prov_data(&p->recv_aio);
	nni_aio_set_msg(&p->recv_aio, NULL);
	nni_aio_set_prov_data(&p->recv_aio, NULL);

	bool sock_closed = nni_atomic_get_bool(&s->closed);
	if (sock_closed || nni_atomic_get_bool(&p->closed)) {
		if (!sock_closed && msg != NULL && ack_msg == NULL &&
		    mqtt_finish_closed_puback(s, msg)) {
			nni_msg_free(msg);
			nni_mtx_unlock(&s->mtx);
			return;
		}
		if (msg) {
			nni_msg_free(msg);
#ifdef NNG_ENABLE_STATS
			nni_stat_inc(&s->msg_recv_drop, 1);
#endif
		}
		if (ack_msg) {
			nni_msg_free(ack_msg);
#ifdef NNG_ENABLE_STATS
			nni_stat_inc(&s->msg_send_drop, 1);
#endif
		}
		nni_mtx_unlock(&s->mtx);
		return;
	}

	if (ack_msg  != NULL) {
		if (!p->busy) {
			p->busy = true;
			nni_aio_set_msg(&p->send_aio, ack_msg);
			nni_pipe_send(p->pipe, &p->send_aio);
		} else {
			if (0 != nni_lmq_put(&p->send_messages, ack_msg)) {
				log_warn("Warning! ack msg lost due to busy socket");
				nni_msg_free(ack_msg);
#ifdef NNG_ENABLE_STATS
				nni_stat_inc(&s->msg_send_drop, 1);
#endif
			}
		}
	}
	nni_msg_set_pipe(msg, nni_pipe_id(p->pipe));
	nni_mqtt_msg_proto_data_alloc(msg);
	if (s->mqtt_ver == MQTT_PROTOCOL_VERSION_v311) {
		rv = nni_mqtt_msg_decode(msg);
		if (rv != MQTT_SUCCESS) {
			log_warn("MQTT client decode error %d!", rv);
			nni_mtx_unlock(&s->mtx);
#ifdef NNG_ENABLE_STATS
			nni_stat_inc(&s->msg_recv_drop, 1);
#endif
			nni_msg_free(msg);
			// close pipe directly, no DISCONNECT for MQTTv3.1.1
			nni_pipe_close(p->pipe);
			return;
		}
	} else if (s->mqtt_ver == MQTT_PROTOCOL_VERSION_v5) {
		if ((*(uint8_t *) nni_msg_header(msg) & 0xF0) == CMD_PUBLISH) {
			nni_msg_set_cmd_type(msg, CMD_PUBLISH_V5_RECV);
		}
		rv = nni_mqttv5_msg_decode(msg);
		if (rv != MQTT_SUCCESS) {
			// Msg should be clear if decode failed. We reuse it to send disconnect.
			// Or it would encode a malformed packet.
#ifdef NNG_ENABLE_STATS
			nni_stat_inc(&s->msg_recv_drop, 1);
#endif
			nni_mqtt_msg_set_packet_type(msg, NNG_MQTT_DISCONNECT);
			nni_mqtt_msg_set_disconnect_reason_code(msg, rv);
			nni_mqtt_msg_set_disconnect_property(msg, NULL);
			// Composed a disconnect msg
			if ((rv = nni_mqttv5_msg_encode(msg)) != MQTT_SUCCESS) {
				log_error("Error in encoding disconnect.\n");
				nni_msg_free(msg);
				nni_mtx_unlock(&s->mtx);
				nni_pipe_close(p->pipe);
				return;
			}
			if (!p->busy) {
				p->busy = true;
				nni_aio_set_msg(&p->send_aio, msg);
				nni_pipe_send(p->pipe, &p->send_aio);
				nni_mtx_unlock(&s->mtx);
				return;
			}
			if (nni_lmq_full(&p->send_messages)) {
				nni_msg *tmsg;
				(void) nni_lmq_get(&p->send_messages, &tmsg);
				nni_msg_free(tmsg);
			}
			if (0 != nni_lmq_put(&p->send_messages, msg)) {
				nni_msg_free(msg);
				log_warn("Warning! DISCONNECT msg lost due to busy socket");
			}
			nni_mtx_unlock(&s->mtx);
			return;
		}
	} else {
		rv = PROTOCOL_ERROR;
		log_error("Invalid mqtt version");
		nni_mtx_unlock(&s->mtx);
		nni_msg_free(msg);
		// close pipe directly
		nni_pipe_close(p->pipe);
		return;
	}

	packet_type_t packet_type = nni_mqtt_msg_get_packet_type(msg);
	int32_t       packet_id;
	uint8_t       qos;

#ifdef NNG_HAVE_MQTT_BROKER
	if (p->cparam == NULL && packet_type != NNG_MQTT_CONNACK) {
		log_warn("Malicious action from remote broker! \
				  CONNACK shall always be the first packet.");
		nni_mtx_unlock(&s->mtx);
		nni_msg_free(msg);
		// close pipe directly
		nni_pipe_close(p->pipe);
		return;
	}
#endif
	// schedule another receive
	nni_pipe_recv(p->pipe, &p->recv_aio);

	// state transitions
	switch (packet_type) {
	case NNG_MQTT_CONNACK:
		// return CONNACK to APP when working with broker
#ifdef NNG_HAVE_MQTT_BROKER
		nng_msg_set_cmd_type(msg, CMD_CONNACK);
		p->cparam = nni_msg_get_conn_param(msg);
		// add connack msg to app layer only for notify in broker bridge
		if (p->cparam != NULL) {
			// Get IPv4 ADDR of client
			nng_sockaddr addr;
			uint8_t     *arr;
			nng_pipe     nng_pipe;
			nng_pipe.id = nni_pipe_id(p->pipe);

			// Set keepalive
			s->keepalive = conn_param_get_keepalive(p->cparam) * 1000;
			s->timeleft  = s->keepalive;

			rv = nng_pipe_get_addr(
			    nng_pipe, NNG_OPT_REMADDR, &addr);
			arr = (uint8_t *) &addr.s_in.sa_addr;

			if (arr == NULL) {
				log_warn("Fail to get IP addr from client pipe!");
			} else {
				sprintf(p->cparam->ip_addr_v4,
				    "%d.%d.%d.%d", arr[0], arr[1], arr[2],
				    arr[3]);
				log_debug("client connected! addr [%s] port [%d]\n",
				    p->cparam->ip_addr_v4, addr.s_in.sa_port);
			}

			nni_mqtt_msg_set_packet_type(msg, NNG_MQTT_CONNACK);
			//TODO is it neccessary??
			if (s->mqtt_ver == MQTT_PROTOCOL_VERSION_v311) {
				rv = nni_mqtt_msg_encode(msg);
			} else if (s->mqtt_ver == MQTT_PROTOCOL_VERSION_v5) {
				rv = nni_mqttv5_msg_encode(msg);
			} else {
				rv = PROTOCOL_ERROR;
				log_error("Invalid mqtt version");
			}

			if (rv != MQTT_SUCCESS) {
				log_error("Error in encoding CONNACK.\n");
			}
			conn_param_clone(p->cparam);
			if ((ctx = nni_list_first(&s->recv_queue)) == NULL) {
				// No one waiting to receive yet, putting msg into lmq
				if (mqtt_pipe_recv_msgq_putq(p, msg) != 0)
					conn_param_free(p->cparam);
				nni_mtx_unlock(&s->mtx);
				log_warn("Warning: no ctx found! CONNACK lost! plz create more ctxs!");
				return;
			}
			nni_list_remove(&s->recv_queue, ctx);
			user_aio  = ctx->raio;
			ctx->raio = NULL;
			nni_aio_set_msg(user_aio, msg);
			nni_aio_finish(user_aio, 0, 0);
			nni_mtx_unlock(&s->mtx);
			return;
		}
#endif
		nni_mtx_unlock(&s->mtx);
		return;
	case NNG_MQTT_PUBACK:
		// we have received a PUBACK, successful delivery of a QoS 1
		// FALLTHROUGH
	case NNG_MQTT_PUBCOMP:
		// we have received a PUBCOMP, successful delivery of a QoS 2
		// FALLTHROUGH
	case NNG_MQTT_SUBACK:
		// we have received a SUBACK, successful subscription
		// FALLTHROUGH
	case NNG_MQTT_UNSUBACK:
		p->pingcnt = 0;
		s->timeleft = s->keepalive;
		// we have received a UNSUBACK, successful unsubscription
		packet_id  = nni_mqtt_msg_get_packet_id(msg);
		p->rid ++;
#if defined(NNG_SUPP_SQLITE)
		if ((packet_type == NNG_MQTT_PUBACK || packet_type == NNG_MQTT_PUBCOMP) &&
		    mqtt_replay_on_ack(s, (uint16_t) packet_id)) {
			nni_msg_free(msg);
			(void) mqtt_replay_send_next(s, p); // keep the replay going
			break;
		}
#endif
		user_aio = nni_id_get(&s->sent_unack, packet_id);
		if (user_aio != NULL) {
			nni_msg *reply = NULL;
			if (packet_type == NNG_MQTT_SUBACK ||
			    packet_type == NNG_MQTT_UNSUBACK) {
				reply = msg;
				msg   = NULL;
			}
			mqtt_finish_ack(s, packet_id, user_aio, reply);
			user_aio = NULL;
		} else
			log_warn("QoS msg ack failed %d", packet_id);
		nni_msg_free(msg);
		break;

	case NNG_MQTT_PINGRESP:
		// free msg
		nni_msg_free(msg);
		p->pingcnt = 0;
		s->timeleft = s->keepalive;
		nni_mtx_unlock(&s->mtx);
		return;

	case NNG_MQTT_PUBREC:
		nni_mtx_unlock(&s->mtx);
		nni_msg_free(msg);
		return;

	case NNG_MQTT_PUBREL:
		packet_id  = nni_mqtt_msg_get_pubrel_packet_id(msg);
		cached_msg = nni_id_get(&p->recv_unack, packet_id);
		nni_msg_free(msg);
		if (cached_msg == NULL) {
			log_warn("ERROR! packet id %d not found\n", packet_id);
			break;
		}
		nni_id_remove(&p->recv_unack, packet_id);
		// return msg to user APP
		if ((ctx = nni_list_first(&s->recv_queue)) == NULL) {
			// No one waiting to receive yet, putting msg
			// into lmq
			if (mqtt_pipe_recv_msgq_putq(p, cached_msg) != 0) {
#ifdef NNG_HAVE_MQTT_BROKER
				conn_param_free(p->cparam);
#endif
				log_warn("ERROR: no ctx found! msg queue full! QoS2 msg lost!");
			}
			nni_mtx_unlock(&s->mtx);
			return;
		}

		nni_list_remove(&s->recv_queue, ctx);
		user_aio  = ctx->raio;
		ctx->raio = NULL;
		nni_aio_set_msg(user_aio, cached_msg);
		nni_aio_finish(user_aio, 0, 0);
		nni_mtx_unlock(&s->mtx);
		return;

	case NNG_MQTT_PUBLISH:
		// we have received a PUBLISH
		qos = nni_mqtt_msg_get_publish_qos(msg);
		if (qos > 0) {
			// reset ping state
			p->pingcnt = 0;
			s->timeleft = s->keepalive;
		}
#ifdef NNG_HAVE_MQTT_BROKER
		// clone for bridging, bind to lmq.
		conn_param_clone(p->cparam);
#endif
		nng_msg_set_cmd_type(msg, CMD_PUBLISH);
		if (2 > qos) {
			// QoS 0, successful receipt
			// QoS 1, the transport handled sending a PUBACK
			if ((ctx = nni_list_first(&s->recv_queue)) == NULL) {
				// No one waiting to receive yet, putting msg into lmq
				if (mqtt_pipe_recv_msgq_putq(p, msg) != 0) {
#ifdef NNG_HAVE_MQTT_BROKER
					conn_param_free(p->cparam);
					log_warn("Warning: no ctx found!! PUB msg lost!");
#endif
				}
				nni_mtx_unlock(&s->mtx);
				return;
			}
			nni_list_remove(&s->recv_queue, ctx);
			user_aio  = ctx->raio;
			ctx->raio = NULL;
			nni_aio_set_msg(user_aio, msg);
			nni_aio_finish(user_aio, 0, 0);
			nni_mtx_unlock(&s->mtx);
			return;
		} else {
			packet_id = nni_mqtt_msg_get_publish_packet_id(msg);
			if ((cached_msg = nni_id_get(
			         &p->recv_unack, packet_id)) != NULL) {
				// packetid already exists.
				// sth wrong with the broker replace old with new
				log_error("packet id %d duplicates, old msg lost", packet_id);
				nni_msg_free(cached_msg);
#ifdef NNG_HAVE_MQTT_BROKER
				conn_param_free(p->cparam);
#endif
#ifdef NNG_ENABLE_STATS
				nni_stat_inc(&s->msg_recv_drop, 1);
#endif
			}
			nni_id_set(&p->recv_unack, packet_id, msg);
		}
		break;
	case NNG_MQTT_DISCONNECT:
		if (s->mqtt_ver == MQTT_PROTOCOL_VERSION_v311) {
			s->disconnect_code = NORMAL_DISCONNECTION;
		} else if (s->mqtt_ver == MQTT_PROTOCOL_VERSION_v5) {
			s->disconnect_code = *(uint8_t *)nni_msg_body(msg);
		} else {
			log_error("Invalid mqtt version");
		}
		nni_msg_free(msg);
		nni_mtx_unlock(&s->mtx);
		nni_pipe_close(p->pipe);
		return;
	default:
		// unexpected packet type, server misbehaviour
		nni_mtx_unlock(&s->mtx);
		if (s->mqtt_ver == MQTT_PROTOCOL_VERSION_v311) {
			s->disconnect_code = PROTOCOL_ERROR;
		} else if (s->mqtt_ver == MQTT_PROTOCOL_VERSION_v5) {
			s->disconnect_code = MALFORMED_PACKET;
		} else {
			log_error("Invalid mqtt version");
		}
		nni_msg_free(msg);
#ifdef NNG_ENABLE_STATS
		nni_stat_inc(&s->msg_recv_drop, 1);
#endif
		nni_pipe_close(p->pipe);
		return;
	}
	if (user_aio) {
		nni_aio_finish(user_aio, 0, 0);
	}
	nni_mtx_unlock(&s->mtx);

	return;
}

/******************************************************************************
 *                           Context Implementation                           *
 ******************************************************************************/

static void
mqtt_ctx_init(void *arg, void *sock)
{
	mqtt_ctx_t * ctx = arg;
	mqtt_sock_t *s   = sock;

	ctx->mqtt_sock = s;
	ctx->raio      = NULL;
	ctx->saio      = NULL;
	NNI_LIST_NODE_INIT(&ctx->sqnode);
	NNI_LIST_NODE_INIT(&ctx->rqnode);
}

static void
mqtt_ctx_fini(void *arg)
{
	mqtt_ctx_t * ctx = arg;
	mqtt_sock_t *s   = ctx->mqtt_sock;
	nni_aio *    aio;

	nni_mtx_lock(&s->mtx);
	if (nni_list_active(&s->send_queue, ctx)) {
		if ((aio = ctx->saio) != NULL) {
			ctx->saio = NULL;
			nni_list_remove(&s->send_queue, ctx);
			nni_aio_finish_error(aio, NNG_ECLOSED);
		}
	} else if (nni_list_active(&s->recv_queue, ctx)) {
		if ((aio = ctx->raio) != NULL) {
			ctx->raio = NULL;
			nni_list_remove(&s->recv_queue, ctx);
			nni_aio_finish_error(aio, NNG_ECLOSED);
		}
	}
	nni_mtx_unlock(&s->mtx);
}


static void
mqtt_cancel_send(nni_aio *aio, void *arg, int rv)
{
	uint16_t             packet_id = 1;
	nni_aio             *taio      = NULL;
	nni_msg             *tmsg      = NULL;
	mqtt_sock_t         *s         = arg;
	nni_mqtt_proto_data *proto_data;

	NNI_ARG_UNUSED(rv);
	nni_mtx_lock(&s->mtx);
	// This callback was registered for sent_unack. A queued ctx may
	// already belong to a different send on the same socket.
	proto_data = nni_aio_get_prov_data(aio);
	if (proto_data) {
		uint8_t type = proto_data->fixed_header.common.packet_type;
		if (type == NNG_MQTT_PUBLISH)
			packet_id = proto_data->var_header.publish.packet_id;
		else if (type == NNG_MQTT_SUBSCRIBE)
			packet_id = proto_data->var_header.subscribe.packet_id;
		else if (type == NNG_MQTT_UNSUBSCRIBE)
			packet_id = proto_data->var_header.unsubscribe.packet_id;
		taio = nni_id_get(&s->sent_unack, packet_id);
		if (taio == aio) {
			log_warn("Warning : aio %p QoS action of msg %d is canceled due to "
							"timeout!", taio,  packet_id);
			if (nni_id_remove(&s->sent_unack, packet_id) != 0)
				log_error("canceling aio from sent_unack failed!");
			tmsg = nni_aio_get_msg(taio);
#if defined(NNG_SUPP_SQLITE)
			nni_mqtt_sqlite_option *sqlite =
				mqtt_sock_get_sqlite_option(s);
			if (sqlite_is_enabled(sqlite)) {
				nni_msg_clone(tmsg);
				mqtt_offline_stage(sqlite, tmsg);
				// assuming no one use SQLite built-in but disable it?
			} else {
#ifdef NNG_ENABLE_STATS
				nni_stat_inc(&s->msg_send_drop, 1);
#endif
			}
#else
#ifdef NNG_ENABLE_STATS
			nni_stat_inc(&s->msg_send_drop, 1);
#endif
#endif
			nni_msg_free(tmsg);
			nni_aio_set_msg(taio, NULL);
			nni_aio_set_prov_data(taio, NULL);
			nni_aio_finish_error(aio, NNG_ECANCELED);
		} else {
			log_error("canceling wrong aio!");
		}
	} else {
		log_error("canceling failed!");
	}
	nni_mtx_unlock(&s->mtx);
}

static void
mqtt_ctx_send(void *arg, nni_aio *aio)
{
	int          rv;
	mqtt_ctx_t * ctx = arg;
	mqtt_sock_t *s   = ctx->mqtt_sock;
	mqtt_pipe_t *p;
	nni_msg     *msg;
	uint8_t      qos = 0;
	uint16_t     packet_id;

	if (nni_aio_begin(aio) != 0) {
		return;
	}

	if (nni_atomic_get_bool(&s->closed)) {
		nni_aio_finish_error(aio, NNG_ECLOSED);
		return;
	}

	nni_mtx_lock(&s->mtx);
	msg   = nni_aio_get_msg(aio);
	if (msg == NULL) {
		nni_mtx_unlock(&s->mtx);
		nni_aio_set_msg(aio, NULL);
		nni_aio_finish_error(aio, NNG_EPROTO);
		return;
	}
	//set pid
	nng_mqtt_packet_type ptype = nni_mqtt_msg_get_packet_type(msg);
	switch (ptype)
	{
	case NNG_MQTT_PUBLISH:
		qos = nni_mqtt_msg_get_publish_qos(msg);
		if (qos == 0) {
			break;
		}
		// fall through
	case NNG_MQTT_SUBSCRIBE:
	case NNG_MQTT_UNSUBSCRIBE:
		packet_id = mqtt_get_next_packet_id(&s->next_packet_id);
#if defined(NNG_SUPP_SQLITE)
		// ids held by an unacked replayed message are not free. At most MQTT_REPLAY_WINDOW ids
		// are reserved, so a free one is always found well within the 65535 tries.
		for (int t = 0; t < 65535 && s->rp_pid_row != NULL && s->rp_pid_row[packet_id] != 0; t++) {
			packet_id = mqtt_get_next_packet_id(&s->next_packet_id);
		}
#endif
		nni_mqtt_msg_set_packet_id(msg, packet_id);
		break;
	default:
		break;
	}
	// check return
	if (s->mqtt_ver == MQTT_PROTOCOL_VERSION_v311) {
		rv = nni_mqtt_msg_encode(msg);
	} else if (s->mqtt_ver == MQTT_PROTOCOL_VERSION_v5) {
		rv = nni_mqttv5_msg_encode(msg);
	} else {
		log_error("Invalid mqtt version");
		rv = PROTOCOL_ERROR;
	}
	if (rv != MQTT_SUCCESS) {
		nni_mtx_unlock(&s->mtx);
		log_error("MQTT client encoding msg failed%d!", rv);
		nni_msg_free(msg);
#ifdef NNG_ENABLE_STATS
		nni_stat_inc(&s->msg_send_drop, 1);
#endif
		nni_aio_set_msg(aio, NULL);
		nni_aio_finish_error(aio, NNG_EPROTO);
		return;
	}
	p = s->mqtt_pipe;
	if (p == NULL) {
		// connection is lost or not established yet
#if defined(NNG_SUPP_SQLITE)
		nni_mqtt_sqlite_option *sqlite =
		    mqtt_sock_get_sqlite_option(s);
		if (sqlite_is_enabled(sqlite)
				&& (qos > 0 || s->retry_qos_0)) {
			// the msg order is exactly as same as the ctx
			// in send_queue
			mqtt_offline_stage(sqlite, msg);
			nni_mtx_unlock(&s->mtx);
			nni_aio_set_msg(aio, NULL);
			nni_aio_finish_error(aio, NNG_ECLOSED);
			return;
		}
#endif
		if (!nni_list_active(&s->send_queue, ctx)) {
			// cache ctx
			ctx->saio = aio;
			nni_list_append(&s->send_queue, ctx);
			nni_mtx_unlock(&s->mtx);
			log_warn("client sending msg while disconnected! cached");
		} else {
			nni_msg_free(msg);
			nni_mtx_unlock(&s->mtx);
#ifdef NNG_ENABLE_STATS
			nni_stat_inc(&s->msg_send_drop, 1);
#endif
			nni_aio_set_msg(aio, NULL);
			nni_aio_finish_error(aio, NNG_EAGAIN);
			log_warn("ctx is already cached! drop msg");
			log_info("Commercial ver assures you no msg lost!");
		}
		return;
	}
	mqtt_send_msg(aio, ctx);
	log_trace("client sending msg now");
	return;
}

static void
mqtt_ctx_recv(void *arg, nni_aio *aio)
{
	mqtt_ctx_t  *ctx = arg;
	mqtt_sock_t *s   = ctx->mqtt_sock;
	mqtt_pipe_t *p;
	nni_msg     *msg = NULL;

	if (nni_aio_begin(aio) != 0) {
		log_error("aio begin failed");
		return;
	}

	nni_mtx_lock(&s->mtx);
	p = s->mqtt_pipe;
	if (p == NULL) {
		goto wait;
	}
	if (nni_atomic_get_bool(&s->closed) ||
	    nni_atomic_get_bool(&p->closed)) {
		nni_mtx_unlock(&s->mtx);
		nni_aio_finish_error(aio, NNG_ECLOSED);
		return;
	}

	if (nni_lmq_get(&p->recv_messages, &msg) == 0) {
		nni_aio_set_msg(aio, msg);
		nni_mtx_unlock(&s->mtx);
		// let user gets a quick reply
		nni_aio_finish(aio, 0, nni_msg_len(msg));
		return;
	}

	// no open pipe or msg waiting
wait:
	if (ctx->raio != NULL) {
		nni_mtx_unlock(&s->mtx);
		log_error("ERROR! former aio not finished!");
		nni_aio_finish_error(aio, NNG_ESTATE);
		return;
	}
	ctx->raio = aio;
	nni_list_append(&s->recv_queue, ctx);
	nni_mtx_unlock(&s->mtx);
	return;
}

static nni_proto_pipe_ops mqtt_pipe_ops = {
	.pipe_size  = sizeof(mqtt_pipe_t),
	.pipe_init  = mqtt_pipe_init,
	.pipe_fini  = mqtt_pipe_fini,
	.pipe_start = mqtt_pipe_start,
	.pipe_close = mqtt_pipe_close,
	.pipe_stop  = mqtt_pipe_stop,
};

static nni_option mqtt_ctx_options[] = {
	{
	    .o_name = NULL,
	},
};

static nni_proto_ctx_ops mqtt_ctx_ops = {
	.ctx_size    = sizeof(mqtt_ctx_t),
	.ctx_init    = mqtt_ctx_init,
	.ctx_fini    = mqtt_ctx_fini,
	.ctx_recv    = mqtt_ctx_recv,
	.ctx_send    = mqtt_ctx_send,
	.ctx_options = mqtt_ctx_options,
};

static nni_option mqtt_sock_options[] = {
	{
	    .o_name = NNG_OPT_MQTT_DISCONNECT_REASON,
	    .o_get  = mqtt_sock_get_disconnect_code,
	},
	{
	    .o_name = NNG_OPT_MQTT_DISCONNECT_PROPERTY,
	    .o_get  = mqtt_sock_get_disconnect_prop,
	},
	{
	    .o_name = NNG_OPT_MQTT_RETRY_INTERVAL,
	    .o_set  = mqtt_sock_set_retry_interval,
	},
	{
	    .o_name = NNG_OPT_MQTT_RETRY_WAIT_TIME,
	    .o_set  = mqtt_sock_set_retry_wait,
	},
	{
	    .o_name = NNG_OPT_MQTT_RETRY_QOS_0,
	    .o_set  = mqtt_sock_set_retry_qos_0,
	},
	{
	    .o_name = NNG_OPT_MQTT_SQLITE,
	    .o_set  = mqtt_sock_set_sqlite_option,
	},
	{
	    .o_name = NNG_OPT_MQTT_CLIENT_PIPEID,
	    .o_get  = mqtt_sock_get_pipeid,
	},
	// terminate list
	{
	    .o_name = NULL,
	},
};

static nni_proto_sock_ops mqtt_sock_ops = {
	.sock_size    = sizeof(mqtt_sock_t),
	.sock_init    = mqtt_sock_init,
	.sock_fini    = mqtt_sock_fini,
	.sock_open    = mqtt_sock_open,
	.sock_close   = mqtt_sock_close,
	.sock_options = mqtt_sock_options,
	.sock_send    = mqtt_sock_send,
	.sock_recv    = mqtt_sock_recv,
};

static nni_proto_sock_ops mqttv5_sock_ops = {
	.sock_size    = sizeof(mqtt_sock_t),
	.sock_init    = mqttv5_sock_init,
	.sock_fini    = mqtt_sock_fini,
	.sock_open    = mqtt_sock_open,
	.sock_close   = mqtt_sock_close,
	.sock_options = mqtt_sock_options,
	.sock_send    = mqtt_sock_send,
	.sock_recv    = mqtt_sock_recv,
};

static nni_proto mqtt_proto = {
	.proto_version  = NNI_PROTOCOL_VERSION,
	.proto_self     = { NNG_MQTT_SELF, NNG_MQTT_SELF_NAME },
	.proto_peer     = { NNG_MQTT_PEER, NNG_MQTT_PEER_NAME },
	.proto_flags    = NNI_PROTO_FLAG_SNDRCV,
	.proto_sock_ops = &mqtt_sock_ops,
	.proto_pipe_ops = &mqtt_pipe_ops,
	.proto_ctx_ops  = &mqtt_ctx_ops,
};

static nni_proto mqttv5_proto = {
	.proto_version  = NNI_PROTOCOL_VERSION,
	.proto_self     = { NNG_MQTT_SELF, NNG_MQTT_SELF_NAME },
	.proto_peer     = { NNG_MQTT_PEER, NNG_MQTT_PEER_NAME },
	.proto_flags    = NNI_PROTO_FLAG_SNDRCV,
	.proto_sock_ops = &mqttv5_sock_ops,
	.proto_pipe_ops = &mqtt_pipe_ops,
	.proto_ctx_ops  = &mqtt_ctx_ops,
};

int
nng_mqtt_client_open(nng_socket *sock)
{
	return (nni_proto_open(sock, &mqtt_proto));
}

int
nng_mqttv5_client_open(nng_socket *sock)
{
	return (nni_proto_open(sock, &mqttv5_proto));
}
