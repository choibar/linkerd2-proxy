#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>

#include <doca_log.h>
#include <doca_aes_gcm.h>
#include <doca_comch_consumer.h>
#include <doca_dev.h>
#include <doca_dma.h>
#include <doca_dpa.h>
#include <doca_error.h>
#include <doca_pe.h>
#include <doca_sha.h>
#include <doca_version.h>

#include "buffer.h"
#include "common.h"
#include "comch_consumer.h"
#include "comch_msgq.h"
#include "comch_server.h"
#include "dma.h"
#include "object.h"
#include "dpa.h"
#include "dpa_common.h"
#include "dpa_mux.h"
#include "ring.h"
#include "peer_node.h"

struct dmesh_doca_probe_report {
	uint32_t device_count;
	int32_t devinfo_status;
	int32_t open_status;
	int32_t close_status;
	int32_t dma_status;
	int32_t aes_gcm_status;
	int32_t sha_status;
	int32_t dpa_status;
	char compile_version[32];
	char runtime_version[32];
	char first_device_pci[64];
};

// static void cleanup_comch(struct dmesh_doca_comch *handle)
// {
// 	if (handle == NULL)
// 		return;

// 	if (handle->objs.consumer != NULL)
// 		(void)doca_ctx_stop(doca_comch_consumer_as_ctx(handle->objs.consumer));

// 	while (handle->objs.consumer != NULL && handle->objs.consumer_pe != NULL) {
// 		enum doca_ctx_states state;
// 		doca_error_t result;

// 		(void)doca_pe_progress(handle->objs.consumer_pe);
// 		result = doca_ctx_get_state(doca_comch_consumer_as_ctx(handle->objs.consumer), &state);
// 		if (result != DOCA_SUCCESS || state == DOCA_CTX_STATE_IDLE)
// 			break;
// 	}

// 	clean_comch_consumer(handle->objs.consumer, handle->objs.consumer_pe);
// 	handle->objs.consumer = NULL;
// 	handle->objs.consumer_pe = NULL;

// 	if (handle->objs.consumer_mem != NULL) {
// 		clean_local_mem_bufs(handle->objs.consumer_mem);
// 		free(handle->objs.consumer_mem);
// 		handle->objs.consumer_mem = NULL;
// 	}

// 	cleanup_objects(&handle->objs);
// }

static void copy_str(char *dst, size_t dst_len, const char *src)
{
	if (dst == NULL || dst_len == 0)
		return;

	if (src == NULL)
		src = "";

	snprintf(dst, dst_len, "%s", src);
}

static void init_report(struct dmesh_doca_probe_report *report)
{
	memset(report, 0, sizeof(*report));
	report->devinfo_status = DOCA_ERROR_UNEXPECTED;
	report->open_status = DOCA_ERROR_NOT_FOUND;
	report->close_status = DOCA_SUCCESS;
	report->dma_status = DOCA_ERROR_NOT_FOUND;
	report->aes_gcm_status = DOCA_ERROR_NOT_FOUND;
	report->sha_status = DOCA_ERROR_NOT_FOUND;
	report->dpa_status = DOCA_ERROR_NOT_FOUND;
	copy_str(report->compile_version, sizeof(report->compile_version), doca_version());
	copy_str(report->runtime_version, sizeof(report->runtime_version), doca_version_runtime());
}

int32_t dmesh_doca_probe(struct dmesh_doca_probe_report *report)
{
	struct doca_devinfo **dev_list = NULL;
	struct doca_dev *dev = NULL;
	struct doca_dma *dma = NULL;
	struct doca_aes_gcm *aes_gcm = NULL;
	struct doca_sha *sha = NULL;
	struct doca_dpa *dpa = NULL;
	uint32_t nb_devs = 0;
	doca_error_t result;

	if (report == NULL)
		return DOCA_ERROR_INVALID_VALUE;

	init_report(report);

	result = doca_devinfo_create_list(&dev_list, &nb_devs);
	report->devinfo_status = result;
	report->device_count = nb_devs;
	if (result != DOCA_SUCCESS)
		return result;

	if (nb_devs == 0) {
		doca_devinfo_destroy_list(dev_list);
		return DOCA_ERROR_NOT_FOUND;
	}

	/* The device this proxy is configured for (LINKERD2_PROXY_DOCA_DEV_PCI_ADDR), not the
	 * list's first: on a shared DPU the first function may belong to another tenant. */
	uint32_t pick = 0;
	const char *want = getenv("LINKERD2_PROXY_DOCA_DEV_PCI_ADDR");
	if (want != NULL && *want != '\0') {
		uint8_t same = 0;
		for (pick = 0; pick < nb_devs; pick++)
			if (doca_devinfo_is_equal_pci_addr(dev_list[pick], want, &same) == DOCA_SUCCESS && same)
				break;
		if (pick == nb_devs) {
			doca_devinfo_destroy_list(dev_list);
			return DOCA_ERROR_NOT_FOUND;
		}
	}

	result = doca_devinfo_get_pci_addr_str(dev_list[pick], report->first_device_pci);
	if (result != DOCA_SUCCESS)
		copy_str(report->first_device_pci, sizeof(report->first_device_pci), "<unknown>");

	result = doca_dev_open(dev_list[pick], &dev);
	report->open_status = result;
	if (result != DOCA_SUCCESS) {
		doca_devinfo_destroy_list(dev_list);
		return result;
	}

	report->dma_status = doca_dma_create(dev, &dma);
	if (report->dma_status == DOCA_SUCCESS)
		doca_dma_destroy(dma);

	report->aes_gcm_status = doca_aes_gcm_create(dev, &aes_gcm);
	if (report->aes_gcm_status == DOCA_SUCCESS)
		doca_aes_gcm_destroy(aes_gcm);

	report->sha_status = doca_sha_create(dev, &sha);
	if (report->sha_status == DOCA_SUCCESS)
		doca_sha_destroy(sha);

	report->dpa_status = DMESH_DPA_CALL(doca_dpa_create(dev, &dpa));
	if (report->dpa_status == DOCA_SUCCESS)
		DMESH_DPA_CALL(doca_dpa_destroy(dpa));

	report->close_status = doca_dev_close(dev);
	doca_devinfo_destroy_list(dev_list);

	return DOCA_SUCCESS;
}

const char *dmesh_doca_error_name(int32_t error)
{
	return doca_error_get_name((doca_error_t)error);
}

const char *dmesh_doca_error_descr(int32_t error)
{
	return doca_error_get_descr((doca_error_t)error);
}

/*
 * ---------------------------------------------------------------------------
 * Data-path (consumer PE) accessors for the Rust AsyncFd driver.
 *
 * The consumer PE is created by the shared-infrastructure step of
 * dmesh_doca_ctrl_advance(), so these return DOCA_ERROR_BAD_STATE until the
 * first successful advance() call.
 * ---------------------------------------------------------------------------
 */

int32_t dmesh_doca_data_get_fd(struct objects *objs, int *out_fd)
{
	doca_notification_handle_t handle;
	doca_error_t result;

	if (objs == NULL || out_fd == NULL)
		return DOCA_ERROR_INVALID_VALUE;
	if (objs->consumer_pe == NULL)
		return DOCA_ERROR_BAD_STATE;

	if (objs->mux != NULL) {
		*out_fd = dmesh_dpa_mux_fd(objs);
		return DOCA_SUCCESS;
	}
	result = doca_pe_get_notification_handle(objs->consumer_pe, &handle);
	if (result != DOCA_SUCCESS)
		return result;

	*out_fd = (int)handle;
	return DOCA_SUCCESS;
}

int32_t dmesh_doca_data_arm(struct objects *objs)
{
	if (objs == NULL || objs->consumer_pe == NULL)
		return DOCA_ERROR_BAD_STATE;

	return objs->mux != NULL ? dmesh_dpa_mux_arm(objs) :
	       doca_pe_request_notification(objs->consumer_pe);
}

/* Clear the notification and progress the consumer PE up to `budget` events.
 * Returns the number of events processed via *out_drained (a full budget means
 * more work is pending and the caller should not sleep). */
int32_t dmesh_doca_data_clear_and_drain(struct objects *objs, int fd, int budget, int *out_drained)
{
	doca_error_t result;
	int drained = 0;

	if (objs == NULL || objs->consumer_pe == NULL || out_drained == NULL)
		return DOCA_ERROR_BAD_STATE;

	/* The mux fd is an epoll fan-in, not an SDK notification handle.
	 * PROGRESS_ALL arm clears each active PE before re-arming it. */
	result = objs->mux != NULL ? dmesh_dpa_mux_arm(objs) :
	         doca_pe_clear_notification(objs->consumer_pe, (doca_notification_handle_t)fd);
	if (result != DOCA_SUCCESS)
		return result;

	while (drained < budget && (objs->mux != NULL ? dmesh_dpa_mux_progress(objs) :
	                           doca_pe_progress(objs->consumer_pe)) != 0)
		drained++;

	*out_drained = drained;
	return DOCA_SUCCESS;
}

/* Progress without an explicit notification clear. Busy-poll needs no clear;
 * the Rust event driver uses PROGRESS_ALL, where request_notification clears
 * the previous notification on Linux. This also avoids the explicit-clear
 * crash previously observed after stopping a consumer context. */
int32_t dmesh_doca_data_drain_only(struct objects *objs, int budget, int *out_drained)
{
	int drained = 0;

	if (objs == NULL || objs->consumer_pe == NULL || out_drained == NULL)
		return DOCA_ERROR_BAD_STATE;

	while (drained < budget && (objs->mux != NULL ? dmesh_dpa_mux_progress(objs) :
	                           doca_pe_progress(objs->consumer_pe)) != 0)
		drained++;

	*out_drained = drained;
	return DOCA_SUCCESS;
}

/*
 * ---------------------------------------------------------------------------
 * Connection registry / stats introspection.
 * ---------------------------------------------------------------------------
 */


/* Teardown grave reaping is retired: conn teardown destroys everything
 * inline again (see comch_server.c). Kept as a no-op so the driver's call
 * site stays source-compatible. */
void dmesh_doca_reap_graves(struct objects *objs)
{
	(void)objs;
}

int32_t dmesh_doca_max_conns(void)
{
	return DMESH_MAX_CONNECTIONS;
}

/* Copy the flow identity (4-tuple + source workload) of a slot. The values
 * are meaningful once the slot's metadata message arrived (state >= 2). */
int32_t dmesh_doca_conn_flow_get(struct objects *objs, int32_t slot,
				 uint32_t *src_ip, uint16_t *src_port,
				 uint32_t *dst_ip, uint16_t *dst_port,
				 char *workload, int32_t workload_len)
{
	struct dmesh_flow_id *flow;

	if (objs == NULL || slot < 0 || slot >= DMESH_MAX_CONNECTIONS)
		return DOCA_ERROR_INVALID_VALUE;

	flow = &objs->conns[slot].flow;
	if (src_ip != NULL)
		*src_ip = flow->src_ip;
	if (src_port != NULL)
		*src_port = flow->src_port;
	if (dst_ip != NULL)
		*dst_ip = flow->dst_ip;
	if (dst_port != NULL)
		*dst_port = flow->dst_port;
	if (workload != NULL && workload_len > 0)
		snprintf(workload, (size_t)workload_len, "%s", flow->src_workload);
	return DOCA_SUCCESS;
}

/* Returns the enum dmesh_conn_state value of a slot, or -1 on bad input */
int32_t dmesh_doca_conn_state_get(struct objects *objs, int32_t slot)
{
	if (objs == NULL || slot < 0 || slot >= DMESH_MAX_CONNECTIONS)
		return -1;

	return (int32_t)objs->conns[slot].state;
}

/* Called only after the Rust IO mutex has excluded all staging readers/writers. */
int32_t dmesh_doca_conn_readers_detached(struct objects *objs, int32_t slot)
{
	return (int32_t)dmesh_flow_readers_detached(objs, slot);
}

void dmesh_doca_stats_get(struct objects *objs,
			  int64_t *sent, int64_t *recv, int64_t *recv_bytes,
			  int64_t *dma_pending, int64_t *dma_dropped)
{
	int64_t pending = 0, dropped = 0;
	int i;

	if (objs == NULL)
		return;

	for (i = 0; i < DMESH_MAX_CONNECTIONS; i++) {
		pending += objs->conns[i].dma_pending_cnt;
		dropped += objs->conns[i].dma_dropped_copies;
	}

	if (sent != NULL)
		*sent = (int64_t)objs->sent_msg_cnt;
	if (recv != NULL)
		*recv = (int64_t)objs->recv_msg_cnt;
	if (recv_bytes != NULL)
		*recv_bytes = (int64_t)objs->recv_bytes;
	if (dma_pending != NULL)
		*dma_pending = pending;
	if (dma_dropped != NULL)
		*dma_dropped = dropped;
}

/*
 * ---------------------------------------------------------------------------
 * Zero-copy recv: expose the staging buffer + completed-segment queue so the
 * Rust DmeshIo can read DMA'd bytes directly out of the mapped staging region,
 * without any extra copy on the DPU.
 * ---------------------------------------------------------------------------
 */

/* Base pointer + length of a connection's staging buffer (where the DPA DMAs
 * host bytes). Valid once the connection reached DMESH_CONN_RUNNING. */
int32_t dmesh_doca_conn_staging_base(struct objects *objs, int32_t slot,
				     const uint8_t **out_base, size_t *out_len)
{
	struct dmesh_conn *conn;

	if (objs == NULL || slot < 0 || slot >= DMESH_MAX_CONNECTIONS ||
	    out_base == NULL || out_len == NULL)
		return DOCA_ERROR_INVALID_VALUE;

	conn = &objs->conns[slot];
	if (conn->dma_buffer == NULL || conn->local_mmap == NULL)
		return DOCA_ERROR_BAD_STATE;

	*out_base = (const uint8_t *)conn->dma_buffer;
	*out_len = BUFFER_SIZE;
	return DOCA_SUCCESS;
}

/* Pop the next completed recv segment for a slot into (*out_pos, *out_len).
 * Returns DOCA_SUCCESS with a segment, DOCA_ERROR_SHUTDOWN at end of stream
 * (the host closed its sending half and every byte it sent was popped), or
 * DOCA_ERROR_EMPTY when none pending. Single-consumer: only the driver task
 * calls this. */
int32_t dmesh_doca_conn_recv_pop(struct objects *objs, int32_t slot,
				 uint32_t *out_pos, uint32_t *out_len)
{
	struct dmesh_conn *conn;
	struct dmesh_recv_seg *seg;

	if (objs == NULL || slot < 0 || slot >= DMESH_MAX_CONNECTIONS ||
	    out_pos == NULL || out_len == NULL)
		return DOCA_ERROR_INVALID_VALUE;

	conn = &objs->conns[slot];
	if (conn->recv_seg_cnt == 0) {
		/* Forward copies taken so far, one per descriptor: the flow's own
		 * thread counts them on its msgq, a mux flow on its ring. */
		uint64_t done = conn->mux ? conn->mux_received :
				conn->dpa_comch != NULL ? conn->dpa_comch->dma_completed : 0;
		return conn->host_shut && (conn->mux || conn->dpa_comch != NULL) &&
		       done >= conn->host_shut_descs ? DOCA_ERROR_SHUTDOWN : DOCA_ERROR_EMPTY;
	}

	seg = &conn->recv_segs[conn->recv_seg_head];
	*out_pos = seg->pos;
	*out_len = seg->len;
	conn->recv_seg_head = (conn->recv_seg_head + 1) % DMESH_RECV_SEG_MAX;
	conn->recv_seg_cnt--;
	return DOCA_SUCCESS;
}

/* Legacy no-op release hook. RX staging space is returned through
 * dmesh_doca_conn_update_dpu_rx_consumed_pos after full segment consumption. */
int32_t dmesh_doca_conn_recv_release(struct objects *objs, int32_t slot,
				     uint32_t pos, uint32_t len)
{
	(void)pos;
	(void)len;

	if (objs == NULL || slot < 0 || slot >= DMESH_MAX_CONNECTIONS)
		return DOCA_ERROR_INVALID_VALUE;

	return DOCA_SUCCESS;
}

/* Update the DPU RX consumed position the slot's DPA thread gates its staging
 * on. Called from the driver tick only after full segment consumption. A mux
 * flow's position is a store into ARM memory the DPA reads, made on every
 * change. A pool thread's lives in its TLS (dpa_thread_ctx.rx_consumed_pos);
 * releases smaller than DMESH_RX_CONSUMED_POS_BATCH are withheld to amortize
 * the synchronous h2d_memcpy, and the gate still has room for a descriptor and
 * a wrap's skipped tail. */
#define DMESH_RX_CONSUMED_POS_BATCH (64u * 1024u)
_Static_assert(DMESH_RX_CONSUMED_POS_BATCH + 2u * 8064u < BUFFER_SIZE,
               "consumed-position batching must leave room at the staging gate");

int32_t dmesh_doca_conn_update_dpu_rx_consumed_pos(struct objects *objs, int32_t slot, uint32_t pos)
{
	struct dmesh_conn *conn;
	struct dmesh_doca_dpa_thread *t;
	doca_error_t result;

	if (objs == NULL || slot < 0 || slot >= DMESH_MAX_CONNECTIONS)
		return DOCA_ERROR_INVALID_VALUE;
	conn = &objs->conns[slot];
	t = conn->dpa_thread;
	if (!conn->mux && (t == NULL || t->thread == NULL || t->local_storage == 0))
		return DOCA_ERROR_BAD_STATE;
	pos %= BUFFER_SIZE;
	if (pos == conn->rx_consumed_pos_published ||
	    (!conn->mux && (pos + BUFFER_SIZE - conn->rx_consumed_pos_published) % BUFFER_SIZE < DMESH_RX_CONSUMED_POS_BATCH))
		return DOCA_SUCCESS;
	if (conn->mux)
		result = dmesh_dpa_mux_rx_consumed(conn, pos);
	else
		result = DMESH_DPA_CALL(doca_dpa_h2d_memcpy(t->dpa, t->local_storage + offsetof(struct dpa_thread_ctx, rx_consumed_pos),
					   &pos, sizeof(pos)));
	if (result == DOCA_SUCCESS)
		conn->rx_consumed_pos_published = pos;
	return result;
}

/* Flow mode of a slot: DMESH_FLOW_MODE_BACKEND (1) for a backend provider,
 * DMESH_FLOW_MODE_CLIENT for a client flow. Negative doca_error_t on bad args. */
int32_t dmesh_doca_conn_mode_get(struct objects *objs, int32_t slot)
{
	if (objs == NULL || slot < 0 || slot >= DMESH_MAX_CONNECTIONS)
		return -(int32_t)DOCA_ERROR_INVALID_VALUE;
	return (int32_t)objs->conns[slot].flow.mode;
}

/* Report the connection's mapped tx_staging region so the Rust writer can copy
 * response bytes straight into it (write-side zero-copy). Usable length
 * reserves a 64B tail for the host cursor's shadow. Negative on bad state. */
int32_t dmesh_doca_conn_tx_staging(struct objects *objs, int32_t slot,
				   uintptr_t *out_base, size_t *out_len)
{
	struct dmesh_conn *conn;

	if (objs == NULL || slot < 0 || slot >= DMESH_MAX_CONNECTIONS ||
	    out_base == NULL || out_len == NULL)
		return -(int32_t)DOCA_ERROR_INVALID_VALUE;
	conn = &objs->conns[slot];
	if (conn->state != DMESH_CONN_RUNNING || conn->dma_closing ||
	    !conn->reverse_ready || conn->tx_staging == NULL || conn->tx_staging_len <= 64)
		return -(int32_t)DOCA_ERROR_BAD_STATE;   /* reverse path not ready yet */

	*out_base = (uintptr_t)conn->tx_staging;
	*out_len = conn->tx_staging_len - 64;
	return 0;
}

/* Worker-owned query: completion is independent of application RX release. */
int32_t dmesh_doca_conn_tx_completed(struct objects *objs, int32_t slot, uint64_t *bytes)
{
    if (!objs || slot < 0 || slot >= DMESH_MAX_CONNECTIONS)
        return DOCA_ERROR_INVALID_VALUE;
    return dmesh_dma_tx_completed(&objs->conns[slot], bytes);
}

/* Publish response bytes the Rust side already wrote into tx_staging at
 * [pos, pos+len) - NO memcpy: the worker's reverse DPA thread copies them to
 * the host. Returns bytes accepted (may be < len while the host's window or the
 * thread's ring is full; the driver retries), or a negative doca_error_t. The
 * range never crosses the staging wrap (the writer splits at the boundary and
 * calls again). */
int32_t dmesh_doca_conn_send_staged(struct objects *objs, int32_t slot,
				    uint32_t pos, uint32_t len)
{
	struct dmesh_conn *conn;
	size_t sent = 0;

	if (objs == NULL || slot < 0 || slot >= DMESH_MAX_CONNECTIONS)
		return -(int32_t)DOCA_ERROR_INVALID_VALUE;

	conn = &objs->conns[slot];

	if (!conn->reverse_ready || conn->tx_staging == NULL)
		return -(int32_t)DOCA_ERROR_BAD_STATE;   /* reverse path not ready yet */
	while (sent < len) {
		int r = dmesh_dma_push_staged(conn, pos + (uint32_t)sent, len - (uint32_t)sent);

		if (r < 0)
			return sent > 0 ? (int32_t)sent : (int32_t)r;
		if (r == 0)
			break;          /* window or ring full; retry later */
		sent += (size_t)r;
	}
	return (int32_t)sent;
}

/* The stack shut down its write half and every staged byte completed DMA. The
 * host reads end of stream after the last batch; the flow stays open for the
 * host's bytes until the host closes it. */
int32_t dmesh_doca_conn_shutdown(struct objects *objs, int32_t slot)
{
	struct dmesh_conn *conn;

	if (objs == NULL || slot < 0 || slot >= DMESH_MAX_CONNECTIONS)
		return -(int32_t)DOCA_ERROR_INVALID_VALUE;
	conn = &objs->conns[slot];
	if (conn->state != DMESH_CONN_RUNNING)
		return -(int32_t)DOCA_ERROR_NOT_SUPPORTED;
	conn->push_fin_requested = true;
	return dmesh_dma_push_fin(conn);
}

static pthread_once_t dmesh_log_once = PTHREAD_ONCE_INIT;
static doca_error_t dmesh_log_status;
static void dmesh_init_logging(void)
{
    struct doca_log_backend *sdk_log;
    dmesh_log_status = doca_log_backend_create_standard();
    if (dmesh_log_status != DOCA_SUCCESS) return;
    dmesh_log_status = doca_log_backend_create_with_file_sdk(stderr, &sdk_log);
    if (dmesh_log_status != DOCA_SUCCESS) return;
    dmesh_log_status = doca_log_backend_set_sdk_level(sdk_log, DOCA_LOG_LEVEL_WARNING);
}

int32_t dmesh_doca_init(const char *dev_pci_addr,
						  const char *rep_pci_addr,
						  const char *server_name,
						  struct objects **handle)
{

	struct objects *objs;
	doca_error_t result;

	fprintf(stderr, "[DMesh] Initializing DOCA objects with dev_pci_addr=%s, rep_pci_addr=%s, server_name=%s\n",
		dev_pci_addr, rep_pci_addr, server_name ? server_name : "<default>");

	if (dev_pci_addr == NULL || rep_pci_addr == NULL || handle == NULL)
		return DOCA_ERROR_INVALID_VALUE;

	if (server_name == NULL)
		server_name = "DPUMesh";

	*handle = NULL;

    pthread_once(&dmesh_log_once, dmesh_init_logging);
    if (dmesh_log_status != DOCA_SUCCESS) return dmesh_log_status;

	objs = calloc(1, sizeof(*objs));
	if (objs == NULL)
		return DOCA_ERROR_NO_MEMORY;
	/* Rust IO may be read by other runtimes; C close must await its ACK. */
	objs->external_readers = true;

	result = open_doca_device_with_pci(dev_pci_addr, NULL, &objs->dev);
	if (result != DOCA_SUCCESS)
		goto free_handle;

	fprintf(stderr, "Opened DOCA device %s\n", dev_pci_addr);

	/* "vhca:<id>" names one host function's representor (a host SF or VF
	 * reports its parent's PCI address). Only a control endpoint the group
	 * marks dedicated_function takes its sessions' identity from it. */
	if (strncmp(rep_pci_addr, "vhca:", 5) == 0) {
		char *end;
		unsigned long vhca = strtoul(rep_pci_addr + 5, &end, 10);
		if (*end || end == rep_pci_addr + 5 || vhca > UINT16_MAX) {
			result = DOCA_ERROR_INVALID_VALUE;
			goto cleanup_handle;
		}
		result = open_doca_device_rep_with_vhca(objs->dev, DOCA_DEVINFO_REP_FILTER_NET,
						       (uint16_t)vhca, &objs->rep_dev);
		objs->function_vhca = (uint16_t)vhca;
	} else {
		result = open_doca_device_rep_with_pci(objs->dev,
						       DOCA_DEVINFO_REP_FILTER_NET,
						       rep_pci_addr,
						       &objs->rep_dev);
	}
	if (result != DOCA_SUCCESS)
		goto cleanup_handle;

	fprintf(stderr, "Opened DOCA device rep %s\n", rep_pci_addr);

	/*
	 * Start the comch control-path server WITHOUT blocking on the host
	 * connection. start_comch_ctrl_path_server creates objs->pe itself and
	 * leaves objs->phase = SERVER_STARTED. The remaining worker init (consumer,
	 * DPA, mmap waits) is driven on-demand via the dmesh_doca_ctrl_* helpers
	 * (get_fd/arm/drain/clear_and_drain/advance), which the caller runs against
	 * the control PE notification fd.
	 */
	result = start_comch_ctrl_path_server(server_name, objs, true);
	if (result != DOCA_SUCCESS)
		goto cleanup_handle;

	fprintf(stderr, "Started DOCA comch server %s (awaiting host connection)\n", server_name);

	*handle = objs;
	return DOCA_SUCCESS;

cleanup_handle:
	if (cleanup_objects(objs) != DOCA_SUCCESS) return result;
free_handle:
	free(objs);
	return result;
}

void dmesh_doca_comch_destroy(struct objects *handle)
{
	if (handle == NULL)
		return;

    if (peer_node_worker_stop(handle->peer_worker)) {
        fprintf(stderr, "[DMesh] retaining worker with live peer connections/DMA\n");
        return;
    }

    if (!dmesh_dispatch_worker_stop_admission(handle)) {
        fprintf(stderr, "[DMesh] retaining worker with pending control commands\n");
        return;
    }

	/* A dropped driver cannot prove outstanding Rust references or failed DMA
	 * quiescence have retired. Retain the whole device domain on this void API. */
	if (dmesh_objects_have_live_flows(handle)) {
		fprintf(stderr, "[DMesh] retaining live flow resources after driver drop\n");
		return;
	}
    if (handle->mailbox) {
        dmesh_dispatch_worker_flush(handle);
        for (int i = 0; i < DMESH_MAX_CONNECTIONS; ++i)
            if (handle->conns[i].key.session_id) return;
    }
	for (int i = 0; i < DMESH_MAX_SESSIONS; ++i) {
		if (handle->sessions[i].occupied || handle->sessions[i].sends_pending) {
			fprintf(stderr, "[DMesh] retaining control session resources after driver drop\n");
			return;
		}
	}
	if (cleanup_objects(handle) != DOCA_SUCCESS) {
        fprintf(stderr, "[DMesh] retaining worker after incomplete cleanup\n");
        return;
    }
    dmesh_dispatch_worker_depart(handle);
	free(handle);
}

/* Existing Comch names remain control aliases. Each data worker opens its own
 * device reference and never owns a Comch server/control PE. */
static int peer_group_start(struct local_control_session *local_control, struct objects **workers,
                             size_t count, void **out)
{
    struct doca_dev *devices[128];
    for (size_t i = 0; i < count; ++i) devices[i] = workers[i]->dev;
    struct peer_node *node = NULL;
    int error = peer_node_new(local_control, devices, (unsigned)count,
                              dmesh_dispatch_listener_live, &node);
    *out = node;
    if (!error)
        for (size_t i = 0; i < count; ++i)
            workers[i]->peer_worker = peer_node_worker(node, (unsigned)i);
    return error;
}
static void peer_group_progress(void *node) { peer_node_control_progress(node); }
static void peer_group_load_publish(void *node,const struct dmesh_worker_load *w,size_t count,uint64_t period)
{ peer_node_load_publish(node,w,count,period); }
static bool peer_group_filter_workers(void *node,const struct dmesh_flow_spec *f,
                                      struct dmesh_worker_load *w,size_t count)
{ return peer_node_filter_workers(node,f,w,count); }
static int peer_group_free(void **node)
{
    struct peer_node *n = *node;
    int error = peer_node_free(&n);
    *node = n;
    return error;
}
static const struct dmesh_dispatch_peer_ops peer_group_ops = {
    .start = peer_group_start, .progress = peer_group_progress, .free = peer_group_free,
    .load_publish = peer_group_load_publish,
    .filter_workers = peer_group_filter_workers,
};

/* DMESH_FUNCTIONS: the dedicated host functions this DPU serves, one control
 * endpoint each: a comma list of vhca ids, or "host-sf" for every host SF
 * representor of dev (an SF the DPU created for itself, whose VUID carries
 * "EC", is not a host function). Unset: none. Returns the count, or -1. */
static int function_vhcas(const char *dev, uint16_t *vhcas, int max)
{
    const char *spec = getenv("DMESH_FUNCTIONS");
    if (!spec || !*spec)
        return 0;
    int n = 0;
    if (strcmp(spec, "host-sf") != 0) {
        for (const char *p = spec; *p; ) {
            char *end;
            unsigned long v = strtoul(p, &end, 10);
            if (end == p || v > UINT16_MAX || n == max || (*end && *end != ','))
                return -1;
            vhcas[n++] = (uint16_t)v;
            p = *end ? end + 1 : end;
        }
        return n;
    }
    struct doca_dev *local = NULL;
    struct doca_devinfo_rep **reps = NULL;
    uint32_t count = 0;
    if (open_doca_device_with_pci(dev, NULL, &local) != DOCA_SUCCESS)
        return -1;
    if (doca_devinfo_rep_create_list(local, DOCA_DEVINFO_REP_FILTER_NET, &reps, &count) != DOCA_SUCCESS) {
        doca_dev_close(local);
        return -1;
    }
    for (uint32_t i = 0; i < count && n < max; ++i) {
        enum doca_pci_func_type type;
        char vuid[DOCA_DEVINFO_REP_VUID_SIZE] = "";
        uint16_t vhca;
        if (doca_devinfo_rep_get_pci_func_type(reps[i], &type) == DOCA_SUCCESS &&
            type == DOCA_PCI_FUNC_TYPE_SF &&
            doca_devinfo_rep_get_vuid(reps[i], vuid, sizeof(vuid)) == DOCA_SUCCESS &&
            !strstr(vuid, "EC") &&
            doca_devinfo_rep_get_vhca_id(reps[i], &vhca) == DOCA_SUCCESS)
            vhcas[n++] = vhca;
    }
    doca_devinfo_rep_destroy_list(reps);
    doca_dev_close(local);
    return n;
}

int32_t dmesh_doca_group_init(const char *dev, const char *rep, const char *name,
                             uint32_t count, struct objects **out)
{
    if (!out || !count || count > 128) return DOCA_ERROR_INVALID_VALUE;
    static int peer_ops_set;
    if (!peer_ops_set) {
        if (dmesh_dispatcher_set_peer_ops(&peer_group_ops)) return DOCA_ERROR_INITIALIZATION;
        peer_ops_set = 1;
    }
    memset(out, 0, count * sizeof(*out));
    /* Declared before any goto fail: the cleanup walks them. */
    struct objects *functions[DMESH_MAX_FUNCTIONS] = {0};
    uint16_t vhcas[DMESH_MAX_FUNCTIONS];
    int nfunctions = 0;
    struct objects **controls = calloc(count, sizeof(*controls));
    if (!controls) return DOCA_ERROR_NO_MEMORY;
    doca_error_t result = DOCA_SUCCESS;
    for (uint32_t i = 0; i < count; ++i) {
        char alias[64];
        if (count == 1) snprintf(alias, sizeof(alias), "%s", name);
        else snprintf(alias, sizeof(alias), "DPUMesh%u", i);
        result = dmesh_doca_init(dev, rep, alias, &controls[i]);
        if (result != DOCA_SUCCESS) goto fail;
        out[i] = calloc(1, sizeof(*out[i]));
        if (!out[i]) { result = DOCA_ERROR_NO_MEMORY; goto fail; }
        out[i]->is_server = true;
        out[i]->external_readers = true;
        out[i]->worker_idx = (int)i;
        result = open_doca_device_with_pci(dev, NULL, &out[i]->dev);
        if (result != DOCA_SUCCESS) goto fail;
    }
    /* One control endpoint per dedicated function, on its representor, under
     * the name the host library dials by default. */
    nfunctions = function_vhcas(dev, vhcas, DMESH_MAX_FUNCTIONS);
    if (nfunctions < 0) { result = DOCA_ERROR_INVALID_VALUE; goto fail; }
    for (int i = 0; i < nfunctions; ++i) {
        char spec[16];
        snprintf(spec, sizeof(spec), "vhca:%u", vhcas[i]);
        result = dmesh_doca_init(dev, spec, "DPUMesh0", &functions[i]);
        if (result != DOCA_SUCCESS) goto fail;
        /* Before the dispatcher progresses its PE: no session is seen first. */
        functions[i]->dedicated_function = true;
    }
    if (nfunctions)
        fprintf(stderr, "[DMesh] serving %d dedicated host functions\n", nfunctions);
    struct dmesh_dispatcher *dispatcher = NULL;
    result = dmesh_dispatcher_start_functions(controls, out, count, functions,
                                              (size_t)(nfunctions > 0 ? nfunctions : 0), &dispatcher);
    if (result != DOCA_SUCCESS) goto fail;
    free(controls);
    return DOCA_SUCCESS;
fail:
    for (int i = 0; i < DMESH_MAX_FUNCTIONS; ++i)
        dmesh_doca_comch_destroy(functions[i]);
    for (uint32_t i = 0; i < count; ++i) {
        dmesh_doca_comch_destroy(controls[i]);
        dmesh_doca_comch_destroy(out[i]);
        out[i] = NULL;
    }
    free(controls);
    return result;
}

int32_t dmesh_doca_conn_identity(struct objects *o, int slot,
                                struct dmesh_flow_key *key, struct dmesh_flow_location *location)
{
    if (!o || slot < 0 || slot >= DMESH_MAX_CONNECTIONS || !key || !location)
        return DOCA_ERROR_INVALID_VALUE;
    *key = o->conns[slot].key;
    *location = o->conns[slot].location;
    if (!o->mailbox) location->worker = (uint32_t)o->worker_idx;
    return DOCA_SUCCESS;
}

/* Called only by the owning Rust Driver, enqueueing a control-plane request. */
int dmesh_doca_worker_id(struct objects *o) { return o->worker_idx; }
int dmesh_doca_request_backend(struct objects *o, uint32_t ip, uint16_t port)
{ return dmesh_dispatch_backend_request(o, ip, port); }

struct peer_node_worker *dmesh_doca_peer_worker(struct objects *o)
{ return o ? o->peer_worker : NULL; }
