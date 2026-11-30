#include "lc_api_internal.h"

int lc_acquire(lc_client *client, const lc_acquire_req *req, lc_lease **out,
               lc_error *error) {
  return client->acquire(client, req, out, error);
}

int lc_acquire_for_update(lc_client *client, const lc_acquire_req *req,
                          lc_acquire_for_update_handler_fn handler,
                          void *handler_context, lc_error *error) {
  return client->acquire_for_update(client, req, handler, handler_context,
                                    error);
}

int lc_describe(lc_client *client, const lc_describe_req *req,
                lc_describe_res *out, lc_error *error) {
  return client->describe(client, req, out, error);
}

int lc_get(lc_client *client, const char *key, const lc_get_opts *opts,
           lc_sink *dst, lc_get_res *out, lc_error *error) {
  return client->get(client, key, opts, dst, out, error);
}

int lc_get_in_namespace(lc_client *client, const char *ns, const char *key,
                        const lc_get_opts *opts, lc_sink *dst, lc_get_res *out,
                        lc_error *error) {
  if (client == NULL || ns == NULL || ns[0] == '\0') {
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "namespaced get requires client and namespace", NULL,
                        NULL, NULL);
  }
  if (client->get_in_namespace == NULL) {
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "client does not implement namespaced get", NULL, NULL,
                        NULL);
  }
  return client->get_in_namespace(client, ns, key, opts, dst, out, error);
}

int lc_load(lc_client *client, const char *key, const lonejson_map *map,
            void *dst, const lc_get_opts *opts, lc_get_res *out,
            lc_error *error) {
  return client->load(client, key, map, dst, opts, out, error);
}

int lc_load_in_namespace(lc_client *client, const char *ns, const char *key,
                         const lonejson_map *map, void *dst,
                         const lc_get_opts *opts, lc_get_res *out,
                         lc_error *error) {
  if (client == NULL || ns == NULL || ns[0] == '\0') {
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "namespaced load requires client and namespace", NULL,
                        NULL, NULL);
  }
  if (client->load_in_namespace == NULL) {
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "client does not implement namespaced load", NULL, NULL,
                        NULL);
  }
  return client->load_in_namespace(client, ns, key, map, dst, opts, out, error);
}

int lc_update(lc_client *client, const lc_update_req *req, lc_source *src,
              lc_update_res *out, lc_error *error) {
  return client->update(client, req, src, out, error);
}

int lc_mutate(lc_client *client, const lc_mutate_op *req, lc_mutate_res *out,
              lc_error *error) {
  return client->mutate(client, req, out, error);
}

int lc_metadata(lc_client *client, const lc_metadata_op *req,
                lc_metadata_res *out, lc_error *error) {
  return client->metadata(client, req, out, error);
}

int lc_remove(lc_client *client, const lc_remove_op *req, lc_remove_res *out,
              lc_error *error) {
  return client->remove(client, req, out, error);
}

int lc_keepalive(lc_client *client, const lc_keepalive_op *req,
                 lc_keepalive_res *out, lc_error *error) {
  return client->keepalive(client, req, out, error);
}

int lc_release(lc_client *client, const lc_release_op *req, lc_release_res *out,
               lc_error *error) {
  return client->release(client, req, out, error);
}

int lc_attach(lc_client *client, const lc_attach_op *req, lc_source *src,
              lc_attach_res *out, lc_error *error) {
  return client->attach(client, req, src, out, error);
}

int lc_list_attachments(lc_client *client, const lc_attachment_list_req *req,
                        lc_attachment_list *out, lc_error *error) {
  return client->list_attachments(client, req, out, error);
}

int lc_get_attachment(lc_client *client, const lc_attachment_get_op *req,
                      lc_sink *dst, lc_attachment_get_res *out,
                      lc_error *error) {
  return client->get_attachment(client, req, dst, out, error);
}

int lc_delete_attachment(lc_client *client, const lc_attachment_delete_op *req,
                         int *deleted, lc_error *error) {
  return client->delete_attachment(client, req, deleted, error);
}

int lc_delete_all_attachments(lc_client *client,
                              const lc_attachment_delete_all_op *req,
                              int *deleted_count, lc_error *error) {
  return client->delete_all_attachments(client, req, deleted_count, error);
}

int lc_queue_stats(lc_client *client, const lc_queue_stats_req *req,
                   lc_queue_stats_res *out, lc_error *error) {
  return client->queue_stats(client, req, out, error);
}

int lc_queue_ack(lc_client *client, const lc_ack_op *req, lc_ack_res *out,
                 lc_error *error) {
  return client->queue_ack(client, req, out, error);
}

int lc_queue_nack(lc_client *client, const lc_nack_op *req, lc_nack_res *out,
                  lc_error *error) {
  return client->queue_nack(client, req, out, error);
}

int lc_queue_extend(lc_client *client, const lc_extend_op *req,
                    lc_extend_res *out, lc_error *error) {
  return client->queue_extend(client, req, out, error);
}

int lc_query(lc_client *client, const lc_query_req *req, lc_sink *dst,
             lc_query_res *out, lc_error *error) {
  return client->query(client, req, dst, out, error);
}

int lc_query_keys(lc_client *client, const lc_query_req *req,
                  const lc_query_key_handler *handler, void *context,
                  lc_query_res *out, lc_error *error) {
  if (client == NULL || client->query_keys == NULL) {
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "query_keys requires a client implementation", NULL,
                        NULL, NULL);
  }
  /* `lc_client` is a public receiver shell. A caller may provide only that
   * shell, so lifetime pinning belongs to concrete implementations that own
   * a larger allocation around it. */
  return client->query_keys(client, req, handler, context, out, error);
}

int lc_get_namespace_config(lc_client *client,
                            const lc_namespace_config_req *req,
                            lc_namespace_config_res *out, lc_error *error) {
  return client->get_namespace_config(client, req, out, error);
}

int lc_update_namespace_config(lc_client *client,
                               const lc_namespace_config_req *req,
                               lc_namespace_config_res *out, lc_error *error) {
  return client->update_namespace_config(client, req, out, error);
}

int lc_flush_index(lc_client *client, const lc_index_flush_req *req,
                   lc_index_flush_res *out, lc_error *error) {
  return client->flush_index(client, req, out, error);
}

int lc_txn_replay(lc_client *client, const lc_txn_replay_req *req,
                  lc_txn_replay_res *out, lc_error *error) {
  return client->txn_replay(client, req, out, error);
}

int lc_txn_prepare(lc_client *client, const lc_txn_decision_req *req,
                   lc_txn_decision_res *out, lc_error *error) {
  return client->txn_prepare(client, req, out, error);
}

int lc_txn_commit(lc_client *client, const lc_txn_decision_req *req,
                  lc_txn_decision_res *out, lc_error *error) {
  return client->txn_commit(client, req, out, error);
}

int lc_txn_rollback(lc_client *client, const lc_txn_decision_req *req,
                    lc_txn_decision_res *out, lc_error *error) {
  return client->txn_rollback(client, req, out, error);
}

int lc_tc_lease_acquire(lc_client *client, const lc_tc_lease_acquire_req *req,
                        lc_tc_lease_acquire_res *out, lc_error *error) {
  return client->tc_lease_acquire(client, req, out, error);
}

int lc_tc_lease_renew(lc_client *client, const lc_tc_lease_renew_req *req,
                      lc_tc_lease_renew_res *out, lc_error *error) {
  return client->tc_lease_renew(client, req, out, error);
}

int lc_tc_lease_release(lc_client *client, const lc_tc_lease_release_req *req,
                        lc_tc_lease_release_res *out, lc_error *error) {
  return client->tc_lease_release(client, req, out, error);
}

int lc_tc_leader(lc_client *client, lc_tc_leader_res *out, lc_error *error) {
  return client->tc_leader(client, out, error);
}

int lc_tc_cluster_announce(lc_client *client,
                           const lc_tc_cluster_announce_req *req,
                           lc_tc_cluster_res *out, lc_error *error) {
  return client->tc_cluster_announce(client, req, out, error);
}

int lc_tc_cluster_leave(lc_client *client, lc_tc_cluster_res *out,
                        lc_error *error) {
  return client->tc_cluster_leave(client, out, error);
}

int lc_tc_cluster_list(lc_client *client, lc_tc_cluster_res *out,
                       lc_error *error) {
  return client->tc_cluster_list(client, out, error);
}

int lc_tc_rm_register(lc_client *client, const lc_tc_rm_register_req *req,
                      lc_tc_rm_res *out, lc_error *error) {
  return client->tc_rm_register(client, req, out, error);
}

int lc_tc_rm_unregister(lc_client *client, const lc_tc_rm_unregister_req *req,
                        lc_tc_rm_res *out, lc_error *error) {
  return client->tc_rm_unregister(client, req, out, error);
}

int lc_tc_rm_list(lc_client *client, lc_tc_rm_list_res *out, lc_error *error) {
  return client->tc_rm_list(client, out, error);
}

int lc_enqueue(lc_client *client, const lc_enqueue_req *req, lc_source *src,
               lc_enqueue_res *out, lc_error *error) {
  return client->enqueue(client, req, src, out, error);
}

int lc_dequeue(lc_client *client, const lc_dequeue_req *req, lc_message **out,
               lc_error *error) {
  return client->dequeue(client, req, out, error);
}

int lc_dequeue_batch(lc_client *client, const lc_dequeue_req *req,
                     lc_dequeue_batch_res *out, lc_error *error) {
  return client->dequeue_batch(client, req, out, error);
}

int lc_dequeue_with_state(lc_client *client, const lc_dequeue_req *req,
                          lc_message **out, lc_error *error) {
  return client->dequeue_with_state(client, req, out, error);
}

int lc_subscribe(lc_client *client, const lc_dequeue_req *req,
                 const lc_consumer *consumer, lc_error *error) {
  return client->subscribe(client, req, consumer, error);
}

int lc_subscribe_with_state(lc_client *client, const lc_dequeue_req *req,
                            const lc_consumer *consumer, lc_error *error) {
  return client->subscribe_with_state(client, req, consumer, error);
}

int lc_client_new_consumer_service(lc_client *client,
                                   const lc_consumer_service_config *config,
                                   lc_consumer_service **out, lc_error *error) {
  return client->new_consumer_service(client, config, out, error);
}

int lc_client_new_outbox(lc_client *client, const lc_outbox_config *config,
                         lc_outbox **out, lc_error *error) {
  if (out != NULL)
    *out = NULL;
  if (client == NULL || client->new_outbox == NULL) {
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox requires a supporting client", NULL, NULL,
                        NULL);
  }
  return client->new_outbox(client, config, out, error);
}

int lc_client_new_outbox_with_dispatcher(lc_client *client,
                                         const lc_outbox_config *config,
                                         lc_outbox_dispatcher *dispatcher,
                                         lc_outbox **out, lc_error *error) {
  if (out != NULL)
    *out = NULL;
  if (client == NULL || client->new_outbox_with_dispatcher == NULL) {
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox dispatcher requires a supporting client", NULL,
                        NULL, NULL);
  }
  return client->new_outbox_with_dispatcher(client, config, dispatcher, out,
                                            error);
}

int lc_client_new_history_consumer(lc_client *client,
                                   const lc_history_consumer_config *config,
                                   lc_history_consumer **out, lc_error *error) {
  if (client == NULL || client->new_history_consumer == NULL) {
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "history consumer requires a supporting client", NULL,
                        NULL, NULL);
  }
  return client->new_history_consumer(client, config, out, error);
}

int lc_client_new_history_consumer_with_rescan(
    lc_client *client, const lc_history_consumer_config *config,
    lc_history_rescan_fn rescan, void *context, lc_history_consumer **out,
    lc_error *error) {
  if (out)
    *out = NULL;
  if (!client || !client->new_history_consumer_with_rescan)
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "history rescan requires a supporting client", NULL,
                        NULL, NULL);
  return client->new_history_consumer_with_rescan(client, config, rescan,
                                                  context, out, error);
}

int lc_outbox_append(lc_outbox *outbox, const lc_outbox_entry *entry,
                     lc_source *payload, lc_outbox_transaction **out_txn,
                     lc_outbox_receipt *receipt, lc_error *error) {
  return outbox->append(outbox, entry, payload, out_txn, receipt, error);
}

int lc_outbox_begin(lc_outbox *outbox, lc_outbox_transaction **out,
                    lc_error *error) {
  if (outbox == NULL || outbox->begin == NULL) {
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox begin requires an outbox", NULL, NULL, NULL);
  }
  return outbox->begin(outbox, out, error);
}

int lc_outbox_dispatcher_get_or_start(lc_outbox *outbox,
                                      lc_outbox_dispatcher **out,
                                      lc_error *error) {
  if (out != NULL)
    *out = NULL;
  if (outbox == NULL || outbox->get_or_start_dispatcher == NULL) {
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox dispatcher requires an outbox", NULL, NULL,
                        NULL);
  }
  return outbox->get_or_start_dispatcher(outbox, out, error);
}

int lc_outbox_dispatcher_next(lc_outbox_dispatcher *dispatcher, long timeout_ms,
                              lc_outbox_job **out, lc_error *error) {
  if (dispatcher == NULL || dispatcher->next == NULL)
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox dispatcher is required", NULL, NULL, NULL);
  return dispatcher->next(dispatcher, timeout_ms, out, error);
}

int lc_outbox_dispatcher_next_with_state(lc_outbox_dispatcher *dispatcher,
                                         long timeout_ms, lc_outbox_job **out,
                                         lc_error *error) {
  if (dispatcher == NULL || dispatcher->next_with_state == NULL)
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "stateful outbox dispatcher is unavailable", NULL, NULL,
                        NULL);
  return dispatcher->next_with_state(dispatcher, timeout_ms, out, error);
}

int lc_outbox_dispatcher_notify_outbox_key(lc_outbox_dispatcher *dispatcher,
                                           const char *outbox_key,
                                           lc_error *error) {
  if (dispatcher == NULL || dispatcher->notify_outbox_key == NULL)
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox dispatcher is required", NULL, NULL, NULL);
  return dispatcher->notify_outbox_key(dispatcher, outbox_key, error);
}

int lc_outbox_dispatcher_get_stats(lc_outbox_dispatcher *dispatcher,
                                   lc_outbox_stats *out, lc_error *error) {
  if (dispatcher == NULL || dispatcher->get_stats == NULL)
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox dispatcher is required", NULL, NULL, NULL);
  return dispatcher->get_stats(dispatcher, out, error);
}

int lc_outbox_dispatcher_reconcile(lc_outbox_dispatcher *dispatcher,
                                   lc_error *error) {
  if (dispatcher == NULL || dispatcher->reconcile == NULL)
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox dispatcher is required", NULL, NULL, NULL);
  return dispatcher->reconcile(dispatcher, error);
}

int lc_outbox_dispatcher_replay_dead_letter(lc_outbox_dispatcher *dispatcher,
                                            const char *outbox_key,
                                            lc_error *error) {
  if (dispatcher == NULL || dispatcher->replay_dead_letter == NULL)
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox dispatcher is required", NULL, NULL, NULL);
  return dispatcher->replay_dead_letter(dispatcher, outbox_key, error);
}

int lc_outbox_dispatcher_delete_dead_letter(lc_outbox_dispatcher *dispatcher,
                                            const char *outbox_key,
                                            lc_error *error) {
  if (dispatcher == NULL || dispatcher->delete_dead_letter == NULL)
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox dispatcher is required", NULL, NULL, NULL);
  return dispatcher->delete_dead_letter(dispatcher, outbox_key, error);
}

int lc_outbox_dispatcher_export_dead_letters(
    lc_outbox_dispatcher *dispatcher, const lc_dead_letter_export_opts *options,
    lc_sink *dst, lc_dead_letter_export_res *out, lc_error *error) {
  if (dispatcher == NULL || dispatcher->export_dead_letters == NULL)
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox dispatcher is required", NULL, NULL, NULL);
  return dispatcher->export_dead_letters(dispatcher, options, dst, out, error);
}

int lc_outbox_dispatcher_stop(lc_outbox_dispatcher *dispatcher,
                              long deadline_ms, lc_error *error) {
  if (dispatcher == NULL || dispatcher->stop == NULL)
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox dispatcher is required", NULL, NULL, NULL);
  return dispatcher->stop(dispatcher, deadline_ms, error);
}

int lc_outbox_dispatcher_wait(lc_outbox_dispatcher *dispatcher,
                              long deadline_ms, lc_error *error) {
  if (dispatcher == NULL || dispatcher->wait == NULL)
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox dispatcher is required", NULL, NULL, NULL);
  return dispatcher->wait(dispatcher, deadline_ms, error);
}

void lc_outbox_dispatcher_close(lc_outbox_dispatcher *dispatcher) {
  if (dispatcher != NULL && dispatcher->close != NULL)
    dispatcher->close(dispatcher);
}
int lc_outbox_accept_inbox(lc_outbox *outbox, const lc_inbox_message *message,
                           lc_outbox_transaction **out_txn,
                           lc_inbox_accept_result *result, lc_error *error) {
  return outbox->accept_inbox(outbox, message, out_txn, result, error);
}
int lc_outbox_accept_command(lc_outbox *outbox,
                             const lc_command_request *request,
                             lc_outbox_transaction **out_txn,
                             lc_command_receipt *receipt, lc_error *error) {
  return outbox->accept_command(outbox, request, out_txn, receipt, error);
}
int lc_outbox_get_command_receipt(lc_outbox *outbox,
                                  const lc_command_identity *identity,
                                  lc_command_receipt *out, lc_error *error) {
  return outbox->get_command_receipt(outbox, identity, out, error);
}
int lc_outbox_get_command_receipt_by_id(lc_outbox *outbox,
                                        const char *command_id,
                                        lc_command_receipt *out,
                                        lc_error *error) {
  return outbox->get_command_receipt_by_id(outbox, command_id, out, error);
}
int lc_outbox_wait_command(lc_outbox *outbox, const char *command_id,
                           long timeout_ms, lc_command_receipt *out,
                           lc_error *error) {
  return outbox->wait_command(outbox, command_id, timeout_ms, out, error);
}
int lc_outbox_write_command_result(lc_outbox *outbox,
                                   const lc_command_identity *identity,
                                   lc_sink *dst, size_t *written,
                                   lc_error *error) {
  return outbox->write_command_result(outbox, identity, dst, written, error);
}
int lc_outbox_resume_command(lc_outbox *outbox,
                             const lc_command_identity *identity,
                             lc_outbox_transaction **out_txn,
                             lc_command_receipt *receipt, lc_error *error) {
  return outbox->resume_command(outbox, identity, out_txn, receipt, error);
}
int lc_outbox_resume_command_by_id(lc_outbox *outbox, const char *command_id,
                                   lc_outbox_transaction **out_txn,
                                   lc_command_receipt *receipt,
                                   lc_error *error) {
  return outbox->resume_command_by_id(outbox, command_id, out_txn, receipt,
                                      error);
}
void lc_outbox_close(lc_outbox *outbox) {
  if (outbox != NULL)
    outbox->close(outbox);
}
int lc_outbox_job_write_payload(lc_outbox_job *job, lc_sink *dst,
                                size_t *written, lc_error *error) {
  return job->write_payload(job, dst, written, error);
}
lc_lease *lc_outbox_job_state(lc_outbox_job *job) {
  if (job == NULL || job->state == NULL)
    return NULL;
  return job->state(job);
}
int lc_outbox_job_renew(lc_outbox_job *job, long ttl_seconds, lc_error *error) {
  return job->renew(job, ttl_seconds, error);
}
int lc_outbox_job_complete(lc_outbox_job *job,
                           const lc_outbox_completion *completion,
                           lc_error *error) {
  return job->complete(job, completion, error);
}
int lc_outbox_job_retry(lc_outbox_job *job, const lc_outbox_retry *request,
                        lc_error *error) {
  return job->retry(job, request, error);
}
int lc_outbox_job_dead_letter(lc_outbox_job *job, const char *diagnostic,
                              lc_error *error) {
  return job->dead_letter(job, diagnostic, error);
}
void lc_outbox_job_close(lc_outbox_job *job) {
  if (job != NULL)
    job->close(job);
}
int lc_outbox_transaction_acquire(lc_outbox_transaction *transaction,
                                  const lc_outbox_participant_request *request,
                                  lc_outbox_participant **out,
                                  lc_error *error) {
  return transaction->acquire(transaction, request, out, error);
}
int lc_outbox_transaction_append(lc_outbox_transaction *transaction,
                                 const lc_outbox_entry *entry,
                                 lc_source *payload, lc_outbox_receipt *out,
                                 lc_error *error) {
  return transaction->append(transaction, entry, payload, out, error);
}
int lc_outbox_transaction_accept_command(lc_outbox_transaction *transaction,
                                         const lc_command_request *request,
                                         lc_command_receipt *receipt,
                                         lc_error *error) {
  return transaction->accept_command(transaction, request, receipt, error);
}
int lc_outbox_transaction_accept_inbox(lc_outbox_transaction *transaction,
                                       const lc_inbox_message *message,
                                       lc_inbox_accept_result *result,
                                       lc_error *error) {
  return transaction->accept_inbox(transaction, message, result, error);
}
int lc_outbox_transaction_complete_command(lc_outbox_transaction *transaction,
                                           const lc_command_result *result,
                                           lc_error *error) {
  return transaction->complete_command(transaction, result, error);
}
int lc_outbox_transaction_fail_command(lc_outbox_transaction *transaction,
                                       const lc_command_result *result,
                                       lc_error *error) {
  return transaction->fail_command(transaction, result, error);
}
const char *lc_outbox_transaction_id(lc_outbox_transaction *transaction) {
  return transaction != NULL && transaction->id != NULL
             ? transaction->id(transaction)
             : NULL;
}
int lc_outbox_transaction_bind_xa(lc_outbox_transaction *transaction,
                                  lc_xa_transaction *xa, lc_error *error) {
  if (transaction == NULL || transaction->bind_xa == NULL)
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox XA binding receiver is missing", NULL, NULL,
                        NULL);
  return transaction->bind_xa(transaction, xa, error);
}
int lc_outbox_transaction_commit_start(lc_outbox_transaction *transaction,
                                       int64_t deadline,
                                       lc_xa_coordinator_operation **out,
                                       lc_error *error) {
  if (out != NULL)
    *out = NULL;
  if (transaction == NULL || transaction->commit_start == NULL)
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox XA commit receiver is missing", NULL, NULL,
                        NULL);
  return transaction->commit_start(transaction, deadline, out, error);
}
int lc_outbox_transaction_rollback_start(lc_outbox_transaction *transaction,
                                         int64_t deadline,
                                         lc_xa_coordinator_operation **out,
                                         lc_error *error) {
  if (out != NULL)
    *out = NULL;
  if (transaction == NULL || transaction->rollback_start == NULL)
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox XA rollback receiver is missing", NULL, NULL,
                        NULL);
  return transaction->rollback_start(transaction, deadline, out, error);
}
int lc_outbox_transaction_commit(lc_outbox_transaction *transaction,
                                 lc_outbox_commit_result *out,
                                 lc_error *error) {
  if (transaction == NULL || out == NULL || transaction->commit == NULL) {
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "outbox transaction and commit result are required",
                        NULL, NULL, NULL);
  }
  return transaction->commit(transaction, out, error);
}
int lc_outbox_transaction_rollback(lc_outbox_transaction *transaction,
                                   lc_error *error) {
  return transaction->rollback(transaction, error);
}
void lc_outbox_transaction_close(lc_outbox_transaction *transaction) {
  if (transaction != NULL)
    transaction->close(transaction);
}
int lc_outbox_participant_describe(lc_outbox_participant *participant,
                                   lc_error *error) {
  return participant->describe(participant, error);
}
int lc_outbox_participant_get(lc_outbox_participant *participant, lc_sink *dst,
                              const lc_get_opts *opts, lc_get_res *out,
                              lc_error *error) {
  return participant->get(participant, dst, opts, out, error);
}
int lc_outbox_participant_update(lc_outbox_participant *participant,
                                 lc_source *src, const lc_update_opts *opts,
                                 lc_error *error) {
  return participant->update(participant, src, opts, error);
}
int lc_outbox_participant_mutate(lc_outbox_participant *participant,
                                 const lc_mutate_req *req, lc_error *error) {
  return participant->mutate(participant, req, error);
}
int lc_outbox_participant_mutate_local(lc_outbox_participant *participant,
                                       const lc_mutate_local_req *req,
                                       lc_error *error) {
  return participant->mutate_local(participant, req, error);
}
int lc_outbox_participant_metadata(lc_outbox_participant *participant,
                                   const lc_metadata_req *req,
                                   lc_error *error) {
  return participant->metadata(participant, req, error);
}
int lc_outbox_participant_remove(lc_outbox_participant *participant,
                                 const lc_remove_req *req, lc_error *error) {
  return participant->remove(participant, req, error);
}
int lc_outbox_participant_keepalive(lc_outbox_participant *participant,
                                    const lc_keepalive_req *req,
                                    lc_error *error) {
  return participant->keepalive(participant, req, error);
}
int lc_outbox_participant_attach(lc_outbox_participant *participant,
                                 const lc_attach_req *req, lc_source *src,
                                 lc_attach_res *out, lc_error *error) {
  return participant->attach(participant, req, src, out, error);
}
int lc_outbox_participant_list_attachments(lc_outbox_participant *participant,
                                           lc_attachment_list *out,
                                           lc_error *error) {
  return participant->list_attachments(participant, out, error);
}
int lc_outbox_participant_get_attachment(lc_outbox_participant *participant,
                                         const lc_attachment_get_req *req,
                                         lc_sink *dst,
                                         lc_attachment_get_res *out,
                                         lc_error *error) {
  return participant->get_attachment(participant, req, dst, out, error);
}
int lc_outbox_participant_delete_attachment(
    lc_outbox_participant *participant, const lc_attachment_selector *selector,
    int *deleted, lc_error *error) {
  return participant->delete_attachment(participant, selector, deleted, error);
}
int lc_outbox_participant_delete_all_attachments(
    lc_outbox_participant *participant, int *deleted_count, lc_error *error) {
  return participant->delete_all_attachments(participant, deleted_count, error);
}
void lc_outbox_participant_close(lc_outbox_participant *participant) {
  if (participant != NULL)
    participant->close(participant);
}

int lc_history_consumer_get_position(lc_history_consumer *consumer,
                                     lc_history_consumer_position *out,
                                     lc_error *error) {
  return consumer->position(consumer, out, error);
}

int lc_history_consumer_advance(lc_history_consumer *consumer,
                                lc_index_seq acknowledged_index_seq,
                                lc_history_consumer_position *out,
                                lc_error *error) {
  return consumer->advance(consumer, acknowledged_index_seq, out, error);
}

int lc_history_consumer_unregister(lc_history_consumer *consumer,
                                   lc_error *error) {
  return consumer->unregister(consumer, error);
}

void lc_history_consumer_close(lc_history_consumer *consumer) {
  if (consumer != NULL) {
    consumer->close(consumer);
  }
}

int lc_watch_queue(lc_client *client, const lc_watch_queue_req *req,
                   const lc_watch_handler *handler, lc_error *error) {
  return client->watch_queue(client, req, handler, error);
}

int lc_lease_describe(lc_lease *lease, lc_error *error) {
  return lease->describe(lease, error);
}

int lc_lease_get(lc_lease *lease, lc_sink *dst, const lc_get_opts *opts,
                 lc_get_res *out, lc_error *error) {
  return lease->get(lease, dst, opts, out, error);
}

int lc_lease_load(lc_lease *lease, const lonejson_map *map, void *dst,
                  const lc_get_opts *opts, lc_get_res *out, lc_error *error) {
  return lease->load(lease, map, dst, opts, out, error);
}

int lc_lease_save(lc_lease *lease, const lonejson_map *map, const void *src,
                  const lc_update_opts *opts, lc_error *error) {
  return lease->save(lease, map, src, opts, error);
}

int lc_lease_update(lc_lease *lease, lc_source *src, const lc_update_opts *opts,
                    lc_error *error) {
  return lease->update(lease, src, opts, error);
}

int lc_lease_mutate(lc_lease *lease, const lc_mutate_req *req,
                    lc_error *error) {
  return lease->mutate(lease, req, error);
}

int lc_lease_mutate_local(lc_lease *lease, const lc_mutate_local_req *req,
                          lc_error *error) {
  return lease->mutate_local(lease, req, error);
}

int lc_lease_metadata(lc_lease *lease, const lc_metadata_req *req,
                      lc_error *error) {
  return lease->metadata(lease, req, error);
}

int lc_lease_remove(lc_lease *lease, const lc_remove_req *req,
                    lc_error *error) {
  return lease->remove(lease, req, error);
}

int lc_lease_keepalive(lc_lease *lease, const lc_keepalive_req *req,
                       lc_error *error) {
  return lease->keepalive(lease, req, error);
}

int lc_lease_release(lc_lease *lease, const lc_release_req *req,
                     lc_error *error) {
  return lease->release(lease, req, error);
}

int lc_lease_attach(lc_lease *lease, const lc_attach_req *req, lc_source *src,
                    lc_attach_res *out, lc_error *error) {
  return lease->attach(lease, req, src, out, error);
}

int lc_lease_list_attachments(lc_lease *lease, lc_attachment_list *out,
                              lc_error *error) {
  return lease->list_attachments(lease, out, error);
}

int lc_lease_get_attachment(lc_lease *lease, const lc_attachment_get_req *req,
                            lc_sink *dst, lc_attachment_get_res *out,
                            lc_error *error) {
  return lease->get_attachment(lease, req, dst, out, error);
}

int lc_lease_delete_attachment(lc_lease *lease,
                               const lc_attachment_selector *selector,
                               int *deleted, lc_error *error) {
  return lease->delete_attachment(lease, selector, deleted, error);
}

int lc_lease_delete_all_attachments(lc_lease *lease, int *deleted_count,
                                    lc_error *error) {
  return lease->delete_all_attachments(lease, deleted_count, error);
}

int lc_message_ack(lc_message *message, lc_error *error) {
  return message->ack(message, error);
}

int lc_message_nack(lc_message *message, const lc_nack_req *req,
                    lc_error *error) {
  return message->nack(message, req, error);
}

int lc_message_extend(lc_message *message, const lc_extend_req *req,
                      lc_error *error) {
  return message->extend(message, req, error);
}

lc_lease *lc_message_state(lc_message *message) {
  if (message == NULL || message->state == NULL) {
    return NULL;
  }
  return message->state(message);
}

lc_source *lc_message_payload(lc_message *message) {
  if (message == NULL) {
    return NULL;
  }
  return message->payload_reader(message);
}

int lc_message_rewind_payload(lc_message *message, lc_error *error) {
  if (message == NULL || message->rewind_payload == NULL) {
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "message rewind_payload requires message", NULL, NULL,
                        NULL);
  }
  return message->rewind_payload(message, error);
}

int lc_message_write_payload(lc_message *message, lc_sink *dst, size_t *written,
                             lc_error *error) {
  if (message == NULL || dst == NULL || message->write_payload == NULL) {
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "message write_payload requires message and dst", NULL,
                        NULL, NULL);
  }
  return message->write_payload(message, dst, written, error);
}

int lc_consumer_service_run(lc_consumer_service *service, lc_error *error) {
  return service->run(service, error);
}

int lc_consumer_service_start(lc_consumer_service *service, lc_error *error) {
  return service->start(service, error);
}

int lc_consumer_service_stop(lc_consumer_service *service) {
  return service->stop(service);
}

int lc_consumer_service_wait(lc_consumer_service *service, lc_error *error) {
  return service->wait(service, error);
}

void lc_client_close(lc_client *client) {
  if (client != NULL) {
    client->close(client);
  }
}

void lc_lease_close(lc_lease *lease) {
  if (lease != NULL) {
    lease->close(lease);
  }
}

void lc_message_close(lc_message *message) {
  if (message != NULL) {
    message->close(message);
  }
}

size_t lc_source_read(lc_source *source, void *buffer, size_t count,
                      lc_error *error) {
  if (!source || !source->read) {
    lc_error_set(error, LC_ERR_INVALID, 0L, "source read requires a reader",
                 NULL, NULL, NULL);
    return 0U;
  }
  return source->read(source, buffer, count, error);
}

int lc_source_reset(lc_source *source, lc_error *error) {
  if (!source || !source->reset)
    return lc_error_set(error, LC_ERR_INVALID, 0L, "source is not resettable",
                        NULL, NULL, NULL);
  return source->reset(source, error);
}

void lc_source_close(lc_source *source) {
  if (source != NULL) {
    source->close(source);
  }
}

int lc_sink_write(lc_sink *sink, const void *bytes, size_t count,
                  lc_error *error) {
  if (!sink || !sink->write) {
    lc_error_set(error, LC_ERR_INVALID, 0L, "sink write requires a writer",
                 NULL, NULL, NULL);
    return 0;
  }
  return sink->write(sink, bytes, count, error);
}

void lc_sink_close(lc_sink *sink) {
  if (sink != NULL) {
    sink->close(sink);
  }
}

void lc_consumer_service_close(lc_consumer_service *service) {
  if (service != NULL) {
    service->close(service);
  }
}
