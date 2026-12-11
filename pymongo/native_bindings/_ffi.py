# Copyright 2024-present MongoDB, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""cffi definitions for libmongocore.

This module defines the C types and function signatures from libmongodb.h
for use with cffi's ABI mode.
"""

from __future__ import annotations

from cffi import FFI

ffi = FFI()

# C type definitions from libmongodb.h
ffi.cdef("""
    /* Opaque types */
    typedef struct MongoClient MongoClient;
    typedef struct ClientSession ClientSession;
    typedef struct Cursor Cursor;
    typedef struct ReadConcern ReadConcern;
    typedef struct ReadPreference ReadPreference;
    typedef struct WriteConcern WriteConcern;

    /* BSON types */
    typedef struct Bson {
        const uint8_t *data;
        size_t len;
    } Bson;

    typedef struct Bson OwnedBson;

    typedef struct BsonValue {
        const uint8_t *data;
        size_t len;
        uint8_t bson_type;
    } BsonValue;

    typedef struct BsonValue OwnedBsonValue;

    typedef struct BsonArray {
        const uint8_t *const *data;
        size_t len;
    } BsonArray;

    /* Error types */
    typedef uint8_t ErrorType;

    typedef struct ServerError {
        int32_t code;
        const char *code_name;
        const char *message;
        const char *const *labels;
        size_t labels_len;
        OwnedBson server_response;
    } ServerError;

    typedef struct WriteError {
        uint32_t index;
        int32_t code;
        const char *code_name;
        const char *message;
        OwnedBson details;
    } WriteError;

    typedef struct WriteConcernError {
        int32_t code;
        const char *code_name;
        const char *message;
        OwnedBson details;
        const char *const *labels;
        size_t labels_len;
    } WriteConcernError;

    typedef struct InsertManyError {
        const WriteError *write_errors;
        size_t write_errors_len;
        const WriteConcernError *write_concern_error;
        OwnedBson inserted_ids;
    } InsertManyError;

    typedef struct BulkWriteError {
        const WriteError *write_errors;
        size_t write_errors_len;
        const WriteConcernError *write_concern_error;
        const void *partial_result;
    } BulkWriteError;

    typedef struct IoError { const char *message; } IoError;
    typedef struct ServerSelectionError { const char *message; int64_t timeout_ms; } ServerSelectionError;
    typedef struct TimeoutError { const char *message; int64_t timeout_ms; } TimeoutError;
    typedef struct AuthError { const char *message; } AuthError;
    typedef struct InvalidArgumentError { const char *message; } InvalidArgumentError;
    typedef struct TransactionError { const char *message; const char *const *labels; size_t labels_len; } TransactionError;
    typedef struct IncompatibleServerError { const char *message; } IncompatibleServerError;
    typedef struct InvalidResponseError { const char *message; } InvalidResponseError;
    typedef struct ChangeStreamError { const char *message; bool resumable; } ChangeStreamError;
    typedef struct ShutdownError { } ShutdownError;

    typedef union ErrorUnion {
        const ServerError *server;
        const InsertManyError *insert_many;
        const BulkWriteError *bulk_write;
        const IoError *io;
        const ServerSelectionError *server_selection;
        const TimeoutError *timeout;
        const AuthError *auth;
        const InvalidArgumentError *invalid_argument;
        const TransactionError *transaction;
        const IncompatibleServerError *incompatible_server;
        const InvalidResponseError *invalid_response;
        const ChangeStreamError *change_stream;
        const ShutdownError *shutdown;
    } ErrorUnion;

    typedef struct Error {
        uint8_t error_type;
        ErrorUnion error;
    } Error;

    /* Settings structs */
    typedef struct ConnectionSettings {
        const char *hosts;
        const char *app_name;
        const char *compressors;
        bool direct_connection;
        bool load_balanced;
        int32_t max_pool_size;
        int32_t min_pool_size;
        int64_t max_idle_time_ms;
        int64_t connect_timeout_ms;
        int64_t socket_timeout_ms;
        int64_t server_selection_timeout_ms;
        int64_t local_threshold_ms;
        int64_t heartbeat_frequency_ms;
        const char *replica_set;
        uint8_t read_preference_mode;
        const char *srv_service_name;
        int32_t srv_max_hosts;
    } ConnectionSettings;

    typedef struct AuthSettings {
        const char *mechanism;
        const char *username;
        const char *password;
        const char *source;
    } AuthSettings;

    typedef struct TlsSettings {
        bool enabled;
        bool allow_invalid_certificates;
        bool allow_invalid_hostnames;
        const char *ca_file;
        const char *cert_file;
        const char *cert_key_file;
    } TlsSettings;

    typedef struct OperationContext {
        ClientSession *session;
        const ReadPreference *read_preference;
        const WriteConcern *write_concern;
        const ReadConcern *read_concern;
        int64_t timeout_ms;
    } OperationContext;

    /* Result structs */
    typedef struct InsertOneResult {
        OwnedBsonValue inserted_id;
    } InsertOneResult;

    typedef struct InsertedId {
        size_t index;
        OwnedBsonValue id;
    } InsertedId;

    typedef struct InsertManyResult {
        const InsertedId *inserted_ids;
        size_t inserted_ids_len;
    } InsertManyResult;

    typedef struct CursorResult {
        Cursor *cursor;
        bool exhausted;
        BsonArray first_batch;
    } CursorResult;

    typedef struct UpdateResult {
        uint64_t matched_count;
        uint64_t modified_count;
        OwnedBsonValue upserted_id;
    } UpdateResult;

    typedef struct DeleteResult {
        uint64_t deleted_count;
    } DeleteResult;

    typedef struct DistinctResult {
        const OwnedBsonValue *values;
        size_t len;
    } DistinctResult;

    /* Find options */
    typedef struct FindOptions {
        int8_t allow_disk_use;
        int8_t allow_partial_results;
        int32_t batch_size;
        const Bson *comment;
        int8_t cursor_type;
        const char *hint_name;
        const Bson *hint_keys;
        int64_t limit;
        const Bson *max;
        int64_t max_await_time_ms;
        int64_t max_time_ms;
        const Bson *min;
        int8_t no_cursor_timeout;
        const Bson *projection;
        int8_t return_key;
        int8_t show_record_id;
        int64_t skip;
        const Bson *sort;
        const Bson *collation;
        const Bson *let_vars;
    } FindOptions;

    /* Update/delete/count/distinct/aggregate option structs */
    typedef struct UpdateOneOptions {
        const Bson *collation;
        const char *hint_name;
        const Bson *hint_keys;
        const Bson *let_vars;
        const BsonValue *comment;
        const Bson *array_filters;
        int8_t upsert;
        int8_t bypass_document_validation;
        const Bson *sort;
    } UpdateOneOptions;

    typedef struct ReplaceOneOptions {
        const Bson *collation;
        const char *hint_name;
        const Bson *hint_keys;
        const Bson *let_vars;
        const BsonValue *comment;
        int8_t upsert;
        int8_t bypass_document_validation;
        const Bson *sort;
    } ReplaceOneOptions;

    typedef struct DeleteOptions {
        const Bson *collation;
        const char *hint_name;
        const Bson *hint_keys;
        const Bson *let_vars;
        const BsonValue *comment;
    } DeleteOptions;

    typedef struct CountOptions {
        const Bson *collation;
        const char *hint_name;
        const Bson *hint_keys;
        int64_t limit;
        int64_t skip;
        int64_t max_time_ms;
        const BsonValue *comment;
    } CountOptions;

    typedef struct EstimatedDocumentCountOptions {
        int64_t max_time_ms;
        const BsonValue *comment;
    } EstimatedDocumentCountOptions;

    typedef struct DistinctOptions {
        const Bson *collation;
        const char *hint_name;
        const Bson *hint_keys;
        int64_t max_time_ms;
        const BsonValue *comment;
    } DistinctOptions;

    typedef struct AggregateOptions {
        int8_t allow_disk_use;
        int32_t batch_size;
        int8_t bypass_document_validation;
        const Bson *collation;
        const BsonValue *comment;
        const char *hint_name;
        const Bson *hint_keys;
        int64_t max_time_ms;
        const Bson *let_vars;
    } AggregateOptions;

    typedef struct FindOneAndDeleteOptions {
        int64_t max_time_ms;
        const Bson *projection;
        const Bson *sort;
        const Bson *collation;
        const char *hint_name;
        const Bson *hint_keys;
        const Bson *let_vars;
        const BsonValue *comment;
    } FindOneAndDeleteOptions;

    typedef struct FindOneAndReplaceOptions {
        int8_t bypass_document_validation;
        int64_t max_time_ms;
        const Bson *projection;
        int8_t return_document;
        const Bson *sort;
        int8_t upsert;
        const Bson *collation;
        const char *hint_name;
        const Bson *hint_keys;
        const Bson *let_vars;
        const BsonValue *comment;
    } FindOneAndReplaceOptions;

    typedef struct FindOneAndUpdateOptions {
        BsonArray array_filters;
        int8_t bypass_document_validation;
        int64_t max_time_ms;
        const Bson *projection;
        int8_t return_document;
        const Bson *sort;
        int8_t upsert;
        const Bson *collation;
        const char *hint_name;
        const Bson *hint_keys;
        const Bson *let_vars;
        const BsonValue *comment;
    } FindOneAndUpdateOptions;


    /* Callback types */
    typedef void (*InsertOneCallback)(void *userdata, const InsertOneResult *result, const Error *error);
    typedef void (*InsertManyCallback)(void *userdata, const InsertManyResult *result, const Error *error);
    typedef void (*FindCallback)(void *userdata, const CursorResult *result, const Error *error);
    typedef void (*GetMoreResultCallback)(void *userdata, bool exhausted, BsonArray data, const Error *error);
    typedef void (*RunCommandCallback)(void *userdata, const OwnedBson *result, const Error *error);
    typedef void (*DropCallback)(void *userdata, const Error *error);
    typedef void (*TransactionCallback)(void *userdata, const Error *error);
    typedef void (*UpdateCallback)(void *userdata, const UpdateResult *result, const Error *error);
    typedef void (*DeleteCallback)(void *userdata, const DeleteResult *result, const Error *error);
    typedef void (*CountCallback)(void *userdata, uint64_t count, const Error *error);
    typedef void (*DistinctCallback)(void *userdata, const DistinctResult *result, const Error *error);
    typedef void (*AggregateCallback)(void *userdata, const CursorResult *result, const Error *error);
    typedef void (*FindOneCallback)(void *userdata, const OwnedBson *result, const Error *error);

    /* Client functions */
    typedef void (*DestroyCallback)(void *userdata);

    typedef struct FfiCommandStartedEvent {
        const char *command_name;
        int32_t request_id;
        uint32_t connection_id;
        int64_t connection_server_id;
        const char *connection_address;
        uint8_t service_id[12];
        bool has_service_id;
        const char *db;
        const Bson *command;
    } FfiCommandStartedEvent;

    typedef struct FfiCommandSucceededEvent {
        const char *command_name;
        int32_t request_id;
        uint32_t connection_id;
        int64_t connection_server_id;
        const char *connection_address;
        uint8_t service_id[12];
        bool has_service_id;
        uint64_t duration_nanos;
        const Bson *reply;
    } FfiCommandSucceededEvent;

    typedef struct FfiCommandFailedEvent {
        const char *command_name;
        int32_t request_id;
        uint32_t connection_id;
        int64_t connection_server_id;
        const char *connection_address;
        uint8_t service_id[12];
        bool has_service_id;
        uint64_t duration_nanos;
        const Error *failure;
    } FfiCommandFailedEvent;

    typedef struct MongoCommandEventHandler {
        void (*started)(void*, const FfiCommandStartedEvent*);
        void (*succeeded)(void*, const FfiCommandSucceededEvent*);
        void (*failed)(void*, const FfiCommandFailedEvent*);
        void *userdata;
    } MongoCommandEventHandler;

    MongoClient *mongo_client_new(
        const ConnectionSettings *connection_settings,
        const AuthSettings *auth_settings,
        const TlsSettings *tls_settings,
        const MongoCommandEventHandler *command_event_handler,
        Error **error_out
    );
    void mongo_client_destroy(MongoClient *client, DestroyCallback callback, void *userdata);

    /* Error functions */
    void error_free(Error *error_ptr);

    /* CRUD operations */
    void mongo_insert_one(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        const Bson *document,
        int8_t bypass_document_validation,
        const BsonValue *comment,
        InsertOneCallback callback,
        void *userdata
    );

    void mongo_insert_many(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        BsonArray documents,
        int8_t bypass_document_validation,
        bool ordered,
        const BsonValue *comment,
        InsertManyCallback callback,
        void *userdata
    );

    typedef struct BulkWriteResult {
        int64_t inserted_count;
        int64_t matched_count;
        int64_t modified_count;
        int64_t upserted_count;
        int64_t deleted_count;
    } BulkWriteResult;

    typedef void (*BulkWriteCallback)(void *userdata, const BulkWriteResult *result, const Error *error);

    void mongo_bulk_write(
        MongoClient *client,
        const OperationContext *ctx,
        BsonArray models,
        int8_t ordered,
        int8_t bypass_document_validation,
        const BsonValue *comment,
        const Bson *let_vars,
        BulkWriteCallback callback,
        void *userdata
    );

    void mongo_find(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        const Bson *filter,
        const FindOptions *opts,
        FindCallback callback,
        void *userdata
    );

    /* Cursor operations */
    void mongo_cursor_get_more(
        MongoClient *client,
        Cursor *cursor,
        ClientSession *session,
        void *userdata,
        GetMoreResultCallback callback
    );
    void mongo_cursor_close(Cursor *cursor);

    /* Update operations */
    void mongo_update_one(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        const Bson *filter,
        const Bson *update,
        BsonArray pipeline,
        const UpdateOneOptions *opts,
        UpdateCallback callback,
        void *userdata
    );
    void mongo_update_many(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        const Bson *filter,
        const Bson *update,
        BsonArray pipeline,
        const UpdateOneOptions *opts,
        UpdateCallback callback,
        void *userdata
    );
    void mongo_replace_one(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        const Bson *filter,
        const Bson *replacement,
        const ReplaceOneOptions *opts,
        UpdateCallback callback,
        void *userdata
    );

    /* Delete operations */
    void mongo_delete_one(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        const Bson *filter,
        const DeleteOptions *opts,
        DeleteCallback callback,
        void *userdata
    );
    void mongo_delete_many(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        const Bson *filter,
        const DeleteOptions *opts,
        DeleteCallback callback,
        void *userdata
    );

    /* Aggregation and count operations */
    void mongo_aggregate_collection(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        BsonArray pipeline,
        const AggregateOptions *opts,
        AggregateCallback callback,
        void *userdata
    );
    void mongo_aggregate_database(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        BsonArray pipeline,
        const AggregateOptions *opts,
        AggregateCallback callback,
        void *userdata
    );
    void mongo_count_documents(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        const Bson *filter,
        const CountOptions *opts,
        CountCallback callback,
        void *userdata
    );
    void mongo_estimated_document_count(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        const EstimatedDocumentCountOptions *opts,
        CountCallback callback,
        void *userdata
    );
    void mongo_distinct(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        const char *field_name,
        const Bson *filter,
        const DistinctOptions *opts,
        DistinctCallback callback,
        void *userdata
    );

    /* Find-and-modify operations */
    void mongo_find_one_and_delete(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        const Bson *filter,
        const FindOneAndDeleteOptions *opts,
        FindOneCallback callback,
        void *userdata
    );
    void mongo_find_one_and_replace(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        const Bson *filter,
        const Bson *replacement,
        const FindOneAndReplaceOptions *opts,
        FindOneCallback callback,
        void *userdata
    );
    void mongo_find_one_and_update(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        const Bson *filter,
        const Bson *update_doc,
        BsonArray update_pipeline,
        const FindOneAndUpdateOptions *opts,
        FindOneCallback callback,
        void *userdata
    );

    /* Command operations */
    void mongo_run_command(
        MongoClient *client,
        OperationContext *context,
        const char *db_name,
        const Bson *command,
        RunCommandCallback callback,
        void *userdata
    );

    /* Synchronous (blocking) entry points for simple single-round-trip
       operations (PYTHON-6301): cffi releases the GIL for the call and
       the result comes back through caller-owned out-parameters — no
       callback bridge, no condvar park/unpark. Return 0 on success,
       -1 on error (out_error set, freed via error_free). Transferred
       buffers are freed via mongo_result_buffer_free /
       mongo_owned_bson_value_free. */
    int mongo_run_command_sync(
        MongoClient *client,
        OperationContext *context,
        const char *db_name,
        const Bson *command,
        const uint8_t **out_data,
        size_t *out_len,
        Error **out_error
    );

    int mongo_insert_one_sync(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        const Bson *document,
        int8_t bypass_document_validation,
        const BsonValue *comment,
        OwnedBsonValue *out_inserted_id,
        Error **out_error
    );

    void mongo_result_buffer_free(const uint8_t *data, size_t len);

    void mongo_owned_bson_value_free(OwnedBsonValue *value);

    int mongo_find_one_sync(
        MongoClient *client,
        const OperationContext *ctx,
        const char *db_name,
        const char *coll_name,
        const Bson *filter,
        const FindOptions *opts,
        const uint8_t **out_data,
        size_t *out_len,
        Error **out_error
    );

    /* Database/Collection operations */
    void mongo_drop_database(
        MongoClient *client,
        OperationContext *context,
        const char *db_name,
        DropCallback callback,
        void *userdata
    );

    void mongo_drop_collection(
        MongoClient *client,
        OperationContext *context,
        const char *db_name,
        const char *coll_name,
        DropCallback callback,
        void *userdata
    );

    /* Session options */
    typedef struct TransactionOptions {
        const char *read_concern_level;
        int32_t write_concern_w;
        const char *write_concern_w_tag;
        int8_t write_concern_j;
        int64_t write_concern_w_timeout_ms;
        uint8_t read_preference_mode;
        int64_t max_commit_time_ms;
    } TransactionOptions;

    typedef struct SessionOptions {
        int8_t causal_consistency;
        int8_t snapshot;
        const TransactionOptions *default_transaction_options;
    } SessionOptions;

    /* Session operations */
    ClientSession *mongo_session_start(
        MongoClient *client,
        const SessionOptions *options,
        Error **error_out
    );
    void mongo_session_end(ClientSession *session);

    void mongo_session_start_transaction(
        MongoClient *client,
        ClientSession *session,
        const TransactionOptions *options,
        TransactionCallback callback,
        void *userdata
    );

    void mongo_session_commit_transaction(
        MongoClient *client,
        ClientSession *session,
        TransactionCallback callback,
        void *userdata
    );

    void mongo_session_abort_transaction(
        MongoClient *client,
        ClientSession *session,
        TransactionCallback callback,
        void *userdata
    );

    /* Callback dispatch (trampoline) */
    typedef struct PendingCallback PendingCallback;
    typedef void (*DispatchFn)(PendingCallback *pending, void *context);

    void mongo_client_set_dispatcher(MongoClient *client, DispatchFn dispatch_fn, void *context);
    void mongo_pending_callback_invoke(PendingCallback *pending);

    /* Microbenchmark exports (PYTHON-6301) */
    void mongo_noop(void);
    void mongo_noop_callback(void (*cb)(void *userdata), void *userdata);
""")

# Library handle - loaded lazily
_lib = None


def get_lib():
    """Get the loaded native library, loading it if necessary."""
    global _lib
    if _lib is None:
        from pymongo.native_bindings._loader import get_library_path

        path = get_library_path()
        if path is None:
            raise RuntimeError(
                "Native library not found. Set LIBMONGODB_PATH environment variable."
            )
        _lib = ffi.dlopen(path)
    return _lib


# Pre-cache type for efficient pointer casting (avoids pycparser overhead)
_uintptr_t = ffi.typeof("uintptr_t")


def cast_to_int(ptr):
    """Cast a cffi pointer to an integer efficiently."""
    return int(ffi.cast(_uintptr_t, ptr))
