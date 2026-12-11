// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use async_trait::async_trait;
use tonic::codec::CompressionEncoding;
use tonic::{Request, Response, Status};

use restate_bifrost::loglet::OperationError;
use restate_types::config::NetworkingOptions;
use restate_types::logs::{LogletId, LogletOffset, SequenceNumber};
use restate_types::net::connect_opts::GrpcConnectionOptions;
use restate_types::net::log_server::{GetDigest, LogServerResponseHeader, LogletInfo};

use crate::logstore::LogStore;
use crate::metadata::LogletStateMap;
use crate::protobuf::log_server_svc_server::{LogServerSvc, LogServerSvcServer};
use crate::protobuf::{
    GetDigestRequest, GetDigestResponse, GetLogletInfoRequest, GetLogletInfoResponse,
};

pub struct LogServerSvcHandler<S> {
    log_store: S,
    state_map: LogletStateMap,
}

impl<S> LogServerSvcHandler<S>
where
    S: LogStore + Clone + Sync + Send + 'static,
{
    pub fn new(log_store: S, state_map: LogletStateMap) -> Self {
        Self {
            log_store,
            state_map,
        }
    }

    pub fn into_server(self, config: &NetworkingOptions) -> LogServerSvcServer<Self> {
        let server = LogServerSvcServer::new(self)
            .max_decoding_message_size(config.message_size_limit().get())
            // note: the order of those calls defines the priority
            .accept_compressed(CompressionEncoding::Zstd)
            .accept_compressed(CompressionEncoding::Gzip);
        if config.disable_compression {
            server
        } else {
            // note: the order of those calls defines the priority
            // deflate/gzip has significantly higher CPU overhead according to our CPU profiling,
            // so we prefer zstd over gzip.
            server
                .send_compressed(CompressionEncoding::Zstd)
                .send_compressed(CompressionEncoding::Gzip)
        }
    }
}

#[async_trait]
impl<S> LogServerSvc for LogServerSvcHandler<S>
where
    S: LogStore + Clone + Sync + Send + 'static,
{
    async fn get_digest(
        &self,
        request: Request<GetDigestRequest>,
    ) -> Result<Response<GetDigestResponse>, Status> {
        let request = request.into_inner();
        let loglet_id = LogletId::from(request.loglet_id);
        let state = self
            .state_map
            .get_or_load(loglet_id, &self.log_store)
            .await
            .map_err(storage_error)?;
        let msg = GetDigest {
            header: restate_types::net::log_server::LogServerRequestHeader {
                loglet_id: request.loglet_id.into(),
                known_global_tail: LogletOffset::INVALID,
            },
            from_offset: request.from_offset.into(),
            to_offset: request.to_offset.into(),
        };

        let snapshot = self
            .log_store
            .read_snapshot(&state)
            .map_err(storage_error)?;
        let digest = self
            .log_store
            .get_records_digest(msg, snapshot)
            .await
            .map_err(storage_error)?;
        let response = GetDigestResponse {
            digest: Some(digest.into()),
        };
        Ok(Response::new(response))
    }

    async fn get_loglet_info(
        &self,
        request: Request<GetLogletInfoRequest>,
    ) -> Result<Response<GetLogletInfoResponse>, Status> {
        let request = request.into_inner();
        let loglet_id = LogletId::from(request.loglet_id);
        let state = self
            .state_map
            .get_or_load(loglet_id, &self.log_store)
            .await
            .map_err(storage_error)?;

        let local = state.local_progress();
        let header = LogServerResponseHeader::new(
            *local.tail(),
            local.trim_point(),
            state.known_global_tail(),
        );
        let info = LogletInfo {
            header,
            trim_point: local.trim_point(),
        };

        let response = GetLogletInfoResponse {
            info: Some(info.into()),
        };
        Ok(Response::new(response))
    }
}

/// Shutdown becomes `Unavailable`, which tells callers they may retry later
/// or elsewhere. Any other storage error is `Internal`.
fn storage_error(error: OperationError) -> Status {
    match error {
        OperationError::Shutdown(_) => Status::unavailable(error.to_string()),
        OperationError::Other(_) => Status::internal(error.to_string()),
    }
}
