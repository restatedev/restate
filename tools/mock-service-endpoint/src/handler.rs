// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::fmt::{Display, Formatter};
use std::num::NonZeroUsize;
use std::str::FromStr;
use std::sync::Arc;

use async_stream::{stream, try_stream};
use bytes::Bytes;
use futures::{Stream, StreamExt, pin_mut};
use http_body_util::{BodyStream, Either, Empty, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::{Request, Response};
use tokio::sync::watch;
use tracing::{debug, error};

use restate_service_protocol_v4::entry_codec::ServiceProtocolV4Codec;
use restate_service_protocol_v4::message_codec::Message;
use restate_service_protocol_v4::message_codec::proto::start_message::StateEntry;
use restate_service_protocol_v4::message_codec::proto::{
    CallCommandMessage, CallCompletionNotificationMessage, EndMessage, ErrorMessage,
    GetEagerStateCommandMessage, OneWayCallCommandMessage, OutputCommandMessage,
    SetStateCommandMessage, StartMessage, call_completion_notification_message,
    get_eager_state_command_message, output_command_message,
};
use restate_service_protocol_v4::message_codec::{Decoder, Encoder, EncodingError, proto};
use restate_types::errors::codes;
use restate_types::journal_v2::raw::{RawCommand, RawEntryError};
use restate_types::journal_v2::{CommandType, InputCommand, SetStateCommand};
use restate_types::service_protocol::ServiceProtocolVersion;

#[derive(Debug, thiserror::Error)]
enum FrameError {
    #[error(transparent)]
    EncodingError(EncodingError),
    #[error(transparent)]
    Hyper(hyper::Error),
    #[error("Stream ended before finished replay")]
    UnexpectedEOF,
    #[error("Journal does not contain expected messages")]
    InvalidJournal,
    #[error(transparent)]
    RawEntryError(#[from] RawEntryError),
    #[error(transparent)]
    Serde(#[from] serde_json::Error),
    #[error(transparent)]
    Prost(#[from] prost::DecodeError),
    #[error("The call failed: {0}")]
    CallFailed(String),
}

/// Holds back the handlers `gated_add` and `gated_call` of a counter until the gate of its key
/// is opened. A handler that waits at its gate has started, and stays in flight.
#[derive(Debug, Clone, Default)]
pub struct Gates(Arc<watch::Sender<GatesState>>);

#[derive(Debug, Default)]
struct GatesState {
    open: HashSet<String>,
    arrivals: HashMap<String, usize>,
}

impl Gates {
    /// Lets the handlers of the counter `key` pass, the waiting ones and the ones to come.
    pub fn open(&self, key: &str) {
        self.0.send_modify(|state| {
            state.open.insert(key.to_owned());
        });
    }

    /// Holds back the handlers of the counter `key` that arrive from now on.
    pub fn close(&self, key: &str) {
        self.0.send_modify(|state| {
            state.open.remove(key);
        });
    }

    /// Waits until handlers of the counter `key` have arrived at its gate `arrivals` times,
    /// counting the attempts of an invocation that is retried.
    pub async fn arrived(&self, key: &str, arrivals: usize) {
        let _ = self
            .0
            .subscribe()
            .wait_for(|state| state.arrivals.get(key).is_some_and(|n| *n >= arrivals))
            .await;
    }

    async fn pass(&self, key: &str) {
        self.0.send_modify(|state| {
            *state.arrivals.entry(key.to_owned()).or_default() += 1;
        });
        let _ = self
            .0
            .subscribe()
            .wait_for(|state| state.open.contains(key))
            .await;
    }
}

pub async fn serve(
    req: Request<Incoming>,
    gates: Gates,
) -> Result<
    Response<
        Either<Empty<Bytes>, StreamBody<impl Stream<Item = Result<Frame<Bytes>, Infallible>>>>,
    >,
    Infallible,
> {
    let (req_head, req_body) = req.into_parts();
    let mut split = req_head.uri.path().rsplit('/');
    let handler_name = if let Some(handler_name) = split.next() {
        handler_name
    } else {
        return Ok(Response::builder()
            .status(404)
            .body(Either::Left(Empty::new()))
            .unwrap());
    };
    if let Some("Counter") = split.next() {
    } else {
        return Ok(Response::builder()
            .status(404)
            .body(Either::Left(Empty::new()))
            .unwrap());
    };
    if let Some("invoke") = split.next() {
    } else {
        return Ok(Response::builder()
            .status(404)
            .body(Either::Left(Empty::new()))
            .unwrap());
    };

    let req_body = BodyStream::new(req_body);
    let mut decoder = Decoder::new(
        ServiceProtocolVersion::V5,
        NonZeroUsize::MAX,
        NonZeroUsize::MAX,
    );
    let mut encoder = Encoder::new(ServiceProtocolVersion::V5);

    let incoming = stream! {
        for await frame in req_body {
           match frame {
              Ok(frame) => {
                    if let Ok(data) = frame.into_data() {
                        decoder.push(data);
                        loop {
                            match decoder.consume_next() {
                                Ok(Some((_header, message))) => yield Ok(message),
                                Ok(None) => {
                                    break
                                },
                                Err(err) => yield Err(FrameError::EncodingError(err)),
                            }
                        }
                 }
              },
              Err(err) => yield Err(FrameError::Hyper(err)),
           };
        }
    };

    let handler: Handler = match handler_name.parse() {
        Ok(handler) => handler,
        Err(_err) => {
            return Ok(Response::builder()
                .status(404)
                .body(Either::Left(Empty::new()))
                .unwrap());
        }
    };

    let outgoing = handler
        .handle(incoming, gates)
        .map(move |message| match message {
            Ok(message) => Ok(Frame::data(encoder.encode(message))),
            Err(err) => {
                error!("Error handling stream: {err:?}");
                Ok(Frame::data(encoder.encode(error(err))))
            }
        });

    Ok(Response::builder()
        .status(200)
        .header("content-type", "application/vnd.restate.invocation.v5")
        .body(Either::Right(StreamBody::new(outgoing)))
        .unwrap())
}

pub enum Handler {
    Get,
    Add,
    /// Sends a one-way `add` to the counter of another key. Its input is
    /// `{"key": <key of the other counter>, "value": <value to add>}`, which it also returns.
    Relay,
    /// Like `add`, once the gate of its counter is open, see [`Gates`].
    GatedAdd,
    /// Once the gate of its counter is open, calls `gated_add` of another counter, waits for the
    /// new value of that counter, and stores it as its own value. Its input is the one of
    /// `relay`.
    GatedCall,
}

#[derive(serde::Deserialize)]
struct RelayRequest {
    key: String,
    value: i32,
}

#[derive(Debug, thiserror::Error)]
#[error("Invalid handler")]
pub struct InvalidHandler;

impl FromStr for Handler {
    type Err = InvalidHandler;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "get" => Ok(Self::Get),
            "add" => Ok(Self::Add),
            "relay" => Ok(Self::Relay),
            "gated_add" => Ok(Self::GatedAdd),
            "gated_call" => Ok(Self::GatedCall),
            _ => Err(InvalidHandler),
        }
    }
}

impl Display for Handler {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Get => write!(f, "get"),
            Self::Add => write!(f, "add"),
            Self::Relay => write!(f, "relay"),
            Self::GatedAdd => write!(f, "gated_add"),
            Self::GatedCall => write!(f, "gated_call"),
        }
    }
}

impl Handler {
    fn handle(
        self,
        incoming: impl Stream<Item = Result<Message, FrameError>>,
        gates: Gates,
    ) -> impl Stream<Item = Result<Message, FrameError>> {
        try_stream! {
            pin_mut!(incoming);
            match (incoming.next().await, incoming.next().await) {
                (Some(Ok(Message::Start(start_message))), Some(Ok(Message::InputCommand(input_command_bytes)))) => {
                    let input = RawCommand::new(CommandType::Input, input_command_bytes).decode::<ServiceProtocolV4Codec, InputCommand>()?;
                    let replay_count =  start_message.known_entries as usize - 1;
                    let mut replayed = Vec::with_capacity(replay_count);
                    for _ in 0..replay_count {
                        let message = incoming.next().await.ok_or(FrameError::UnexpectedEOF)??;
                        replayed.push(message);
                    }

                    debug!("Handling request to {self} with {} known entries",  start_message.known_entries);

                    match self {
                        Handler::Get => {
                            for await message in Self::handle_get(start_message, input, replayed) {
                                yield message?
                            }
                        },
                        Handler::Add => {
                            for await message in Self::handle_add(start_message, input, replayed) {
                                yield message?
                            }
                        },
                        Handler::Relay => {
                            for await message in Self::handle_relay(input, replayed) {
                                yield message?
                            }
                        },
                        Handler::GatedAdd => {
                            for await message in Self::handle_gated_add(start_message, input, replayed, gates) {
                                yield message?
                            }
                        },
                        Handler::GatedCall => {
                            // The journal says how far the invocation got.
                            let called = replayed.iter().any(|message| matches!(message, Message::CallCommand(_)));
                            let mut result = None;
                            for message in &replayed {
                                if let Some(value) = call_result(message)? {
                                    result = Some(value);
                                }
                            }
                            let stored = replayed.iter().any(|message| matches!(message, Message::SetStateCommand(_)));
                            let answered = replayed.iter().any(|message| matches!(message, Message::OutputCommand(_)));

                            // With its first command the partition learns which deployment the
                            // invocation runs on. From then on it is one that can make calls.
                            if !replayed.iter().any(|message| matches!(message, Message::GetEagerStateCommand(_))) {
                                yield get_state(read_counter(&start_message.state_map));
                            }
                            if !called {
                                gates.pass(&start_message.key).await;
                                let request: RelayRequest = serde_json::from_slice(input.payload.as_ref())?;
                                yield call_gated_add(request);
                            }
                            // The result arrives while the invocation stays connected.
                            let result = loop {
                                if let Some(result) = result.take() {
                                    break result;
                                }
                                let message = incoming.next().await.ok_or(FrameError::UnexpectedEOF)??;
                                result = call_result(&message)?;
                            };
                            if !stored {
                                yield set_state(result.clone());
                            }
                            if !answered {
                                yield output(result);
                            }
                            yield end();
                        },
                    };
                },
                _ => {Err(FrameError::InvalidJournal)?; return},
            };

            // drain incoming
            while let Some(msg) = incoming.next().await {
                if msg.is_err() {
                    break;
                }
            }

        }
    }

    fn handle_get(
        start_message: StartMessage,
        _input: InputCommand,
        replayed: Vec<Message>,
    ) -> impl Stream<Item = Result<Message, FrameError>> {
        try_stream! {
            let counter = read_counter(&start_message.state_map);
            match replayed.len() {
                0 => {
                    yield get_state(counter.clone());
                    yield output(counter.unwrap_or_else(|| "0".into()));
                    yield end();
                },
                1 => {
                    yield output(counter.unwrap_or_else(|| "0".into()));
                    yield end();
                }
                2=> {
                    yield end();
                }
                _ => {Err(FrameError::InvalidJournal)?; return},
            }
        }
    }

    fn handle_relay(
        input: InputCommand,
        replayed: Vec<Message>,
    ) -> impl Stream<Item = Result<Message, FrameError>> {
        try_stream! {
            // Besides its commands, the journal holds the notification with the id of the
            // invocation that the one-way call started.
            let sent = replayed.iter().any(|message| matches!(message, Message::OneWayCallCommand(_)));
            let answered = replayed.iter().any(|message| matches!(message, Message::OutputCommand(_)));
            if !sent {
                let request: RelayRequest = serde_json::from_slice(input.payload.as_ref())?;
                yield one_way_add(request);
            }
            if !answered {
                yield output(input.payload);
            }
            yield end();
        }
    }

    fn handle_gated_add(
        start_message: StartMessage,
        input: InputCommand,
        replayed: Vec<Message>,
        gates: Gates,
    ) -> impl Stream<Item = Result<Message, FrameError>> {
        try_stream! {
            let stored = replayed.iter().find_map(|message| match message {
                Message::SetStateCommand(set_state_bytes) => Some(set_state_bytes.clone()),
                _ => None,
            });
            let answered = replayed.iter().any(|message| matches!(message, Message::OutputCommand(_)));

            let value = match stored {
                Some(set_state_bytes) => {
                    RawCommand::new(CommandType::SetState, set_state_bytes)
                        .decode::<ServiceProtocolV4Codec, SetStateCommand>()?
                        .value
                }
                None => {
                    gates.pass(&start_message.key).await;
                    let value = match read_counter(&start_message.state_map) {
                        Some(counter) => {
                            let to_add: i32 = serde_json::from_slice(input.payload.as_ref())?;
                            let current: i32 = serde_json::from_slice(counter.as_ref())?;
                            Bytes::from(serde_json::to_vec(&(to_add + current))?)
                        }
                        None => input.payload,
                    };
                    yield set_state(value.clone());
                    value
                }
            };
            if !answered {
                yield output(value);
            }
            yield end();
        }
    }

    fn handle_add(
        start_message: StartMessage,
        input: InputCommand,
        replayed: Vec<Message>,
    ) -> impl Stream<Item = Result<Message, FrameError>> {
        try_stream! {
                let counter = read_counter(&start_message.state_map);
                match replayed.len() {
                    0 => {
                        yield get_state(counter.clone());

                        let next_value = match counter {
                            Some(ref counter) => {
                                let to_add: i32 = serde_json::from_slice(input.payload.as_ref())?;
                                let current: i32 = serde_json::from_slice(counter.as_ref())?;

                                serde_json::to_vec(&(to_add + current))?.into()
                            }
                            None => input.payload,
                        };

                        yield set_state(next_value.clone());
                        yield output(next_value);
                        yield end();
                    },
                    1 => {
                        let next_value = match counter {
                            Some(ref counter) => {
                                let to_add: i32 = serde_json::from_slice(input.payload.as_ref())?;
                                let current: i32 = serde_json::from_slice(counter.as_ref())?;

                                serde_json::to_vec(&(to_add + current))?.into()
                            }
                            None => input.payload,
                        };

                        yield set_state(next_value.clone());
                        yield output(next_value);
                        yield end();
                    }
                    2 => {
                        let set_value = match &replayed[1] {
                            Message::SetStateCommand(set_state_bytes) => {
                                let set = RawCommand::new(CommandType::SetState, set_state_bytes.clone()).decode::<ServiceProtocolV4Codec, SetStateCommand>()?;
                                set.value
                            },
                             _ => {Err(FrameError::InvalidJournal)?; return},
                        };
                        yield output(set_value);
                        yield end();
                    }
                    3 => {
                        yield end();
                    }
                    _ => {Err(FrameError::InvalidJournal)?; return},
                }
        }
    }
}

fn read_counter(state_map: &[StateEntry]) -> Option<Bytes> {
    let entry = state_map
        .iter()
        .find(|entry| entry.key.as_ref() == b"counter")?;
    Some(entry.value.clone())
}

fn get_state(counter: Option<Bytes>) -> Message {
    debug!(
        "Yielding GetStateEntryMessage with value {}",
        LossyDisplay(counter.as_deref())
    );

    Message::GetEagerStateCommand(
        prost::Message::encode_to_vec(&GetEagerStateCommandMessage {
            key: "counter".into(),
            result: Some(match counter {
                Some(ref counter) => get_eager_state_command_message::Result::Value(proto::Value {
                    content: counter.clone(),
                }),
                None => get_eager_state_command_message::Result::Void(proto::Void {}),
            }),
            name: Default::default(),
        })
        .into(),
    )
}

fn set_state(value: Bytes) -> Message {
    debug!(
        "Yielding SetStateEntryMessage with value {}",
        LossyDisplay(Some(&value))
    );

    Message::SetStateCommand(
        prost::Message::encode_to_vec(&SetStateCommandMessage {
            name: String::new(),
            key: "counter".into(),
            value: Some(proto::Value { content: value }),
        })
        .into(),
    )
}

fn one_way_add(request: RelayRequest) -> Message {
    debug!(
        "Yielding OneWayCallCommandMessage to add {} to {}",
        request.value, request.key
    );

    Message::OneWayCallCommand(
        prost::Message::encode_to_vec(&OneWayCallCommandMessage {
            service_name: "Counter".into(),
            handler_name: "add".into(),
            parameter: request.value.to_string().into(),
            key: request.key,
            invocation_id_notification_idx: 1,
            ..OneWayCallCommandMessage::default()
        })
        .into(),
    )
}

/// The completion ids of the call that `gated_call` makes.
const CALL_INVOCATION_ID_COMPLETION_ID: u32 = 1;
const CALL_RESULT_COMPLETION_ID: u32 = 2;

fn call_gated_add(request: RelayRequest) -> Message {
    debug!(
        "Yielding CallCommandMessage to add {} to {}",
        request.value, request.key
    );

    Message::CallCommand(
        prost::Message::encode_to_vec(&CallCommandMessage {
            service_name: "Counter".into(),
            handler_name: "gated_add".into(),
            parameter: request.value.to_string().into(),
            key: request.key,
            invocation_id_notification_idx: CALL_INVOCATION_ID_COMPLETION_ID,
            result_completion_id: CALL_RESULT_COMPLETION_ID,
            ..CallCommandMessage::default()
        })
        .into(),
    )
}

/// The value that the call of `gated_call` returned, if `message` is its result.
fn call_result(message: &Message) -> Result<Option<Bytes>, FrameError> {
    let Message::CallCompletionNotification(notification) = message else {
        return Ok(None);
    };
    let notification: CallCompletionNotificationMessage =
        prost::Message::decode(notification.clone())?;
    if notification.completion_id != CALL_RESULT_COMPLETION_ID {
        return Ok(None);
    }
    match notification.result {
        Some(call_completion_notification_message::Result::Value(value)) => Ok(Some(value.content)),
        result => Err(FrameError::CallFailed(format!("{result:?}"))),
    }
}

fn output(value: Bytes) -> Message {
    debug!(
        "Yielding OutputEntryMessage with result {}",
        LossyDisplay(Some(&value))
    );

    Message::OutputCommand(
        prost::Message::encode_to_vec(&OutputCommandMessage {
            name: String::new(),
            result: Some(output_command_message::Result::Value(proto::Value {
                content: value,
            })),
        })
        .into(),
    )
}

fn end() -> Message {
    debug!("Yielding EndMessage");

    Message::End(EndMessage {})
}

fn error(err: FrameError) -> Message {
    let code = match err {
        FrameError::EncodingError(_) => codes::PROTOCOL_VIOLATION,
        FrameError::Hyper(_) => codes::INTERNAL,
        FrameError::UnexpectedEOF => codes::PROTOCOL_VIOLATION,
        FrameError::InvalidJournal => codes::JOURNAL_MISMATCH,
        FrameError::RawEntryError(_) => codes::PROTOCOL_VIOLATION,
        FrameError::Serde(_) => codes::INTERNAL,
        FrameError::Prost(_) => codes::PROTOCOL_VIOLATION,
        FrameError::CallFailed(_) => codes::INTERNAL,
    };
    Message::Error(ErrorMessage {
        code: code.into(),
        message: err.to_string(),
        ..ErrorMessage::default()
    })
}

struct LossyDisplay<'a>(Option<&'a [u8]>);
impl Display for LossyDisplay<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Some(bytes) => write!(f, "{}", String::from_utf8_lossy(bytes)),
            None => write!(f, "<empty>"),
        }
    }
}
