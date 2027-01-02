//! The engine handles incoming and outgoing frames and messages to reduce
//! transferring frames/messages over channels

use std::io;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use fe2o3_amqp_types::definitions::{self, AmqpError};
use fe2o3_amqp_types::performatives::Close;
use futures_util::{FutureExt, SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc::Receiver;
use tokio::task::JoinHandle;

use crate::control::ConnectionControl;
use crate::endpoint::{IncomingChannel, OutgoingChannel};
use crate::frames::amqp::{self, Frame, FrameBody};
use crate::session::frame::{SessionFrame, SessionFrameBody};
use crate::transport::Transport;
use crate::util::{
    engine_outcome::{EngineOutcome, EngineOutcomeSender},
    Running,
};
use crate::{endpoint, transport, SendBound};

use super::ConnectionStopReason;
use super::{heartbeat::HeartBeat, ConnectionState};
use super::{AllocSessionError, ConnectionInnerError, ConnectionStateError, Error, OpenError};

#[derive(Debug)]
pub(crate) struct ConnectionEngine<Io, C> {
    transport: Transport<Io, amqp::Frame>,
    connection: C,
    control: Receiver<ConnectionControl>,
    outgoing_session_frames: Receiver<SessionFrame>,
    heartbeat: HeartBeat,
    write_pending: bool,
    retired_allocations: crate::completion::Retired<OutgoingChannel>,
}

impl<Io, C> ConnectionEngine<Io, C>
where
    Io: AsyncRead + AsyncWrite + Unpin,
    C: endpoint::Connection,
{
    /// The shared cell holding why the connection stopped, on the connection
    /// object and shared with the sessions and the handle
    pub(crate) fn connection_stop_reason(&self) -> &Arc<OnceLock<ConnectionStopReason>> {
        self.connection.connection_stop_reason()
    }

    /// The negotiated max frame size (encoder max frame length) of this
    /// connection, i.e. the maximum length of the frame data (excluding the
    /// 4-byte size prefix) that the transport encoder will emit.
    ///
    /// Per AMQP 1.0 §2.7.1 the `max-frame-size` field of the Open performative
    /// is directional: it is the largest frame the advertising peer can
    /// accept, and a peer MUST NOT send frames larger than its partner can
    /// handle. The outbound limit is therefore derived from the *remote*
    /// value (clamped to at least `MIN_MAX_FRAME_SIZE`), not from the minimum
    /// of the two advertised values. This is the same value the transport
    /// encoder enforces, so link-level splitting that respects it guarantees
    /// every frame fits.
    ///
    /// The value is final once the Open exchange completes in `open_inner`,
    /// i.e. before any `ConnectionHandle` is created.
    pub(crate) fn max_frame_size(&self) -> usize {
        self.transport.encoder_max_frame_size()
    }
}

cfg_not_wasm32! {
    impl<Io, C> ConnectionEngine<Io, C>
    where
        Io: AsyncRead + AsyncWrite + std::fmt::Debug + Send + Unpin + 'static,
        C: endpoint::Connection<State = ConnectionState> + std::fmt::Debug + Send + Sync + 'static,
        C::AllocError: Into<AllocSessionError>,
        C::CloseError: From<transport::Error>,
        C::OpenError: From<transport::Error>,
        ConnectionInnerError: From<C::Error> + From<C::OpenError> + From<C::CloseError>,
        ConnectionStateError: From<C::OpenError> + From<C::CloseError>,
        OpenError: From<C::OpenError>,
    {
        pub fn spawn(self) -> (JoinHandle<()>, EngineOutcome<Error>) {
            let (tx, rx) = EngineOutcome::channel();
            let handle = tokio::spawn(self.event_loop(tx));
            (handle, rx)
        }
    }
}

cfg_wasm32! {
    impl<Io, C> ConnectionEngine<Io, C>
    where
        Io: AsyncRead + AsyncWrite + std::fmt::Debug + SendBound + Unpin + 'static,
        C: endpoint::Connection<State = ConnectionState> + std::fmt::Debug + Send + Sync + 'static,
        C::AllocError: Into<AllocSessionError>,
        C::CloseError: From<transport::Error>,
        C::OpenError: From<transport::Error>,
        ConnectionInnerError: From<C::Error> + From<C::OpenError> + From<C::CloseError>,
        ConnectionStateError: From<C::OpenError> + From<C::CloseError>,
        OpenError: From<C::OpenError>,
    {
        pub fn spawn_local(
            self
        ) -> (JoinHandle<()>, EngineOutcome<Error>) {
            let (tx, rx) = EngineOutcome::channel();
            let handle = tokio::task::spawn_local(self.event_loop(tx));
            (handle, rx)
        }

        pub fn spawn_on_local_set(
            self,
            local_set: &tokio::task::LocalSet,
        ) -> (JoinHandle<()>, EngineOutcome<Error>) {
            let (tx, rx) = EngineOutcome::channel();
            let handle = local_set.spawn_local(self.event_loop(tx));
            (handle, rx)
        }
    }
}

impl<Io, C> ConnectionEngine<Io, C>
where
    Io: AsyncRead + AsyncWrite + std::fmt::Debug + SendBound + Unpin + 'static,
    C: endpoint::Connection<State = ConnectionState> + std::fmt::Debug + Send + Sync + 'static,
    C::AllocError: Into<AllocSessionError>,
    C::CloseError: From<transport::Error>,
    C::OpenError: From<transport::Error>,
    ConnectionInnerError: From<C::Error> + From<C::OpenError> + From<C::CloseError>,
    ConnectionStateError: From<C::OpenError> + From<C::CloseError>,
    OpenError: From<C::OpenError>,
{
    async fn close_connection(
        &mut self,
        error: Option<definitions::Error>,
    ) -> Result<Running, ConnectionInnerError> {
        match self.connection.local_state() {
            ConnectionState::Start
            | ConnectionState::HeaderReceived
            | ConnectionState::HeaderSent
            | ConnectionState::HeaderExchange => Err(ConnectionInnerError::IllegalState),
            ConnectionState::OpenPipe
            | ConnectionState::OpenClosePipe
            | ConnectionState::OpenReceived
            | ConnectionState::OpenSent
            | ConnectionState::Opened => {
                self.connection
                    .send_close(&mut self.transport, error)
                    .await?;
                let (channel, close) = self.wait_for_remote_close(false).await?;
                self.connection.on_incoming_close(channel, close)?;
                Ok(Running::Stop)
            }
            ConnectionState::CloseReceived => {
                self.connection
                    .send_close(&mut self.transport, error)
                    .await?;
                Ok(Running::Stop)
            }
            ConnectionState::ClosePipe | ConnectionState::CloseSent => {
                let (channel, close) = self.wait_for_remote_close(false).await?;
                self.connection.on_incoming_close(channel, close)?;
                Ok(Running::Stop)
            }
            ConnectionState::Discarding => {
                let (channel, close) = self.wait_for_remote_close(true).await?;
                self.connection.on_incoming_close(channel, close)?;
                Ok(Running::Stop)
            }
            ConnectionState::End => Ok(Running::Stop),
        }
    }

    async fn wait_for_remote_close(
        &mut self,
        discard_other: bool,
    ) -> Result<(IncomingChannel, Close), ConnectionInnerError> {
        loop {
            let frame = self.transport.next().await.ok_or_else(|| {
                transport::Error::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "Expecting remote close",
                ))
            })??;

            match frame.body {
                FrameBody::Close(close) => return Ok((IncomingChannel(frame.channel), close)),
                _ => {
                    if !discard_other {
                        self.on_incoming(frame).await?;
                    }
                }
            }
        }
    }

    async fn open_inner(&mut self) -> Result<(), OpenError> {
        self.connection.send_open(&mut self.transport).await?;

        // Wait for an Open
        let frame = match self.transport.next().await {
            Some(frame) => match frame {
                Ok(fr) => fr,
                Err(error) => return Err(error.into()),
            },
            None => {
                return Err(OpenError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "Expecting an Open frame",
                )))
            }
        };
        let Frame { channel, body } = frame;
        let channel = endpoint::IncomingChannel(channel);
        let remote_open = match body {
            FrameBody::Open(open) => open,
            FrameBody::Close(close) => match close.error {
                Some(error) => return Err(OpenError::RemoteClosedWithError(error)),
                None => return Err(OpenError::RemoteClosed),
            },
            _ => return Err(OpenError::IllegalState),
        };

        // Handle incoming remote_open
        let remote_max_frame_size = remote_open.max_frame_size.0 as usize;
        let remote_idle_timeout = remote_open.idle_time_out;
        self.connection.on_incoming_open(channel, remote_open)?;

        // update transport setting
        let local_max_frame_size = self.connection.local_open().max_frame_size.0 as usize;
        self.transport
            .set_incoming_channel_max(self.connection.local_open().channel_max.0)
            .set_encoder_max_frame_size(remote_max_frame_size)
            .set_decoder_max_frame_size(local_max_frame_size);

        // Set heartbeat here because in pipelined-open, the Open frame
        // may be recved after mux loop is started
        match &remote_idle_timeout {
            Some(0) | None => self.heartbeat = HeartBeat::never(),
            Some(millis) => {
                let period = Duration::from_millis(*millis as u64);
                self.heartbeat = HeartBeat::new(period);
            }
        };

        Ok(())
    }

    /// Open Connection without starting the Engine::event_loop()
    pub(crate) async fn open(
        transport: Transport<Io, amqp::Frame>,
        connection: C,
        control: Receiver<ConnectionControl>,
        outgoing_session_frames: Receiver<SessionFrame>,
    ) -> Result<Self, OpenError> {
        let mut engine = Self {
            transport,
            connection,
            control,
            outgoing_session_frames,
            heartbeat: HeartBeat::never(),
            write_pending: false,
            retired_allocations: Default::default(),
        };

        match engine.open_inner().await {
            Ok(_) => Ok(engine),
            Err(error) => {
                // The opening's failure is how it ended: what closing the
                // connection after it meets does not replace it.
                engine.transport.report_open_failed(&error);
                let _ = engine.close_connection(None).await;
                Err(error)
            }
        }
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(skip_all))]
    async fn forward_to_session(
        &mut self,
        channel: IncomingChannel,
        frame: SessionFrame,
    ) -> Result<(), ConnectionInnerError> {
        match &self.connection.local_state() {
            // A peer's session frames can cross our Close (AMQP 1.0
            // section 2.4.6). Keep receiving until its Close; on_control has
            // already closed and drained the outgoing queue before our Close.
            ConnectionState::Opened | ConnectionState::CloseSent => {}
            _ => return Err(ConnectionInnerError::IllegalState),
        };

        match self.connection.session_tx_by_incoming_channel(channel) {
            Some(tx) => tx.send(frame).await?,
            None => return Err(ConnectionInnerError::NotFound(None)),
        };
        Ok(())
    }

    // The connection is the sole writer to a Session's incoming queue.
    // Its reader may itself be waiting to enqueue several outgoing frames.
    // Keep that FIFO moving without reading a second incoming frame. Leave
    // route removal and closed-receiver handling to the original dispatch.
    async fn await_session_room(
        &mut self,
        channel: IncomingChannel,
    ) -> Result<(), ConnectionInnerError> {
        let Some(tx) = self
            .connection
            .session_tx_by_incoming_channel(channel)
            .filter(|tx| tx.capacity() == 0)
            .cloned()
        else {
            return Ok(());
        };
        loop {
            tokio::select! {
                biased;
                _ = tx.reserve() => return Ok(()),
                result = self.transport.flush(), if self.write_pending => {
                    result?;
                    self.write_pending = false;
                }
                frame = self.outgoing_session_frames.recv(), if !self.write_pending => {
                    let Some(frame) = frame else { return Ok(()) };
                    self.on_outgoing_session_frames(frame).await?;
                }
            }
        }
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(name = "RECV", skip_all))]
    async fn on_incoming(&mut self, frame: Frame) -> Result<Running, ConnectionInnerError> {
        #[cfg(feature = "tracing")]
        tracing::trace!(?frame);
        #[cfg(feature = "log")]
        log::trace!("RECV frame={:?}", frame);

        // In the DISCARDING state, any incoming frames on the connection MUST
        // be silently discarded until the peer's close frame is received
        // (AMQP 1.0 section 2.4.6).
        if matches!(self.connection.local_state(), ConnectionState::Discarding)
            && !matches!(frame.body, FrameBody::Close(_))
        {
            return Ok(Running::Continue);
        }

        let Frame { channel, body } = frame;
        if matches!(self.connection.local_state(), ConnectionState::Opened)
            && !matches!(
                body,
                FrameBody::Open(_) | FrameBody::Begin(_) | FrameBody::Close(_) | FrameBody::Empty
            )
        {
            self.await_session_room(IncomingChannel(channel)).await?;
        }
        let channel = IncomingChannel(channel);
        match body {
            FrameBody::TransferRefused(_) => {
                if matches!(self.connection.local_state(), ConnectionState::Opened) {
                    if let Some(tx) = self.connection.session_tx_by_incoming_channel(channel) {
                        let _ = tx
                            .send(SessionFrame::new(
                                channel,
                                SessionFrameBody::TransferRefused,
                            ))
                            .await;
                    }
                }
            }
            FrameBody::Open(open) => {
                let remote_idle_timeout = open.idle_time_out;
                self.connection.on_incoming_open(channel, open)?;

                // Set heartbeat here because in pipelined-open, the Open frame
                // may be recved after mux loop is started
                match &remote_idle_timeout {
                    Some(millis) => {
                        let period = Duration::from_millis(*millis as u64);
                        self.heartbeat = HeartBeat::new(period);
                    }
                    None => self.heartbeat = HeartBeat::never(),
                };
            }
            FrameBody::Begin(begin) => {
                self.connection.on_incoming_begin(channel, begin).await?;
            }
            FrameBody::Attach(attach) => {
                let sframe = SessionFrame::new(channel, SessionFrameBody::Attach(attach));
                self.forward_to_session(channel, sframe).await?;
            }
            FrameBody::Flow(flow) => {
                let sframe = SessionFrame::new(channel, SessionFrameBody::Flow(flow));
                self.forward_to_session(channel, sframe).await?;
            }
            FrameBody::Transfer {
                performative,
                payload,
            } => {
                let sframe = SessionFrame::new(
                    channel,
                    SessionFrameBody::Transfer {
                        performative,
                        payload,
                    },
                );
                self.forward_to_session(channel, sframe).await?;
            }
            FrameBody::Disposition(disposition) => {
                let sframe = SessionFrame::new(channel, SessionFrameBody::Disposition(disposition));
                self.forward_to_session(channel, sframe).await?;
            }
            FrameBody::Detach(detach) => {
                let sframe = SessionFrame::new(channel, SessionFrameBody::Detach(detach));
                self.forward_to_session(channel, sframe).await?;
            }
            FrameBody::End(end) => {
                self.connection.on_incoming_end(channel, end).await?;
            }
            FrameBody::Close(close) => {
                let result = self
                    .connection
                    .on_incoming_close(channel, close)
                    .map_err(ConnectionInnerError::from);
                // The accepted Close, before any queue drain or Close reply.
                self.transport
                    .report_connection_ended(result.as_ref().map(|_| ()));
                if matches!(
                    self.connection.local_state(),
                    ConnectionState::CloseReceived
                ) {
                    self.outgoing_session_frames.close();
                    while self.outgoing_session_frames.try_recv().is_ok() {}

                    self.connection
                        .send_close(&mut self.transport, None)
                        .await?;
                }
                result?;
            }
            FrameBody::Empty => {
                // do nothing, IdleTimeout is tracked by Transport
            }
        }

        match self.connection.local_state() {
            ConnectionState::End => Ok(Running::Stop),
            _ => Ok(Running::Continue),
        }
    }

    #[inline]
    #[cfg_attr(feature = "tracing", tracing::instrument(skip_all))]
    async fn on_control(
        &mut self,
        control: ConnectionControl,
    ) -> Result<Running, ConnectionInnerError> {
        #[cfg(feature = "tracing")]
        tracing::debug!("{}", control);
        #[cfg(feature = "log")]
        log::debug!("{}", control);
        for channel in self.retired_allocations.take() {
            self.connection.deallocate_session(channel);
        }
        match control {
            ConnectionControl::Close(error) => {
                // Record a locally initiated close with an error before the
                // channels close, so sessions and links observe the local
                // error regardless of how the peer responds.
                if let Some(error) = &error {
                    self.connection.set_connection_stop_reason(
                        ConnectionStopReason::ClosedWithError(error.clone()),
                    );
                }
                self.outgoing_session_frames.close();
                while let Some(frame) = self.outgoing_session_frames.recv().await {
                    self.on_outgoing_session_frames(frame).await?;
                }

                self.connection
                    .send_close(&mut self.transport, error)
                    .await?;
            }
            ConnectionControl::AllocateSession { tx, responder } => {
                let result = self.connection.allocate_session(tx).map_err(Into::into);
                let retired = self.retired_allocations.clone();
                responder.on_untaken(move |result| {
                    if let Ok(channel) = result {
                        retired.push(*channel);
                    }
                });
                let _ = responder.send(result);
                for channel in self.retired_allocations.take() {
                    self.connection.deallocate_session(channel);
                }
            }
            ConnectionControl::DeallocateSession(session_id) => {
                self.connection.deallocate_session(session_id)
            }
        }

        match self.connection.local_state() {
            ConnectionState::End => Ok(Running::Stop),
            _ => Ok(Running::Continue),
        }
    }

    #[inline]
    #[cfg_attr(feature = "tracing", tracing::instrument(name = "SEND", skip_all))]
    async fn on_outgoing_session_frames(
        &mut self,
        frame: SessionFrame,
    ) -> Result<Running, ConnectionInnerError> {
        match self.connection.local_state() {
            ConnectionState::Opened => {}
            ConnectionState::CloseReceived => return Ok(Running::Continue),
            _ => return Err(ConnectionInnerError::IllegalState),
        }

        if frame
            .session_route
            .as_ref()
            .is_some_and(|route| route.upgrade().is_none())
        {
            return Ok(Running::Continue);
        }
        let SessionFrame {
            detached,
            channel,
            mut body,
            queue_slot: _queue_slot,
            ..
        } = frame;
        if detached.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire)) {
            // The session counts on the window this Flow announces, which is
            // for its other links too.
            let SessionFrameBody::Flow(flow) = &mut body else {
                return Ok(Running::Continue);
            };
            *flow = Flow {
                next_incoming_id: flow.next_incoming_id,
                incoming_window: flow.incoming_window,
                next_outgoing_id: flow.next_outgoing_id,
                outgoing_window: flow.outgoing_window,
                handle: None,
                delivery_count: None,
                link_credit: None,
                available: None,
                drain: false,
                echo: false,
                properties: None,
            };
        }
        let channel = OutgoingChannel(channel);
        let frame = match body {
            SessionFrameBody::TransferRefused => unreachable!("incoming-only refused Transfer"),
            SessionFrameBody::Begin(begin) => self.connection.on_outgoing_begin(channel, begin)?,
            SessionFrameBody::Attach(attach) => Frame::new(channel, FrameBody::Attach(attach)),
            SessionFrameBody::Flow(flow) => Frame::new(channel, FrameBody::Flow(flow)),
            SessionFrameBody::Transfer {
                performative,
                payload,
            } => Frame::new(
                channel,
                FrameBody::Transfer {
                    performative,
                    payload,
                },
            ),
            SessionFrameBody::Disposition(disposition) => {
                Frame::new(channel, FrameBody::Disposition(disposition))
            }
            SessionFrameBody::DispositionEcho(mut disposition) => {
                if let Err(transport::Error::FrameSizeExceeded(_)) =
                    crate::frames::amqp::check_control(&disposition, self.max_frame_size())
                {
                    disposition.state = None;
                }
                Frame::new(channel, FrameBody::Disposition(disposition))
            }
            SessionFrameBody::Detach(detach) => Frame::new(channel, FrameBody::Detach(detach)),
            SessionFrameBody::End(end) => self.connection.on_outgoing_end(channel, end)?,
        };

        #[cfg(feature = "tracing")]
        tracing::trace!(channel = frame.channel, frame = ?frame.body);
        #[cfg(feature = "log")]
        log::trace!("SEND channel = {}, frame = {:?}", frame.channel, frame.body);
        // The engine admits one frame, then flushes it concurrently with reads.
        // `feed` cannot wait on a previous write in the normal event loop because
        // its outbound branch is disabled until that write has flushed.
        self.transport.feed(frame).await?;
        self.write_pending = true;
        Ok(Running::Continue)
    }

    #[inline]
    async fn on_heartbeat(&mut self) -> Result<Running, ConnectionInnerError> {
        match &self.connection.local_state() {
            ConnectionState::Start | ConnectionState::CloseSent => return Ok(Running::Continue),
            ConnectionState::End => return Ok(Running::Stop),
            _ => {}
        }

        let frame = Frame::empty();
        // The engine admits one frame, then flushes it concurrently with reads.
        // `feed` cannot wait on a previous write in the normal event loop because
        // its outbound branch is disabled until that write has flushed.
        self.transport.feed(frame).await?;
        self.write_pending = true;
        Ok(Running::Continue)
    }

    #[inline]
    async fn on_error(
        &mut self,
        error: &ConnectionInnerError,
    ) -> Result<Running, ConnectionInnerError> {
        match error {
            ConnectionInnerError::TransportError(_) => Ok(Running::Stop),
            // The stream that ended while the connection was open gets the
            // Close an illegal state does.
            ConnectionInnerError::IllegalState | ConnectionInnerError::IncomingClosed => {
                let error = definitions::Error::new(AmqpError::IllegalState, None, None);
                self.close_connection(Some(error)).await?;
                Ok(Running::Stop)
            }
            ConnectionInnerError::NotImplemented(description) => {
                let error =
                    definitions::Error::new(AmqpError::NotImplemented, description.clone(), None);
                self.close_connection(Some(error)).await?;
                Ok(Running::Stop)
            }
            ConnectionInnerError::NotFound(description) => {
                let error = definitions::Error::new(AmqpError::NotFound, description.clone(), None);
                self.close_connection(Some(error)).await?;
                Ok(Running::Stop)
            }
            ConnectionInnerError::RemoteClosed | ConnectionInnerError::RemoteClosedWithError(_) => {
                self.close_connection(None).await
            }
        }
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(name = "Connection::event_loop", skip(self), fields(container_id = %self.connection.local_open().container_id)))]
    async fn event_loop(mut self, tx: EngineOutcomeSender<Error>) {
        let mut outcome = Ok(());
        loop {
            let result = tokio::select! {
                _ = self.retired_allocations.ready() => {
                    for channel in self.retired_allocations.take() {
                        self.connection.deallocate_session(channel);
                    }
                    Ok(Running::Continue)
                },
                _ = self.heartbeat.next(), if !self.write_pending => self.on_heartbeat().await,
                progress = self.transport.next_event(self.write_pending) => {
                    let incoming = match progress {
                        transport::DuplexEvent::Flushed => {
                            self.write_pending = false;
                            continue;
                        }
                        transport::DuplexEvent::Incoming(incoming) => incoming,
                    };
                    let result = match incoming {
                        Some(incoming) => {
                            match incoming {
                                Ok(frame) => self.on_incoming(frame).await,
                                Err(err) => Err(err.into()),
                            }
                        },
                        None => {
                            // Incoming stream is closed

                            match self.connection.local_state() {
                                ConnectionState::Start
                                | ConnectionState::HeaderReceived
                                | ConnectionState::HeaderSent
                                | ConnectionState::HeaderExchange
                                | ConnectionState::OpenPipe
                                | ConnectionState::OpenClosePipe
                                | ConnectionState::OpenReceived
                                | ConnectionState::OpenSent
                                | ConnectionState::Opened
                                | ConnectionState::CloseReceived
                                | ConnectionState::CloseSent => Err(ConnectionInnerError::IncomingClosed),
                                ConnectionState::ClosePipe
                                | ConnectionState::Discarding
                                | ConnectionState::End => Ok(Running::Stop),
                            }
                        },
                    };

                    result
                },
                control = self.control.recv() => {
                    match control {
                        Some(control) => self.on_control(control).await,
                        None => {
                            // All control channel are dropped (which is impossible)
                            // Finish closing the connection
                            loop {
                                match self.connection.local_state() {
                                    ConnectionState::Opened
                                    | ConnectionState::CloseReceived
                                    | ConnectionState::OpenSent
                                    | ConnectionState::OpenPipe => {
                                        if let Err(_err) = self.on_control(ConnectionControl::Close(None)).await {
                                            #[cfg(feature = "tracing")]
                                            tracing::error!("err {:?}", _err);
                                            #[cfg(feature = "log")]
                                            log::error!("err {:?}", _err);
                                        }
                                    }
                                    ConnectionState::Discarding
                                    | ConnectionState::CloseSent
                                    | ConnectionState::OpenClosePipe
                                    | ConnectionState::ClosePipe => {
                                        match self.transport.next().await {
                                            Some(Ok(frame)) => {
                                                let _ = self.on_incoming(frame).await;
                                            },
                                            Some(Err(_err)) => {
                                                #[cfg(feature = "tracing")]
                                                tracing::error!("err {:?}", _err);
                                                #[cfg(feature = "log")]
                                                log::error!("err {:?}", _err);
                                            },
                                            None => break
                                        }
                                    },
                                    ConnectionState::End => break,
                                    _ => break, // This should not happen
                                }
                            }

                            Ok(Running::Stop)
                        }
                    }
                },
                // A drained output must stay disabled while waiting for the peer.
                Some(frame) = self.outgoing_session_frames.recv(), if !self.write_pending => {
                    self.on_outgoing_session_frames(frame).await
                }
            };

            let running = match result {
                Ok(running) => running,
                Err(error) => {
                    #[cfg(feature = "tracing")]
                    tracing::error!("{:?}", error);
                    #[cfg(feature = "log")]
                    log::error!("{:?}", error);
                    // The first failure is how the engine ended: what its
                    // cleanup meets after it, a Close that cannot be sent or a
                    // stream that ends before the peer's Close, does not
                    // replace it. It is reported before that cleanup; a
                    // remote Close was reported where it was accepted.
                    if !matches!(
                        error,
                        ConnectionInnerError::RemoteClosed
                            | ConnectionInnerError::RemoteClosedWithError(_)
                    ) {
                        self.transport.report_connection_ended(Err(&error));
                    }
                    let running = match self.on_error(&error).await {
                        Ok(running) => running,
                        Err(_cleanup) => {
                            // Stop the session if error cannot be handled
                            #[cfg(feature = "tracing")]
                            tracing::error!("Unable to handle error {:?}", _cleanup);
                            #[cfg(feature = "log")]
                            log::error!("Unable to handle error {:?}", _cleanup);
                            Running::Stop
                        }
                    };
                    outcome = Err(error);
                    running
                }
            };

            match running {
                Running::Continue => {}
                Running::Stop => break,
            }
        }

        let result = match outcome {
            Err(ConnectionInnerError::TransportError(transport::Error::FramingError)) => {
                // A blocked flush must not hold the framing failure or the
                // connection open. Try one Close and drop the sink as it is.
                if !self.write_pending
                    && matches!(self.connection.local_state(), ConnectionState::Opened)
                {
                    let error = definitions::Error::new(
                        definitions::ConnectionError::FramingError,
                        None,
                        None,
                    );
                    let _ = self
                        .connection
                        .send_close(&mut self.transport, Some(error))
                        .now_or_never();
                }
                outcome
            }
            _ => outcome.and(self.transport.close().await.map_err(Into::into)),
        }
        .map_err(Into::into);

        // Publish the stop reason before the channels are closed, so every
        // session that wakes on the channel closure sees it.
        let connection_stop_reason = match &result {
            Err(Error::RemoteClosedWithError(error)) => {
                ConnectionStopReason::RemoteClosedWithError(error.clone())
            }
            Err(Error::RemoteClosed) => ConnectionStopReason::RemoteClosed,
            _ => ConnectionStopReason::Closed,
        };
        tx.complete(result, || {
            self.connection
                .set_connection_stop_reason(connection_stop_reason);
            self.control.close();
            self.outgoing_session_frames.close();
        });

        #[cfg(feature = "tracing")]
        tracing::debug!("Stopped");
        #[cfg(feature = "log")]
        log::debug!("Stopped");
    }
}

#[cfg(test)]
mod incoming_tests {
    use super::*;
    use crate::endpoint::Connection as _;
    use crate::{frames::amqp::RefusedTransfer, Connection};
    use fe2o3_amqp_types::performatives::Open;
    use tokio::sync::mpsc;

    fn refused() -> Frame {
        Frame::new(3u16, FrameBody::TransferRefused(RefusedTransfer::new()))
    }

    fn test_open() -> Open {
        Open {
            container_id: "refusal".into(),
            hostname: None,
            max_frame_size: Default::default(),
            channel_max: Default::default(),
            idle_time_out: None,
            outgoing_locales: None,
            incoming_locales: None,
            offered_capabilities: None,
            desired_capabilities: None,
            properties: None,
        }
    }

    fn begin_for(channel: u16) -> fe2o3_amqp_types::performatives::Begin {
        fe2o3_amqp_types::performatives::Begin {
            remote_channel: Some(channel),
            next_outgoing_id: 0,
            incoming_window: 8,
            outgoing_window: 8,
            handle_max: Default::default(),
            offered_capabilities: None,
            desired_capabilities: None,
            properties: None,
        }
    }

    #[test]
    fn a_second_begin_cannot_redirect_a_live_channel() {
        let mut connection = Connection::new(ConnectionState::Opened, test_open());
        let (first, _rx) = mpsc::channel(1);
        let (second, _ry) = mpsc::channel(1);
        let a = connection.allocate_session(first.clone()).unwrap();
        let b = connection.allocate_session(second).unwrap();
        connection
            .on_incoming_begin_inner(IncomingChannel(3), &begin_for(a.0))
            .unwrap();
        assert!(matches!(
            connection.on_incoming_begin_inner(IncomingChannel(3), &begin_for(b.0)),
            Err(ConnectionInnerError::IllegalState)
        ));
        assert!(connection
            .session_tx_by_incoming_channel(IncomingChannel(3))
            .unwrap()
            .same_channel(&first));
    }

    #[tokio::test]
    async fn full_session_queues_progress_in_both_directions() {
        use fe2o3_amqp_types::performatives::Flow;
        let flow = || Flow {
            next_incoming_id: Some(0),
            incoming_window: 8,
            next_outgoing_id: 0,
            outgoing_window: 8,
            handle: None,
            delivery_count: None,
            link_credit: None,
            available: None,
            drain: false,
            echo: false,
            properties: None,
        };
        let (io, peer_io) = tokio::io::duplex(128);
        let mut peer = Transport::<_, Frame>::bind(peer_io, 512, None);
        let (_control, controls) = mpsc::channel(1);
        let (out, outgoing) = mpsc::channel(1);
        let (tx, mut session) = mpsc::channel(1);
        let mut engine = ConnectionEngine {
            transport: Transport::bind(io, 512, None),
            connection: Connection::new(ConnectionState::Opened, test_open()),
            control: controls,
            outgoing_session_frames: outgoing,
            heartbeat: HeartBeat::never(),
            write_pending: false,
            retired_allocations: Default::default(),
        };
        let id = engine.connection.allocate_session(tx).unwrap();
        engine
            .on_incoming(Frame::new(3u16, FrameBody::Begin(begin_for(id.0))))
            .await
            .unwrap();
        let send = || SessionFrame::new(id.0, SessionFrameBody::Flow(flow()));
        engine.on_outgoing_session_frames(send()).await.unwrap();
        out.try_send(send()).unwrap();
        let forward = engine.on_incoming(Frame::new(3u16, FrameBody::Flow(flow())));
        let reader = async {
            out.send(send()).await.unwrap();
            assert!(matches!(
                session.recv().await.unwrap().body,
                SessionFrameBody::Begin(_)
            ));
            assert!(matches!(
                session.recv().await.unwrap().body,
                SessionFrameBody::Flow(_)
            ));
            assert!(matches!(
                peer.next().await.unwrap().unwrap().body,
                FrameBody::Flow(_)
            ));
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            let (result, ()) = tokio::join!(forward, reader);
            result.unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn incoming_channel_max_precedes_observation_and_routing() {
        use crate::transport::observation::{
            IncomingFrame, IncomingFrameAction, IncomingFrameObserver,
        };
        use fe2o3_amqp_types::performatives::{Flow, Performative, Transfer};
        #[derive(Debug)]
        struct Observer;
        impl IncomingFrameObserver for Observer {
            fn incoming(&self, frame: Arc<IncomingFrame>) -> IncomingFrameAction {
                assert_eq!(frame.channel, 0);
                assert!(!matches!(frame.performative, Some(Performative::End(_))));
                if matches!(frame.performative, Some(Performative::Transfer(_))) {
                    IncomingFrameAction::RefuseTransfer
                } else {
                    IncomingFrameAction::Forward
                }
            }
        }
        for body in [
            FrameBody::Begin(begin_for(0)),
            FrameBody::Flow(Flow {
                next_incoming_id: Some(0),
                incoming_window: 8,
                next_outgoing_id: 0,
                outgoing_window: 8,
                handle: None,
                delivery_count: None,
                link_credit: None,
                available: None,
                drain: false,
                echo: false,
                properties: None,
            }),
            FrameBody::Transfer {
                performative: Transfer {
                    handle: 0.into(),
                    delivery_id: Some(0),
                    delivery_tag: Some(vec![1].into()),
                    message_format: Some(0),
                    settled: None,
                    more: false,
                    rcv_settle_mode: None,
                    state: None,
                    resume: false,
                    aborted: false,
                    batchable: false,
                },
                payload: Default::default(),
            },
        ] {
            let mut local = test_open();
            local.channel_max = 0u16.into();
            local.max_frame_size = 8192u32.into();
            let mut remote = test_open();
            remote.max_frame_size = 512u32.into();
            let (io, peer_io) = tokio::io::duplex(4096);
            let mut peer = Transport::<_, Frame>::bind(peer_io, 8192, None);
            let (_control, controls) = mpsc::channel(1);
            let (_out, outgoing) = mpsc::channel(1);
            let mut engine = ConnectionEngine {
                transport: Transport::bind(io, 512, None),
                connection: Connection::new(ConnectionState::HeaderExchange, local),
                control: controls,
                outgoing_session_frames: outgoing,
                heartbeat: HeartBeat::never(),
                write_pending: false,
                retired_allocations: Default::default(),
            };
            engine
                .transport
                .set_incoming_frame_observer(Some(Arc::new(Observer)));
            peer.send(Frame::new(0u16, FrameBody::Open(remote)))
                .await
                .unwrap();
            engine.open_inner().await.unwrap();
            assert!(matches!(
                peer.next().await.unwrap().unwrap().body,
                FrameBody::Open(_)
            ));
            assert_eq!(engine.transport.encoder_max_frame_size(), 508);
            let (tx, mut session) = mpsc::channel(1);
            assert_eq!(engine.connection.allocate_session(tx).unwrap().0, 0);
            let (task, mut outcome) = engine.spawn();
            peer.send(Frame::new(0u16, FrameBody::Empty)).await.unwrap();
            peer.send(Frame::new(0u16, FrameBody::Begin(begin_for(0))))
                .await
                .unwrap();
            assert!(matches!(
                session.recv().await.unwrap().body,
                SessionFrameBody::Begin(_)
            ));
            // Queue a valid End for the live session behind the fatal frame.
            peer.feed(Frame::new(1u16, body)).await.unwrap();
            peer.send(Frame::new(
                0u16,
                FrameBody::End(fe2o3_amqp_types::performatives::End { error: None }),
            ))
            .await
            .unwrap();
            let FrameBody::Close(close) = peer.next().await.unwrap().unwrap().body else {
                panic!("expected Close")
            };
            assert_eq!(
                close.error.unwrap().condition,
                definitions::ConnectionError::FramingError.into()
            );
            // Keep the peer open without acknowledging Close.
            task.await.unwrap();
            assert!(session.recv().await.is_none());
            assert!(peer.next().await.is_none());
            assert!(matches!(
                outcome.recv().await.unwrap(),
                Err(Error::TransportError(transport::Error::FramingError))
            ));
        }
    }

    #[tokio::test]
    async fn framing_failure_drops_a_full_writer_without_flushing() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        for write_pending in [false, true] {
            let (mut io, mut peer) = tokio::io::duplex(64);
            io.write_all(&[0x55; 64]).await.unwrap();
            let (_control, control) = mpsc::channel(1);
            let (_out, outgoing_session_frames) = mpsc::channel(1);
            let mut engine = ConnectionEngine {
                transport: Transport::bind(io, 4096, None),
                connection: Connection::new(ConnectionState::Opened, test_open()),
                control,
                outgoing_session_frames,
                heartbeat: HeartBeat::never(),
                write_pending,
                retired_allocations: Default::default(),
            };
            engine.transport.set_incoming_channel_max(0);
            if write_pending {
                engine
                    .transport
                    .feed(Frame::new(0u16, FrameBody::Empty))
                    .await
                    .unwrap();
            }
            peer.write_all(&[0, 0, 0, 8, 2, 0, 0, 1]).await.unwrap();
            let (tx, mut outcome) = EngineOutcome::channel();
            engine
                .event_loop(tx)
                .now_or_never()
                .expect("blocked on output");
            assert!(matches!(
                outcome.recv().await.unwrap(),
                Err(Error::TransportError(transport::Error::FramingError))
            ));
            let mut bytes = Vec::new();
            peer.read_to_end(&mut bytes).await.unwrap();
            assert_eq!(bytes, [0x55; 64]);
        }
    }

    #[tokio::test]
    async fn framing_failure_after_local_close_stops_without_a_second_close() {
        let (io, peer_io) = tokio::io::duplex(4096);
        let mut peer = Transport::<_, Frame>::bind(peer_io, 4096, None);
        let (_control, controls) = mpsc::channel(1);
        let (_out, outgoing) = mpsc::channel(1);
        let mut engine = ConnectionEngine {
            transport: Transport::bind(io, 4096, None),
            connection: Connection::new(ConnectionState::Opened, test_open()),
            control: controls,
            outgoing_session_frames: outgoing,
            heartbeat: HeartBeat::never(),
            write_pending: false,
            retired_allocations: Default::default(),
        };
        engine.transport.set_incoming_channel_max(0);
        engine
            .on_control(ConnectionControl::Close(None))
            .await
            .unwrap();
        assert!(matches!(
            peer.next().await.unwrap().unwrap().body,
            FrameBody::Close(Close { error: None })
        ));
        let (task, mut outcome) = engine.spawn();
        peer.send(Frame::new(1u16, FrameBody::Empty)).await.unwrap();
        task.await.unwrap();
        assert!(matches!(
            outcome.recv().await.unwrap(),
            Err(Error::TransportError(transport::Error::FramingError))
        ));
        assert!(peer.next().await.is_none());
    }

    #[tokio::test]
    async fn a_sender_echo_can_settle_without_repeating_an_oversized_state() {
        use fe2o3_amqp_types::{
            definitions::Role, messaging::Rejected, performatives::Disposition,
        };

        let (io, peer_io) = tokio::io::duplex(4096);
        let mut peer = Transport::<_, Frame>::bind(peer_io, 4096, None);
        let (_control, control) = mpsc::channel(1);
        let (_out, outgoing_session_frames) = mpsc::channel(1);
        let mut engine = ConnectionEngine {
            transport: Transport::bind(io, 512, None),
            connection: Connection::new(ConnectionState::Opened, test_open()),
            control,
            outgoing_session_frames,
            heartbeat: HeartBeat::never(),
            write_pending: false,
            retired_allocations: Default::default(),
        };
        engine
            .on_outgoing_session_frames(SessionFrame::new(
                0u16,
                SessionFrameBody::DispositionEcho(Disposition {
                    role: Role::Sender,
                    first: 2,
                    last: Some(3),
                    settled: true,
                    state: Some(
                        Rejected {
                            error: Some(definitions::Error::new(
                                AmqpError::InternalError,
                                "x".repeat(600),
                                None,
                            )),
                        }
                        .into(),
                    ),
                    batchable: false,
                }),
            ))
            .await
            .unwrap();
        engine.transport.flush().await.unwrap();
        let FrameBody::Disposition(echo) = peer.next().await.unwrap().unwrap().body else {
            panic!("expected a settlement Disposition");
        };
        assert_eq!(
            (echo.role, echo.first, echo.last),
            (Role::Sender, 2, Some(3))
        );
        assert!(echo.settled);
        assert!(echo.state.is_none());
    }

    #[tokio::test]
    async fn a_refused_transfer_on_a_retired_session_is_consumed_quietly() {
        let mut connection = Connection::new(ConnectionState::Opened, test_open());
        let (to_session, mut session) = mpsc::channel(1);
        connection
            .session_by_incoming_channel
            .insert(IncomingChannel(3), Arc::new(to_session));
        let (io, _peer) = tokio::io::duplex(4096);
        let (_control, controls) = mpsc::channel(1);
        let (_out, outgoing) = mpsc::channel(1);
        let mut engine = ConnectionEngine {
            transport: Transport::bind(io, 4096, None),
            connection,
            control: controls,
            outgoing_session_frames: outgoing,
            heartbeat: HeartBeat::never(),
            write_pending: false,
            retired_allocations: Default::default(),
        };
        assert!(matches!(
            engine.on_incoming(refused()).await.unwrap(),
            Running::Continue
        ));
        {
            let second = engine.on_incoming(refused());
            tokio::pin!(second);
            tokio_test::assert_pending!(futures_util::poll!(second.as_mut()));
            let first = session.recv().await.unwrap();
            assert_eq!(first.channel, 3);
            assert!(matches!(first.body, SessionFrameBody::TransferRefused));
            assert!(matches!(second.await.unwrap(), Running::Continue));
        }
        assert!(matches!(
            session.recv().await.unwrap().body,
            SessionFrameBody::TransferRefused
        ));
        drop(session);
        assert!(matches!(
            engine.on_incoming(refused()).await.unwrap(),
            Running::Continue
        ));
        engine.connection.session_by_incoming_channel.clear();
        assert!(matches!(
            engine.on_incoming(refused()).await.unwrap(),
            Running::Continue
        ));
        assert!(matches!(
            engine.connection.local_state,
            ConnectionState::Opened
        ));
        for state in [
            ConnectionState::CloseSent,
            ConnectionState::Discarding,
            ConnectionState::End,
        ] {
            engine.connection.local_state = state.clone();
            let result = engine.on_incoming(refused()).await.unwrap();
            assert!(matches!(
                (state, result),
                (ConnectionState::End, Running::Stop)
                    | (
                        ConnectionState::CloseSent | ConnectionState::Discarding,
                        Running::Continue
                    )
            ));
        }
    }

    #[tokio::test]
    async fn numbered_transfer_crosses_detach_before_sibling_uses_next_slot() {
        use crate::{
            endpoint::Session as _,
            session::engine::detached_attachment_tests::{harness, transfer},
        };
        use fe2o3_amqp_types::{definitions::Role, performatives::Disposition};
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            for replay in [false, true] {
                let mut h = harness();
                let (io, peer_io) = tokio::io::duplex(4);
                let mut peer = Transport::<_, Frame>::bind(peer_io, 4096, None);
                let (_control, control) = mpsc::channel(1);
                let mut engine = ConnectionEngine {
                    transport: Transport::bind(io, 4096, None),
                    connection: Connection::new(ConnectionState::Opened, test_open()),
                    control,
                    outgoing_session_frames: std::mem::replace(&mut h.written, mpsc::channel(1).1),
                    heartbeat: HeartBeat::never(),
                    write_pending: false,
                    retired_allocations: Default::default(),
                };
                engine.on_heartbeat().await.unwrap();
                assert!(futures_util::poll!(engine.transport.flush()).is_pending());
                let room = std::sync::Arc::new(tokio::sync::Semaphore::new(2));
                let a = h.attach("A");
                let first = h.engine.session.next_outgoing_id;
                h.window(first, u32::from(!replay)).await;
                h.handle(transfer(a.id, 1, &room)).await;
                if replay {
                    h.window(first, 1).await;
                }
                h.peer_detaches().await;
                assert!(h.engine.session.delivery_tag_by_id.is_empty());
                let b = h.attach("B");
                h.handle(transfer(b.id, 2, &room)).await;
                h.window(first, 1).await;
                assert_eq!(engine.outgoing_session_frames.len(), 2);
                let (flush, heartbeat) = tokio::join!(engine.transport.flush(), peer.next());
                flush.unwrap();
                assert!(matches!(heartbeat.unwrap().unwrap().body, FrameBody::Empty));
                for index in 0..3 {
                    let queued = engine.outgoing_session_frames.try_recv().unwrap();
                    engine.write_pending = false;
                    engine.on_outgoing_session_frames(queued).await.unwrap();
                    assert!(engine.write_pending);
                    let (flush, wire) = tokio::join!(engine.transport.flush(), peer.next());
                    flush.unwrap();
                    match wire.unwrap().unwrap().body {
                        FrameBody::Transfer { performative, .. } if index != 1 => {
                            let id = first + index / 2;
                            assert_eq!(performative.delivery_id, Some(id));
                            if index == 0 {
                                h.window(id + 1, 1).await;
                            } else {
                                assert_eq!(h.engine.session.delivery_tag_by_id.len(), 1);
                                h.engine
                                    .session
                                    .on_incoming_disposition(Disposition {
                                        role: Role::Receiver,
                                        first: id,
                                        last: None,
                                        settled: true,
                                        state: None,
                                        batchable: false,
                                    })
                                    .unwrap();
                            }
                        }
                        FrameBody::Detach(_) if index == 1 => {}
                        other => panic!("unexpected wire frame {other:?}"),
                    }
                }
                assert!(h.engine.session.delivery_tag_by_id.is_empty());
                assert_eq!(room.available_permits(), 2);
            }
        })
        .await
        .unwrap();
    }

    /// A link's Flow announces the session's window. The link's peer detaches
    /// it before the Flow is written, and the other links keep that window.
    #[tokio::test]
    async fn a_detached_links_flow_still_opens_the_window_for_its_siblings() {
        use crate::{
            link::LinkFrame,
            session::{engine::detached_attachment_tests::harness, receive_window::ReceiveWindow},
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let mut h = harness();
            let (io, peer_io) = tokio::io::duplex(4096);
            let mut peer = Transport::<_, Frame>::bind(peer_io, 4096, None);
            let (_control, control) = mpsc::channel(1);
            let mut engine = ConnectionEngine {
                transport: Transport::bind(io, 4096, None),
                connection: Connection::new(ConnectionState::Opened, test_open()),
                control,
                outgoing_session_frames: std::mem::replace(&mut h.written, mpsc::channel(1).1),
                heartbeat: HeartBeat::never(),
                write_pending: false,
                retired_allocations: Default::default(),
            };
            // The sibling used the only slot, and its Transfer was consumed.
            h.engine.session.incoming_window = 1;
            h.engine.session.receive_window = ReceiveWindow::new(1);
            h.engine.session.announced_window = 0;
            let leaving = h.attach("leaving");
            let flow = crate::endpoint::LinkFlow {
                handle: leaving.handle.into(),
                delivery_count: Some(0),
                link_credit: Some(5),
                echo: true,
                ..Default::default()
            };
            h.handle(LinkFrame::Flow(flow, leaving.id)).await;
            h.peer_detaches().await;
            assert_eq!(h.engine.session.announced_window, 1);

            let queued = engine.outgoing_session_frames.try_recv().unwrap();
            engine.on_outgoing_session_frames(queued).await.unwrap();
            assert!(engine.write_pending, "the peer learns of the window");
            let (flush, wire) = tokio::join!(engine.transport.flush(), peer.next());
            flush.unwrap();
            let FrameBody::Flow(flow) = wire.unwrap().unwrap().body else {
                panic!("a Flow");
            };
            assert_eq!(flow.incoming_window, 1);
            assert_eq!(
                flow.next_incoming_id,
                Some(h.engine.session.next_incoming_id)
            );
            // Nothing is left of the link that is gone.
            assert!(flow.handle.is_none() && flow.link_credit.is_none() && !flow.echo);
            let reply = engine.outgoing_session_frames.try_recv().unwrap();
            assert!(matches!(reply.body, SessionFrameBody::Detach(_)));
        })
        .await
        .unwrap();
    }

    /// The real Close control closes outbound admission before writing Close.
    /// Its receipt by the peer gates already-in-flight session input: it must
    /// still reach the original relay, without any frame following our Close.
    #[tokio::test]
    async fn writer_cutoff_drops_queued_attach_but_sends_the_terminal_reply() {
        use crate::endpoint::Session as _;
        use fe2o3_amqp_types::{
            definitions::Role,
            performatives::{Attach, End},
            states::SessionState,
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            for close in [false, true] {
                let mut connection = Connection::new(ConnectionState::Opened, test_open());
                let (to_session, mut session) = mpsc::channel(8);
                let outgoing_channel = connection.allocate_session(to_session).unwrap();
                let (io, peer_io) = tokio::io::duplex(4096);
                let mut peer = Transport::<_, Frame>::bind(peer_io, 4096, None);
                let (_control, controls) = mpsc::channel(1);
                let (out, outgoing) = mpsc::channel(1);
                let mut engine = ConnectionEngine {
                    transport: Transport::bind(io, 4096, None),
                    connection,
                    control: controls,
                    outgoing_session_frames: outgoing,
                    heartbeat: HeartBeat::never(),
                    write_pending: false,
                    retired_allocations: Default::default(),
                };

                engine
                    .on_incoming(Frame::new(
                        3u16,
                        FrameBody::Begin(begin_for(outgoing_channel.0)),
                    ))
                    .await
                    .unwrap();
                let mut native = crate::Session::builder().into_session(
                    outgoing_channel,
                    SessionState::Mapped,
                    Default::default(),
                );
                native.bind_writer(session.recv().await.unwrap().session_route);
                let queued = native
                    .on_outgoing_attach(Attach {
                        name: "crossing-attach".into(),
                        handle: 0.into(),
                        role: Role::Receiver,
                        snd_settle_mode: Default::default(),
                        rcv_settle_mode: Default::default(),
                        source: None,
                        target: None,
                        unsettled: None,
                        incomplete_unsettled: false,
                        initial_delivery_count: None,
                        max_message_size: None,
                        offered_capabilities: None,
                        desired_capabilities: None,
                        properties: None,
                    })
                    .unwrap();
                if close {
                    out.try_send(queued).unwrap();
                    assert!(matches!(
                        engine
                            .on_incoming(Frame::new(0u16, FrameBody::Close(Close { error: None })))
                            .await,
                        Err(ConnectionInnerError::RemoteClosed)
                    ));
                    assert!(matches!(
                        peer.next().await.unwrap().unwrap().body,
                        FrameBody::Close(_)
                    ));
                } else {
                    engine
                        .on_incoming(Frame::new(3u16, FrameBody::End(End { error: None })))
                        .await
                        .unwrap();
                    engine.on_outgoing_session_frames(queued).await.unwrap();
                    assert!(!engine.write_pending);
                    native.send_end(&out, None).await.unwrap();
                    let reply = engine.outgoing_session_frames.recv().await.unwrap();
                    engine.on_outgoing_session_frames(reply).await.unwrap();
                    engine.transport.flush().await.unwrap();
                    assert!(matches!(
                        peer.next().await.unwrap().unwrap().body,
                        FrameBody::End(_)
                    ));
                }
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn local_close_parks_until_remote_input() {
        let (io, _peer) = tokio::io::duplex(4096);
        let (_control, controls) = mpsc::channel(1);
        let (_out, outgoing) = mpsc::channel(1);
        let mut engine = ConnectionEngine {
            transport: Transport::bind(io, 4096, None),
            connection: Connection::new(ConnectionState::Opened, test_open()),
            control: controls,
            outgoing_session_frames: outgoing,
            heartbeat: HeartBeat::never(),
            write_pending: false,
            retired_allocations: Default::default(),
        };
        engine
            .on_control(ConnectionControl::Close(None))
            .await
            .unwrap();
        let (tx, _outcome) = EngineOutcome::channel();
        let mut task = tokio_test::task::spawn(engine.event_loop(tx));
        tokio_test::assert_pending!(task.poll());
        assert!(!task.is_woken());
    }

    #[tokio::test]
    async fn a_local_close_keeps_crossing_session_frames_without_later_output() {
        use fe2o3_amqp_types::{
            definitions::Role,
            performatives::{Attach, Begin, End, Flow},
        };

        for peer_error in [
            None,
            Some(definitions::Error::new(
                AmqpError::InternalError,
                None,
                None,
            )),
        ] {
            let mut connection = Connection::new(ConnectionState::Opened, test_open());
            let (to_session, mut session) = mpsc::channel(8);
            let outgoing_channel = connection.allocate_session(to_session).unwrap();
            let (io, peer_io) = tokio::io::duplex(4096);
            let mut peer = Transport::<_, Frame>::bind(peer_io, 4096, None);
            let (_control, controls) = mpsc::channel(1);
            let (out, outgoing) = mpsc::channel(1);
            let mut engine = ConnectionEngine {
                transport: Transport::bind(io, 4096, None),
                connection,
                control: controls,
                outgoing_session_frames: outgoing,
                heartbeat: HeartBeat::never(),
                write_pending: false,
                retired_allocations: Default::default(),
            };
            assert!(matches!(
                engine
                    .on_control(ConnectionControl::Close(None))
                    .await
                    .unwrap(),
                Running::Continue
            ));
            assert!(matches!(
                engine.connection.local_state(),
                ConnectionState::CloseSent
            ));
            assert!(matches!(
                peer.next().await.unwrap().unwrap().body,
                FrameBody::Close(Close { error: None })
            ));
            assert!(out.is_closed());

            let frames = [
                FrameBody::Begin(Begin {
                    remote_channel: Some(outgoing_channel.0),
                    next_outgoing_id: 0,
                    incoming_window: 8,
                    outgoing_window: 8,
                    handle_max: Default::default(),
                    offered_capabilities: None,
                    desired_capabilities: None,
                    properties: None,
                }),
                FrameBody::Attach(Attach {
                    name: "crossing-attach".into(),
                    handle: 0.into(),
                    role: Role::Receiver,
                    snd_settle_mode: Default::default(),
                    rcv_settle_mode: Default::default(),
                    source: None,
                    target: None,
                    unsettled: None,
                    incomplete_unsettled: false,
                    initial_delivery_count: None,
                    max_message_size: None,
                    offered_capabilities: None,
                    desired_capabilities: None,
                    properties: None,
                }),
                FrameBody::Flow(Flow {
                    next_incoming_id: Some(0),
                    incoming_window: 8,
                    next_outgoing_id: 0,
                    outgoing_window: 8,
                    handle: None,
                    delivery_count: None,
                    link_credit: None,
                    available: None,
                    drain: false,
                    echo: false,
                    properties: None,
                }),
                FrameBody::End(End { error: None }),
            ];
            for (index, frame) in frames.into_iter().enumerate() {
                peer.send(Frame::new(3u16, frame)).await.unwrap();
                let frame = engine.transport.next().await.unwrap().unwrap();
                assert!(matches!(
                    engine.on_incoming(frame).await.unwrap(),
                    Running::Continue
                ));
                let received = session.recv().await.unwrap();
                assert_eq!(received.channel, 3);
                assert!(matches!(
                    (index, received.body),
                    (0, SessionFrameBody::Begin(_))
                        | (1, SessionFrameBody::Attach(_))
                        | (2, SessionFrameBody::Flow(_))
                        | (3, SessionFrameBody::End(_))
                ));
                assert!(matches!(
                    engine.connection.local_state(),
                    ConnectionState::CloseSent
                ));
            }
            // Closed outbound admission also refuses new session output.
            assert!(out
                .send(SessionFrame::new(
                    0u16,
                    SessionFrameBody::End(End { error: None })
                ))
                .await
                .is_err());
            {
                let next = peer.next();
                tokio::pin!(next);
                tokio_test::assert_pending!(futures_util::poll!(next.as_mut()));
            }

            peer.send(Frame::new(
                0u16,
                FrameBody::Close(Close {
                    error: peer_error.clone(),
                }),
            ))
            .await
            .unwrap();
            let frame = engine.transport.next().await.unwrap().unwrap();
            let result = engine.on_incoming(frame).await;
            match peer_error {
                None => assert!(matches!(result.unwrap(), Running::Stop)),
                Some(expected) => assert!(
                    matches!(result, Err(ConnectionInnerError::RemoteClosedWithError(actual)) if actual == expected)
                ),
            }
        }
    }
}

#[cfg(test)]
mod allocation_completion_tests {
    use super::*;
    use crate::connection::Connection;
    use fe2o3_amqp_types::performatives::Open;
    use tokio::sync::mpsc;
    #[tokio::test]
    async fn late_session_allocation_retires_without_ending_connection() {
        for sent_first in [false, true] {
            let (io, _peer) = tokio::io::duplex(4096);
            let (_, control) = mpsc::channel(1);
            let (_, outgoing_session_frames) = mpsc::channel(1);
            let mut engine = ConnectionEngine {
                connection: Connection::new(
                    ConnectionState::Opened,
                    Open {
                        container_id: "test".into(),
                        hostname: None,
                        max_frame_size: Default::default(),
                        channel_max: Default::default(),
                        idle_time_out: None,
                        outgoing_locales: None,
                        incoming_locales: None,
                        offered_capabilities: None,
                        desired_capabilities: None,
                        properties: None,
                    },
                ),
                transport: Transport::bind(io, 512, None),
                control,
                outgoing_session_frames,
                heartbeat: HeartBeat::never(),
                write_pending: false,
                retired_allocations: Default::default(),
            };
            let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let output = seen.clone();
            let (responder, waiter) =
                crate::completion::channel_with(Some(crate::completion::CompletionSink::new(
                    move |result: Result<OutgoingChannel, AllocSessionError>| {
                        output.lock().push(result.unwrap().0)
                    },
                )));
            let waiter = if sent_first {
                Some(waiter)
            } else {
                drop(waiter);
                None
            };
            let (tx, _incoming) = mpsc::channel(1);
            engine
                .on_control(ConnectionControl::AllocateSession { tx, responder })
                .await
                .unwrap();
            drop(waiter);
            assert_eq!(*seen.lock(), [0]);
            let (tx, _incoming) = mpsc::channel(1);
            let (responder, reply) = crate::completion::channel();
            engine
                .on_control(ConnectionControl::AllocateSession { tx, responder })
                .await
                .unwrap();
            assert_eq!(reply.await.unwrap().unwrap().0, 0);
            assert_eq!(engine.connection.session_by_outgoing_channel.len(), 1);
            assert!(matches!(
                engine.connection.local_state,
                ConnectionState::Opened
            ));
        }
    }
}
