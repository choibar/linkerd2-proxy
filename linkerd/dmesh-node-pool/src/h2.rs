//! Single-use H2 setup. The control owner supplies the authenticated byte
//! carrier; requests only open streams on the resulting H2, never dial it.
use crate::{Error, Role};
use bytes::Bytes;
use std::num::NonZeroU64;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};

// Temporary peer-only allowance for CANCEL bursts multiplexed from many flows.
// This bounds resets awaiting accept, not the lifetime number of cancellations.
const PEER_PENDING_ACCEPT_RESET_LIMIT: usize = 300;

#[derive(Clone, Copy, Debug)]
pub struct Settings {
    pub setup_timeout: Duration,
    pub header_table_bytes: u32,
    pub header_list_bytes: u32,
    pub stream_window_bytes: u32,
    pub connection_window_bytes: u32,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            setup_timeout: Duration::from_secs(30),
            header_table_bytes: 4096,
            header_list_bytes: 16 * 1024,
            stream_window_bytes: 65535,
            connection_window_bytes: 1024 * 1024,
        }
    }
}
impl Settings {
    fn validate(self) -> Result<(), Error> {
        if self.setup_timeout.is_zero()
            || self.header_list_bytes == 0
            || self.stream_window_bytes > 0x7fff_ffff
            || self.connection_window_bytes > 0x7fff_ffff
        {
            return Err(Error::Contract);
        }
        Ok(())
    }
}

/// Not Clone: one lane instance has exactly one handshake attempt. The caller
/// keeps polling the connection on its owner worker after setup. Setup drives
/// both initial SETTINGS/ACKs before allowing Lane::ready(). The native owner
/// must also verify control/IPsec/carrier readiness before publishing a lane.
pub struct H2Permit {
    instance: NonZeroU64,
    role: Role,
    ready: Arc<AtomicBool>,
}
impl H2Permit {
    pub(crate) fn new(instance: NonZeroU64, role: Role, ready: Arc<AtomicBool>) -> Self {
        Self {
            instance,
            role,
            ready,
        }
    }
    pub fn instance(&self) -> NonZeroU64 {
        self.instance
    }

    pub async fn client<T>(
        self,
        io: T,
        settings: Settings,
    ) -> Result<
        (
            h2::client::SendRequest<Bytes>,
            h2::client::Connection<T, Bytes>,
        ),
        Box<dyn std::error::Error + Send + Sync>,
    >
    where
        T: AsyncRead + AsyncWrite + Unpin,
    {
        settings.validate()?;
        if self.role != Role::Client {
            return Err(Error::Direction.into());
        }
        let result = tokio::time::timeout(settings.setup_timeout, async {
            let (sender, mut connection) = h2::client::Builder::new()
                .enable_push(false)
                .max_pending_accept_reset_streams(PEER_PENDING_ACCEPT_RESET_LIMIT)
                .header_table_size(settings.header_table_bytes)
                .max_header_list_size(settings.header_list_bytes)
                .initial_window_size(settings.stream_window_bytes)
                .initial_connection_window_size(settings.connection_window_bytes)
                .handshake(io)
                .await?;
            std::future::poll_fn(|cx| connection.poll_initial_settings(cx)).await?;
            Ok::<_, h2::Error>((sender, connection))
        })
        .await
        .map_err(|_| setup_timed_out())??;
        self.ready.store(true, Ordering::Release);
        Ok(result)
    }

    pub async fn server<T>(
        self,
        io: T,
        settings: Settings,
    ) -> Result<h2::server::Connection<T, Bytes>, Box<dyn std::error::Error + Send + Sync>>
    where
        T: AsyncRead + AsyncWrite + Unpin,
    {
        settings.validate()?;
        if self.role != Role::Server {
            return Err(Error::Direction.into());
        }
        let connection = tokio::time::timeout(settings.setup_timeout, async {
            let mut connection = h2::server::Builder::new()
                .max_pending_accept_reset_streams(PEER_PENDING_ACCEPT_RESET_LIMIT)
                .header_table_size(settings.header_table_bytes)
                .max_header_list_size(settings.header_list_bytes)
                .initial_window_size(settings.stream_window_bytes)
                .initial_connection_window_size(settings.connection_window_bytes)
                .handshake(io)
                .await?;
            std::future::poll_fn(|cx| connection.poll_initial_settings(cx)).await?;
            Ok::<_, h2::Error>(connection)
        })
        .await
        .map_err(|_| setup_timed_out())??;
        self.ready.store(true, Ordering::Release);
        Ok(connection)
    }
}

fn setup_timed_out() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        "node-H2 SETTINGS prewarm timed out",
    )
}
