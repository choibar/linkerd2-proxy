//! Single-use H2 setup. The control owner supplies the authenticated byte
//! carrier; requests only open streams on the resulting H2, never dial it.
use crate::{Error, Role};
use bytes::Bytes;
use std::num::NonZeroU64;
use tokio::io::{AsyncRead, AsyncWrite};

#[derive(Clone, Copy, Debug)]
pub struct Settings {
    pub header_table_bytes: u32,
    pub header_list_bytes: u32,
    pub concurrent_streams: u32,
    pub stream_window_bytes: u32,
    pub connection_window_bytes: u32,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            header_table_bytes: 4096,
            header_list_bytes: 16 * 1024,
            concurrent_streams: 128,
            stream_window_bytes: 65535,
            connection_window_bytes: 1024 * 1024,
        }
    }
}
impl Settings {
    fn validate(self) -> Result<(), Error> {
        if self.header_list_bytes == 0
            || self.concurrent_streams == 0
            || self.stream_window_bytes > 0x7fff_ffff
            || self.connection_window_bytes > 0x7fff_ffff
        {
            return Err(Error::Contract);
        }
        Ok(())
    }
}

/// Not Clone: one lane instance has exactly one handshake attempt. The caller
/// must keep polling the returned connection on its owner worker, wait for
/// the deployment SETTINGS/ACK barrier, and then publish Lane::ready(). The
/// h2 handshake future alone is not the deployment readiness barrier.
pub struct H2Permit {
    instance: NonZeroU64,
    role: Role,
}
impl H2Permit {
    pub(crate) fn new(instance: NonZeroU64, role: Role) -> Self {
        Self { instance, role }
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
        Ok(h2::client::Builder::new()
            .enable_push(false)
            .header_table_size(settings.header_table_bytes)
            .max_header_list_size(settings.header_list_bytes)
            .max_concurrent_streams(settings.concurrent_streams)
            .initial_max_send_streams(settings.concurrent_streams as usize)
            .initial_window_size(settings.stream_window_bytes)
            .initial_connection_window_size(settings.connection_window_bytes)
            .handshake(io)
            .await?)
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
        Ok(h2::server::Builder::new()
            .header_table_size(settings.header_table_bytes)
            .max_header_list_size(settings.header_list_bytes)
            .max_concurrent_streams(settings.concurrent_streams)
            .initial_window_size(settings.stream_window_bytes)
            .initial_connection_window_size(settings.connection_window_bytes)
            .handshake(io)
            .await?)
    }
}
