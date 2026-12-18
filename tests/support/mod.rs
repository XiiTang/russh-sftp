use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::oneshot,
};

pub struct Blocked {
    first: bool,
    blocked: Option<oneshot::Sender<()>>,
}

pub fn blocked_writer() -> (Blocked, oneshot::Receiver<()>) {
    let (tx, rx) = oneshot::channel();
    (
        Blocked {
            first: true,
            blocked: Some(tx),
        },
        rx,
    )
}

impl AsyncRead for Blocked {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Pending
    }
}

impl AsyncWrite for Blocked {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if std::mem::take(&mut self.first) {
            assert!(bytes.len() > 1);
            return Poll::Ready(Ok(1));
        }
        if let Some(signal) = self.blocked.take() {
            signal.send(()).unwrap();
        }
        Poll::Pending
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
