//! A ZAP handler (RFC 27) for a test's context: a REP socket bound at
//! `inproc://zeromq.zap.01` and served on its own thread, as an
//! application's would be.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use zmq::{Context, Rep, ZapReply, ZapRequest};

/// libzmq's name for a context's ZAP handler.
pub const ENDPOINT: &str = "inproc://zeromq.zap.01";

/// How long the thread waits for a request before it looks whether to stop.
const LOOK: Duration = Duration::from_millis(10);

/// A handler answering until dropped, when its socket closes with it.
#[derive(Debug)]
pub struct ZapHandler {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl ZapHandler {
    /// Binds the handler in `context` before returning, so that a server
    /// bound next finds it, and answers each request with what `decide`
    /// says of it.
    pub fn serve(
        context: &Context,
        mut decide: impl FnMut(&ZapRequest) -> ZapReply + Send + 'static,
    ) -> Self {
        let mut handler = context.socket::<Rep>().expect("a ZAP handler socket");
        handler.bind(ENDPOINT).expect("no other ZAP handler");
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = Arc::clone(&stop);
        let thread = thread::spawn(move || {
            while !stopped.load(Ordering::Acquire) {
                let Ok(received) = handler.recv_timeout(LOOK) else {
                    return;
                };
                let Some(request) = received else {
                    continue;
                };
                let zap = ZapRequest::try_from(request.body()).expect("a ZAP request");
                let reply = zap.reply(decide(&zap));
                // The server may have given up on its client meanwhile.
                let _ = request.reply(reply);
            }
        });
        Self {
            stop,
            thread: Some(thread),
        }
    }

    /// A handler that accepts every peer, as `user_id`.
    pub fn accepting(context: &Context, user_id: &'static str) -> Self {
        Self::serve(context, move |_| ZapReply::Ok {
            user_id: user_id.into(),
            metadata: zmq::Metadata::new(),
        })
    }

    /// A handler that refuses every peer, with status 400.
    pub fn denying(context: &Context) -> Self {
        Self::serve(context, |_| ZapReply::AuthenticationFailure)
    }
}

impl Drop for ZapHandler {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take()
            && let Err(panic) = thread.join()
            && !thread::panicking()
        {
            std::panic::resume_unwind(panic);
        }
    }
}
