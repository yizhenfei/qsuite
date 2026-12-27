use super::*;
use std::{
    sync::OnceLock,
    task::{Context, Wake, Waker},
    time::Instant,
};

// Tokio calls this receiver waker synchronously from the real channel send.
// Take the frame at that point, before the send-return timestamp can exist.
struct EagerWriter {
    cluster: Arc<WorkerCluster>,
    rx: Mutex<mpsc::UnboundedReceiver<Outbound>>,
    taken: OnceLock<Instant>,
}

impl Wake for EagerWriter {
    fn wake(self: Arc<Self>) {
        let (tag, _) = self.rx.lock().unwrap().try_recv().unwrap();
        assert!(tag.sampled && tag.receipt.is_none());
        assert!(self.cluster.nodes.try_lock().is_err());
        self.taken.set(Instant::now()).unwrap();
    }
}

#[test]
fn ordinary_send_timestamps_success_before_the_writer_can_check_pending() {
    let (_dir, backend) = setup();
    let cluster = backend.dispatch.cluster.clone();
    let writer = Arc::new(EagerWriter {
        rx: Mutex::new(attach(&cluster)),
        cluster: cluster.clone(),
        taken: OnceLock::new(),
    });
    let waker = Waker::from(writer.clone());
    assert!(
        writer
            .rx
            .lock()
            .unwrap()
            .poll_recv(&mut Context::from_waker(&waker))
            .is_pending()
    );
    let message = || {
        (
            FrameTag {
                id: 17,
                sampled: true,
                receipt: None,
            },
            WsMessage::Binary(vec![1]),
        )
    };
    let mut at = None;
    let submit = Instant::now();
    {
        let nodes = backend.dispatch.dispatch_nodes().unwrap();
        assert!(Dispatch::enqueue(&nodes[&7].tx, message(), Some(&mut at)));
        assert!(at.is_some());
    }
    let nodes = cluster.nodes.try_lock().unwrap();
    let locked = Instant::now();
    let taken = *writer.taken.get().unwrap();
    assert!(submit <= taken && taken <= at.unwrap() && at.unwrap() <= locked);
    writer.rx.lock().unwrap().close();
    let mut failed = None;
    assert!(!Dispatch::enqueue(
        &nodes[&7].tx,
        message(),
        Some(&mut failed)
    ));
    assert!(failed.is_none());
}
