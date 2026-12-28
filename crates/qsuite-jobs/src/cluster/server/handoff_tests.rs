use super::*;
use std::time::Instant;

fn request(id: u64, sampled: bool) -> Outbound {
    (
        FrameTag {
            id,
            sampled,
            receipt: None,
        },
        WsMessage::Binary(vec![1, 2, 3]),
    )
}

#[tokio::test]
async fn early_dequeue_keeps_the_real_time_across_control_turns() {
    let (sender, mut rx) = mpsc::unbounded_channel();
    let mut first = request(1, true);
    let issue = first.0.study_receipt().unwrap();
    sender.send(first).unwrap();
    sender.send(request(2, true)).unwrap();
    let mut queued = None;
    // Force a writer poll before the dispatch thread records send return.
    // A ready control frame can run, but request 2 must not overtake 1.
    let (control, mut controls) = mpsc::unbounded_channel();
    control.send(17).unwrap();
    tokio::select! {
        biased;
        _=next_request(&mut rx,&mut queued)=>panic!("pending handoff escaped"),
        id=controls.recv()=>assert_eq!(id,Some(17)),
    }
    let taken = queued.as_ref().unwrap().taken.unwrap();
    let enqueued = Instant::now();
    issue.send(()).unwrap();
    let (first, admitted) = next_request(&mut rx, &mut queued).await.unwrap();
    let checked = Instant::now();
    assert!(admitted);
    assert_eq!(first.tag.id, 1);
    assert_eq!(first.taken, Some(taken));
    assert!(taken <= enqueued && enqueued <= checked);
    let (second, admitted) = next_request(&mut rx, &mut queued).await.unwrap();
    assert!(admitted && second.taken.is_some());
    assert_eq!(second.tag.id, 2);
}

#[tokio::test]
async fn dropped_receipt_rejects_only_its_request_and_unsampled_sends_need_none() {
    let (sender, mut rx) = mpsc::unbounded_channel();
    let mut frame = request(9, true);
    let receipt = frame.0.study_receipt().unwrap();
    sender.send(frame).unwrap();
    drop(receipt);
    let mut plain = request(10, false);
    assert!(plain.0.study_receipt().is_none());
    sender.send(plain).unwrap();
    drop(sender);
    let mut queued = None;
    let (frame, admitted) = next_request(&mut rx, &mut queued).await.unwrap();
    assert!(!admitted && frame.tag.id == 9);
    let (plain, admitted) = next_request(&mut rx, &mut queued).await.unwrap();
    assert!(admitted && plain.taken.is_none());
    assert_eq!(plain.tag.id, 10);
    assert!(next_request(&mut rx, &mut queued).await.is_none());
}
