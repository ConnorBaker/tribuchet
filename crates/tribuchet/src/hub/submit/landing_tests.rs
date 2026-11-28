//! The submission stream as the attach service reads it: what is neither
//! the request nor the tmp dir.

use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::hub::producer::tests::connect_attach;
use crate::proto::TmpDirChunk;

/// What the attach service of `state` answers the submission `msgs` with,
/// each sent as it is, on a connection of its own.
async fn send(
    state: &Arc<HubState>,
    msgs: impl IntoIterator<Item = Option<build_message::Msg>, IntoIter: Send + 'static>,
) -> Result<Streaming<AttachEvent>, Status> {
    let msgs = msgs.into_iter().map(|msg| BuildMessage { msg });
    let mut client = connect_attach(state).await;
    let events = client.build(tokio_stream::iter(msgs)).await?;
    Ok(events.into_inner())
}

/// A message whose tag BuildMessage's oneof does not list decodes as no
/// message, and a submission with one after its request is refused as
/// malformed, as by every hub since the tmp dir became a stream: at once,
/// while its sender still has tmp dir chunks it was not asked for. So a
/// hub older than a message fails the submission that carries it, loudly.
#[tokio::test]
async fn a_message_the_hub_does_not_know_is_refused_before_the_tmp_dir_is_sent() {
    // Tag 15, length-delimited: a message no version of the oneof lists.
    let unknown = BuildMessage::decode(&[0x7a, 0x02, 0x0a, 0x00][..]).unwrap();
    assert_eq!(unknown, BuildMessage { msg: None });
    let chunks = 256;
    let chunk = |eof| TmpDirChunk {
        zstd_chunk: vec![0; 1 << 16],
        eof,
    };
    let asked = Arc::new(AtomicUsize::new(0));
    let count = asked.clone();
    let tmp_dir = (1..=chunks).map(move |n| Some(build_message::Msg::TmpDir(chunk(n == chunks))));
    let request = Some(build_message::Msg::Request(base_request()));
    let msgs = [request, unknown.msg].into_iter().chain(tmp_dir);
    let msgs = msgs.inspect(move |_| _ = count.fetch_add(1, Ordering::SeqCst));
    let Err(refused) = send(&hub(), msgs).await else {
        panic!("not refused");
    };
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    let said = "malformed submission stream: expected tmp dir archive chunks";
    assert_eq!(refused.message(), said);
    let asked = asked.load(Ordering::SeqCst);
    assert!(
        asked < chunks + 2,
        "the transport took all {chunks} chunks before the refusal: send more"
    );
}
