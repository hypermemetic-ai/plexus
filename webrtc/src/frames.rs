use super::Data;
use futures::{sink, stream};
use plexus::{Channel, bytes::Bytes};
use std::{io, time::Duration};
use tokio::{
    sync::mpsc,
    time::{sleep, timeout},
};

// plexus/1 uses a single final bit followed by up to 16383 bytes.
// Full-sized continuations bound both work and allocation per frame.
const PART: usize = 16383;
const MAX: usize = 32 * 1024 * 1024;
const RAW: usize = 65536;

fn decode(buf: &mut Vec<u8>, packet: &[u8]) -> anyhow::Result<Option<Bytes>> {
    let (&last, data) = packet
        .split_first()
        .ok_or_else(|| anyhow::anyhow!("empty packet"))?;
    anyhow::ensure!(data.len() <= PART && buf.len() + data.len() <= MAX);
    anyhow::ensure!(last == 1 || (last == 0 && data.len() == PART));
    buf.extend_from_slice(data);
    Ok((last == 1).then(|| std::mem::take(buf).into()))
}

async fn write(dc: &Data, packet: Bytes) -> anyhow::Result<()> {
    while dc.buffered_amount() > 512 * 1024 {
        sleep(Duration::from_millis(5)).await;
    }
    anyhow::ensure!(dc.write(&packet).await? == packet.len());
    Ok(())
}

pub(super) fn channel(
    dc: Data,
    framed: bool,
) -> (Channel, impl Future<Output = anyhow::Result<()>> + Send) {
    let (tx, mut outgoing) = mpsc::channel::<Bytes>(1);
    let (incoming, rx) = mpsc::channel(1);
    let send = sink::unfold(tx, move |tx, frame: Bytes| async move {
        if frame.len() > if framed { MAX } else { RAW } || (!framed && frame.is_empty()) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        tx.send(frame)
            .await
            .map_err(|_| io::ErrorKind::BrokenPipe)?;
        Ok(tx)
    });
    let receive = stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|frame| (Ok(frame), rx))
    });
    let pump = async move {
        let writer = async {
            while let Some(frame) = outgoing.recv().await {
                let limit = Duration::from_secs(5);
                if !framed {
                    timeout(limit, write(&dc, frame)).await??;
                    continue;
                }
                let mut rest = &frame[..];
                loop {
                    let (data, next) = rest.split_at(rest.len().min(PART));
                    let mut packet = Vec::with_capacity(1 + data.len());
                    packet.push(next.is_empty() as u8);
                    packet.extend_from_slice(data);
                    timeout(limit, write(&dc, packet.into())).await??;
                    if next.is_empty() {
                        break;
                    }
                    rest = next;
                }
            }
            Ok(())
        };
        let reader = async {
            let mut packet = vec![0; RAW];
            let mut buf = Vec::new();
            while let Some((n, text)) = dc.read_message(&mut packet).await? {
                anyhow::ensure!(!text && n > 0);
                let frame = if framed {
                    let Some(frame) = decode(&mut buf, &packet[..n])? else {
                        continue;
                    };
                    frame
                } else {
                    Bytes::copy_from_slice(&packet[..n])
                };
                incoming.send(frame).await?;
            }
            Ok(())
        };
        tokio::select! {_=incoming.closed()=>Ok(()),r=writer=>r,r=reader=>r}
    };
    (Channel::new(send, receive).with_binary_input(), pump)
}

#[test]
fn reject_invalid_fragments() {
    let mut buf = Vec::new();
    for packet in [&[][..], &[0], &[2], &vec![1; PART + 2]] {
        assert!(decode(&mut buf, packet).is_err());
    }
    assert!(decode(&mut vec![0; MAX], &[1, 2]).is_err());
}
