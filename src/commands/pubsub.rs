use super::ConnState;
use crate::pubsub::{PubSubHub, PubSubMessage};
use crate::resp::{append_array_header, append_bulk, append_int, resp_usize, wrong_args};

fn pubsub_reply(kind: &[u8], channel: &[u8], count: usize) -> Vec<u8> {
    let mut buf = Vec::with_capacity(64);
    append_array_header(&mut buf, 3);
    append_bulk(&mut buf, kind);
    append_bulk(&mut buf, channel);
    append_int(&mut buf, count as i64);
    buf
}

/// Build the subscription confirmation reply sent for PSUBSCRIBE/PUNSUBSCRIBE.
fn ppubsub_reply(kind: &[u8], pattern: &[u8], count: usize) -> Vec<u8> {
    let mut buf = Vec::with_capacity(64);
    append_array_header(&mut buf, 3);
    append_bulk(&mut buf, kind);
    append_bulk(&mut buf, pattern);
    append_int(&mut buf, count as i64);
    buf
}

pub(super) async fn cmd_subscribe(
    args: &[Vec<u8>],
    conn: &mut ConnState,
    hub: &PubSubHub,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let tx = conn.pubsub_sender();
    {
        let mut hub_guard = hub.write().await;
        for channel_bytes in &args[1..] {
            let channel = String::from_utf8_lossy(channel_bytes).into_owned();
            hub_guard.subscribe(&channel, conn.client_id, tx.clone());
        }
    }
    let mut buf: Vec<u8> = Vec::with_capacity((args.len() - 1) * 80);
    for channel_bytes in &args[1..] {
        let channel = String::from_utf8_lossy(channel_bytes).into_owned();
        conn.subscribed_channels.insert(channel);
        let count = conn.subscribed_channels.len() + conn.subscribed_patterns.len();
        buf.extend_from_slice(&pubsub_reply(b"subscribe", channel_bytes, count));
    }
    std::borrow::Cow::Owned(buf)
}

pub(super) async fn cmd_unsubscribe(
    args: &[Vec<u8>],
    conn: &mut ConnState,
    hub: &PubSubHub,
) -> std::borrow::Cow<'static, [u8]> {
    let channels: Vec<String> = if args.len() < 2 {
        conn.subscribed_channels.iter().cloned().collect()
    } else {
        args[1..]
            .iter()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .collect()
    };
    {
        let mut hub_guard = hub.write().await;
        for channel in &channels {
            hub_guard.unsubscribe(channel, conn.client_id);
        }
    }
    let mut buf: Vec<u8> = Vec::with_capacity(channels.len().max(1) * 80);
    if channels.is_empty() {
        let total = conn.subscribed_channels.len() + conn.subscribed_patterns.len();
        buf.extend_from_slice(&pubsub_reply(b"unsubscribe", b"", total));
    } else {
        for channel in &channels {
            conn.subscribed_channels.remove(channel);
            let count = conn.subscribed_channels.len() + conn.subscribed_patterns.len();
            buf.extend_from_slice(&pubsub_reply(b"unsubscribe", channel.as_bytes(), count));
        }
    }
    std::borrow::Cow::Owned(buf)
}

pub(super) async fn cmd_psubscribe(
    args: &[Vec<u8>],
    conn: &mut ConnState,
    hub: &PubSubHub,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() < 2 {
        return wrong_args(&args[0]);
    }
    let tx = conn.pubsub_sender();
    {
        let mut hub_guard = hub.write().await;
        for pattern_bytes in &args[1..] {
            let pattern = String::from_utf8_lossy(pattern_bytes).into_owned();
            hub_guard.psubscribe(&pattern, conn.client_id, tx.clone());
        }
    }
    let mut buf: Vec<u8> = Vec::with_capacity((args.len() - 1) * 80);
    for pattern_bytes in &args[1..] {
        let pattern = String::from_utf8_lossy(pattern_bytes).into_owned();
        conn.subscribed_patterns.insert(pattern);
        let count = conn.subscribed_channels.len() + conn.subscribed_patterns.len();
        buf.extend_from_slice(&ppubsub_reply(b"psubscribe", pattern_bytes, count));
    }
    std::borrow::Cow::Owned(buf)
}

pub(super) async fn cmd_punsubscribe(
    args: &[Vec<u8>],
    conn: &mut ConnState,
    hub: &PubSubHub,
) -> std::borrow::Cow<'static, [u8]> {
    let patterns: Vec<String> = if args.len() < 2 {
        conn.subscribed_patterns.iter().cloned().collect()
    } else {
        args[1..]
            .iter()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .collect()
    };
    {
        let mut hub_guard = hub.write().await;
        for pattern in &patterns {
            hub_guard.punsubscribe(pattern, conn.client_id);
        }
    }
    let mut buf: Vec<u8> = Vec::with_capacity(patterns.len().max(1) * 80);
    if patterns.is_empty() {
        let total = conn.subscribed_channels.len() + conn.subscribed_patterns.len();
        buf.extend_from_slice(&ppubsub_reply(b"punsubscribe", b"", total));
    } else {
        for pattern in &patterns {
            conn.subscribed_patterns.remove(pattern);
            let count = conn.subscribed_channels.len() + conn.subscribed_patterns.len();
            buf.extend_from_slice(&ppubsub_reply(b"punsubscribe", pattern.as_bytes(), count));
        }
    }
    std::borrow::Cow::Owned(buf)
}

pub(super) async fn cmd_publish(
    args: &[Vec<u8>],
    hub: &PubSubHub,
) -> std::borrow::Cow<'static, [u8]> {
    if args.len() != 3 {
        return wrong_args(&args[0]);
    }
    let channel = String::from_utf8_lossy(&args[1]);
    let count = hub.read().await.publish(&channel, &args[2]);
    resp_usize(count)
}

pub(crate) fn encode_pubsub_message(msg: &PubSubMessage, _resp_version: u8) -> Vec<u8> {
    let cap = match msg {
        PubSubMessage::Message { channel, data } => 32 + channel.len() + data.len(),
        PubSubMessage::PMessage {
            pattern,
            channel,
            data,
        } => 48 + pattern.len() + channel.len() + data.len(),
    };
    let mut buf = Vec::with_capacity(cap);
    match msg {
        PubSubMessage::Message { channel, data } => {
            append_array_header(&mut buf, 3);
            append_bulk(&mut buf, b"message");
            append_bulk(&mut buf, channel.as_bytes());
            append_bulk(&mut buf, data);
        }
        PubSubMessage::PMessage {
            pattern,
            channel,
            data,
        } => {
            append_array_header(&mut buf, 4);
            append_bulk(&mut buf, b"pmessage");
            append_bulk(&mut buf, pattern.as_bytes());
            append_bulk(&mut buf, channel.as_bytes());
            append_bulk(&mut buf, data);
        }
    }
    buf
}

// ═══════════════════════════════════════════════════════════════════════════════
// DISPATCH
// ═══════════════════════════════════════════════════════════════════════════════
