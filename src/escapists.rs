//! Two-player online for the Escapists 2 web port, on the same port as the rest of the relay.
//!
//! - `GET /escapists/host` (WebSocket): the host. The relay sends `{"code":"K7Q2MX"}`, then
//!   `{"peer":true}` when the friend joins and `{"peer":false}` when they leave (the code then
//!   works again). The code lasts as long as this socket.
//! - `GET /escapists/join/CODE`: the friend. The relay sends `{"ok":true}`, or
//!   `{"error":"..."}` and a close.
//!
//! While both are there, binary messages go from one to the other unchanged and in order. Text
//! messages from players are ignored. The relay knows nothing about the game.
//!
//! The Cuphead and Enter the Gungeon web ports use the same rooms on `/cuphead/...` and
//! `/gungeon/...`, each with its own `Rooms`.

use crate::{json_error, new_code, normalize_code, Ws, PING_EVERY};
use futures_util::{SinkExt, StreamExt};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::mpsc, time::Instant};
use tokio_tungstenite::tungstenite::Message;

/// Games open at once.
const MAX_ROOMS: usize = 500;
/// Biggest message passed on.
const MAX_MSG: usize = 1 << 20;
/// Messages waiting for a slow player before the other one is held back.
const QUEUE: usize = 256;
/// A player silent for this long (not even answering pings) is gone.
const IDLE_LIMIT: Duration = Duration::from_secs(60);

type Tx = mpsc::Sender<Message>;

struct Room {
    host: Tx,
    friend: Option<Tx>,
}

#[derive(Default)]
pub struct Rooms(Mutex<HashMap<String, Room>>);

#[derive(Debug, PartialEq)]
pub enum Route {
    Host,
    Join(String),
}

/// The part of the path after `/escapists`.
pub fn route(parts: &[&str]) -> Option<Route> {
    match parts {
        ["host"] => Some(Route::Host),
        ["join", code] => Some(Route::Join(normalize_code(code))),
        _ => None,
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Side {
    Host,
    Friend,
}

impl Rooms {
    fn open(&self, host: Tx) -> Option<String> {
        let mut rooms = self.0.lock().unwrap();
        if rooms.len() >= MAX_ROOMS {
            return None;
        }
        let code = loop {
            let code = new_code();
            if !rooms.contains_key(&code) {
                break code;
            }
        };
        rooms.insert(code.clone(), Room { host, friend: None });
        Some(code)
    }

    /// Takes the friend's place, and gives the host's queue.
    fn enter(&self, code: &str, friend: Tx) -> Result<Tx, &'static str> {
        let mut rooms = self.0.lock().unwrap();
        let room = rooms.get_mut(code).ok_or("no game is open with that code")?;
        if room.friend.is_some() {
            return Err("that game already has two players");
        }
        room.friend = Some(friend);
        Ok(room.host.clone())
    }

    fn other(&self, code: &str, side: Side) -> Option<Tx> {
        let rooms = self.0.lock().unwrap();
        let room = rooms.get(code)?;
        match side {
            Side::Host => room.friend.clone(),
            Side::Friend => Some(room.host.clone()),
        }
    }

    fn leave(&self, code: &str, side: Side) {
        let mut rooms = self.0.lock().unwrap();
        match side {
            // Dropping the room drops the friend's queue, which ends their connection.
            Side::Host => drop(rooms.remove(code)),
            Side::Friend => {
                if let Some(room) = rooms.get_mut(code) {
                    room.friend = None;
                }
            }
        }
    }
}

pub async fn handle(rooms: Arc<Rooms>, mut ws: Ws, route: Route) {
    let (tx, inbox) = mpsc::channel(QUEUE);
    let (code, side, hello) = match route {
        Route::Host => match rooms.open(tx) {
            Some(code) => {
                let hello = format!("{{\"code\":\"{code}\"}}");
                (code, Side::Host, hello)
            }
            None => return refuse(ws, "the relay is full, try again later").await,
        },
        Route::Join(code) => match rooms.enter(&code, tx) {
            Ok(host) => {
                let _ = host.send(Message::text("{\"peer\":true}")).await;
                (code, Side::Friend, "{\"ok\":true}".to_owned())
            }
            Err(why) => return refuse(ws, why).await,
        },
    };
    if ws.send(Message::text(hello)).await.is_ok() {
        play(&rooms, ws, inbox, &code, side).await;
    }
    let host = (side == Side::Friend).then(|| rooms.other(&code, side)).flatten();
    if let Some(host) = host {
        // Told before the place is free again, so the host never sees two friends at once.
        let _ = host.send(Message::text("{\"peer\":false}")).await;
    }
    rooms.leave(&code, side);
}

async fn refuse(mut ws: Ws, why: &str) {
    let _ = ws.send(json_error(why)).await;
    let _ = ws.close(None).await;
}

/// Carries messages until this player leaves or, for the friend, the host does.
async fn play(rooms: &Rooms, ws: Ws, mut inbox: mpsc::Receiver<Message>, code: &str, side: Side) {
    let (mut sink, mut source) = ws.split();
    // Two independent halves: a player who is slow to receive must not stop being read from,
    // or two players sending to each other at full queues would wait forever.
    let send = async {
        let mut ping = tokio::time::interval(PING_EVERY);
        loop {
            tokio::select! {
                message = inbox.recv() => match message {
                    Some(m) => if sink.send(m).await.is_err() { break },
                    None => break,
                },
                _ = ping.tick() => if sink.send(Message::Ping(Vec::new().into())).await.is_err() { break },
            }
        }
        let _ = sink.close().await;
    };
    let receive = async {
        let mut seen = Instant::now();
        loop {
            match tokio::time::timeout_at(seen + IDLE_LIMIT, source.next()).await {
                Ok(Some(Ok(m @ Message::Binary(_)))) => {
                    if m.len() > MAX_MSG {
                        break;
                    }
                    // Without a second player there is nobody to send it to.
                    if let Some(other) = rooms.other(code, side) {
                        let _ = other.send(m).await;
                    }
                }
                Ok(Some(Ok(Message::Close(_)))) | Ok(Some(Err(_))) | Ok(None) | Err(_) => break,
                Ok(Some(Ok(_))) => {}
            }
            seen = Instant::now();
        }
    };
    tokio::select! { _ = send => {}, _ = receive => {} }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::{TcpListener, TcpStream};
    use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

    type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

    async fn next(ws: &mut Client) -> Option<Message> {
        loop {
            match tokio::time::timeout(Duration::from_secs(5), ws.next()).await.expect("an answer") {
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return None,
                Some(Ok(m)) => return Some(m),
            }
        }
    }

    async fn text(ws: &mut Client) -> String {
        next(ws).await.unwrap().into_text().unwrap().to_string()
    }

    #[tokio::test]
    async fn two_players_play_and_a_third_is_turned_away() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = listener.local_addr().unwrap();
        tokio::spawn(crate::run(listener));
        let open = |path: String| async move {
            connect_async(format!("ws://{at}/escapists/{path}")).await.unwrap().0
        };

        let mut host = open("host".into()).await;
        let code = text(&mut host).await.split('"').nth(3).unwrap().to_owned();
        let typed = format!("{}-{}", &code[..3], &code[3..]).to_lowercase();
        // Sent to nobody: must not reach the friend later.
        host.send(Message::binary(vec![0])).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let mut friend = open(format!("join/{typed}")).await;
        assert_eq!(text(&mut friend).await, "{\"ok\":true}");
        assert_eq!(text(&mut host).await, "{\"peer\":true}");

        // More than fits the queues, both ways at once: all of it arrives, in order.
        let (mut hs, mut hr) = host.split();
        let (mut fs, mut fr) = friend.split();
        let count = 3000u32;
        let body = |i: u32| Message::binary([&i.to_le_bytes()[..], &[7; 2000]].concat());
        let check = |i: u32, m: Message| assert_eq!(m, body(i));
        tokio::join!(
            async { for i in 0..count { hs.send(body(i)).await.unwrap() } },
            async { for i in 0..count { fs.send(body(i)).await.unwrap() } },
            async {
                let mut i = 0;
                while i < count {
                    let m = hr.next().await.unwrap().unwrap();
                    if m.is_binary() { check(i, m); i += 1 }
                }
            },
            async {
                let mut i = 0;
                while i < count {
                    let m = fr.next().await.unwrap().unwrap();
                    if m.is_binary() { check(i, m); i += 1 }
                }
            },
        );
        let mut host = hs.reunite(hr).unwrap();
        let friend = fs.reunite(fr).unwrap();

        let mut third = open(format!("join/{code}")).await;
        assert!(text(&mut third).await.contains("two players"));
        assert!(text(&mut open("join/ZZZZZZ".into()).await).await.contains("no game"));

        // The friend leaves and comes back with the same code.
        drop(friend);
        assert_eq!(text(&mut host).await, "{\"peer\":false}");
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut friend = open(format!("join/{code}")).await;
        assert_eq!(text(&mut friend).await, "{\"ok\":true}");
        assert_eq!(text(&mut host).await, "{\"peer\":true}");

        // The host leaves: the friend is disconnected and the code ends.
        drop(host);
        assert!(next(&mut friend).await.is_none());
        assert!(text(&mut open(format!("join/{code}")).await).await.contains("no game"));
    }

    #[tokio::test]
    async fn cuphead_plays_the_same_way_with_its_own_codes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = listener.local_addr().unwrap();
        tokio::spawn(crate::run(listener));
        let open = |path: String| async move {
            connect_async(format!("ws://{at}/{path}")).await.unwrap().0
        };

        let mut host = open("cuphead/host".into()).await;
        let code = text(&mut host).await.split('"').nth(3).unwrap().to_owned();
        assert!(text(&mut open(format!("escapists/join/{code}")).await).await.contains("no game"));

        let mut friend = open(format!("cuphead/join/{code}")).await;
        assert_eq!(text(&mut friend).await, "{\"ok\":true}");
        assert_eq!(text(&mut host).await, "{\"peer\":true}");
        host.send(Message::binary(vec![1, 2])).await.unwrap();
        friend.send(Message::binary(vec![3])).await.unwrap();
        assert_eq!(next(&mut friend).await.unwrap(), Message::binary(vec![1, 2]));
        assert_eq!(next(&mut host).await.unwrap(), Message::binary(vec![3]));

        assert!(text(&mut open("cuphead/elsewhere".into()).await).await.contains("unknown path"));
    }

    #[tokio::test]
    async fn gungeon_plays_the_same_way_with_its_own_codes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = listener.local_addr().unwrap();
        tokio::spawn(crate::run(listener));
        let open = |path: String| async move {
            connect_async(format!("ws://{at}/{path}")).await.unwrap().0
        };

        let mut host = open("gungeon/host".into()).await;
        let code = text(&mut host).await.split('"').nth(3).unwrap().to_owned();
        assert!(text(&mut open(format!("escapists/join/{code}")).await).await.contains("no game"));

        let mut friend = open(format!("gungeon/join/{code}")).await;
        assert_eq!(text(&mut friend).await, "{\"ok\":true}");
        assert_eq!(text(&mut host).await, "{\"peer\":true}");
        host.send(Message::binary(vec![1, 2])).await.unwrap();
        friend.send(Message::binary(vec![3])).await.unwrap();
        assert_eq!(next(&mut friend).await.unwrap(), Message::binary(vec![1, 2]));
        assert_eq!(next(&mut host).await.unwrap(), Message::binary(vec![3]));

        assert!(text(&mut open("gungeon/elsewhere".into()).await).await.contains("unknown path"));
    }

    #[test]
    fn routes() {
        assert_eq!(route(&["host"]), Some(Route::Host));
        assert_eq!(route(&["join", "k7q-2mx"]), Some(Route::Join("K7Q2MX".into())));
        assert_eq!(route(&["elsewhere"]), None);
    }
}
