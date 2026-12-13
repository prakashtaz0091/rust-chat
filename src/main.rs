use std::{net::SocketAddr, sync::Arc};

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        ConnectInfo, Path, State,
    },
    response::{Html, IntoResponse},
    routing::get,
    Router,
};
use dashmap::DashMap;
use tokio::sync::broadcast::{self, error::RecvError};

type Rooms = Arc<DashMap<String, broadcast::Sender<(SocketAddr, String)>>>;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let rooms: Rooms = Arc::new(DashMap::new());

    let app = Router::new()
        .route("/", get(|| async { Html(include_str!("index.html")) }))
        .route("/ws/{room}", get(ws_handler))
        .with_state(rooms);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
    println!("Open http://127.0.0.1:8080");

    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await
}

// Turns a normal HTTP request into a WebSocket connection
async fn ws_handler(
    ws: WebSocketUpgrade,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Path(room): Path<String>,
    State(rooms): State<Rooms>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, addr, room, rooms))
}

// Runs once per client, in its own task
async fn handle_socket(mut socket: WebSocket, addr: SocketAddr, room: String, rooms: Rooms) {
    // The first text message is the username
    let username = match socket.recv().await {
        Some(Ok(Message::Text(name))) => name.trim().to_string(),
        _ => return,
    };

    // Find this room or create it, then subscribe to it
    let (tx, mut rx) = {
        let entry = rooms
            .entry(room.clone())
            .or_insert_with(|| broadcast::channel(100).0);
        (entry.clone(), entry.subscribe())
    }; // the map lock is released here, before any .await
    let _ = tx.send((addr, format!("{username} joined")));

    loop {
        tokio::select! {
            // My client sent something
            incoming = socket.recv() => match incoming {
                Some(Ok(Message::Text(text))) => {
                    let _ = tx.send((addr, format!("{username}: {text}")));
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                Some(Ok(_)) => {} // ping, pong, binary: ignore
            },

            // Someone sent a message to the room
            received = rx.recv() => match received {
                Ok((from, text)) => {
                    if from != addr && socket.send(Message::Text(text.into())).await.is_err() {
                        break;
                    }
                }
                Err(RecvError::Lagged(n)) => eprintln!("{addr} missed {n} messages"),
                Err(RecvError::Closed) => break,
            },
        }
    }

    let _ = tx.send((addr, format!("{username} left the group")));
}