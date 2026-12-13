use std::{net::SocketAddr};

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        ConnectInfo, State, Path,
    },
    response::{Html, IntoResponse},
    routing::get,
    Router,
};
use tokio::sync::broadcast::{self, error::RecvError};

type Tx = broadcast::Sender<(SocketAddr, String, String)>;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let (tx, _) = broadcast::channel(100);

    let app = Router::new()
        .route("/", get(|| async { Html(include_str!("index.html")) }))
        .route("/ws/{room}", get(ws_handler))
        .with_state(tx);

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
    State(tx): State<Tx>,
    Path(room): Path<String>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, addr, tx, room))
}

// Runs once per client, in its own task
async fn handle_socket(mut socket: WebSocket, addr: SocketAddr, tx: Tx, room:String ) {
    // The first text message is the username
    let username = match socket.recv().await {
        Some(Ok(Message::Text(name))) => name.trim().to_string(),
        _ => return,
    };

    let mut rx = tx.subscribe();
    let _ = tx.send((addr, room.clone(), format!("{username} joined")));

    loop {
        tokio::select! {
            // My client sent something
            incoming = socket.recv() => match incoming {
                Some(Ok(Message::Text(text))) => {
                    let _ = tx.send((addr, room.clone(), format!("{username}: {text}")));
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                Some(Ok(_)) => {} // ping, pong, binary: ignore
            },

            // Someone sent a message to the room
            received = rx.recv() => match received {
                Ok((from, room_for, text)) => {
                    if from != addr && room == room_for && socket.send(Message::Text(text.into())).await.is_err() {
                        break;
                    }
                }
                Err(RecvError::Lagged(n)) => eprintln!("{addr} missed {n} messages"),
                Err(RecvError::Closed) => break,
            },
        }
    }

    let _ = tx.send((addr, room, format!("{username} left the group")));
}