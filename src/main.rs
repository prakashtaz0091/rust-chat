use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::broadcast::{self, error::RecvError};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Listening on 127.0.0.1:8080");

    // One channel for the whole room. Each message is (sender's address, text).
    let (tx, _) = broadcast::channel(100);

    loop {
        let (socket, addr) = listener.accept().await?;
        println!("{addr} connected");

        let tx = tx.clone();
        let mut rx = tx.subscribe();
        
        tokio::spawn(async move {
            let (reader, mut writer) = socket.into_split();
            let mut lines = BufReader::new(reader).lines();
            
            if writer.write_all(b"Enter your name: ").await.is_err() {
                return;
            }
            let username = match lines.next_line().await {
                Ok(Some(name)) => name.trim().to_string(),
                _ => return, // left before giving a name
            };
            let joined_message = format!("{username} joined");
            let _ = tx.send((addr, joined_message));
            
            loop {
                tokio::select! {
                    // My client typed a line
                    line = lines.next_line() => match line {
                        Ok(Some(text)) if text == "quit" => break,
                        Ok(Some(text)) => {
                            let _ = tx.send((addr, format!("{username}: {text}")));
                        }
                        Ok(None) => break, // client closed the connection
                        Err(e) => {
                            eprintln!("{addr} read error: {e}");
                            break;
                        }
                    },

                    // Someone sent a message to the room
                    received = rx.recv() => match received {
                        Ok((from, text)) => {
                            if from != addr {
                                let out = format!("{text}\n");
                                if writer.write_all(out.as_bytes()).await.is_err() {
                                    break;
                                }
                            }
                        }
                        Err(RecvError::Lagged(n)) => {
                            eprintln!("{addr} fell behind, missed {n} messages");
                        }
                        Err(RecvError::Closed) => break,
                    },
                }
            }
            let _ = tx.send((addr, format!("{username} left the group")));
            println!("{addr} disconnected");
        });
    }
}
