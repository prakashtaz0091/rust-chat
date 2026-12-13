use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Listening on 127.0.0.1:8080");

    loop {
        let (mut socket, addr) = listener.accept().await?;
        println!("{addr} connected");

        tokio::spawn(async move {
            let mut buf = [0u8; 1024];

            loop {
                let n = match socket.read(&mut buf).await {
                    Ok(0) => break, // client closed the connection
                    Ok(n) => n,
                    Err(e) => {
                        eprintln!("{addr} read error: {e}");
                        break;
                    }
                };

                let received_message = &buf[..n];

                if received_message.trim_ascii() == b"quit" {
                    break;
                }

                let message = if received_message.len() <= 3 {
                    b"less than or equal to 3\n".to_vec()
                } else {
                    received_message.to_ascii_uppercase()
                };

                if let Err(e) = socket.write_all(&message).await {
                    eprintln!("{addr} write error: {e}");
                    break;
                }
            }

            println!("{addr} disconnected");
        });
    }
}
