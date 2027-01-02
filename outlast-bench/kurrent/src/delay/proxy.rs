use std::io;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, copy};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep_until};

async fn forward(client: TcpStream, target: (&str, u16), delay: Duration) -> io::Result<()> {
    let server = TcpStream::connect(target).await?;
    server.set_nodelay(true)?;
    client.set_nodelay(true)?;
    let (mut requests, mut output) = client.into_split();
    let (mut input, mut upstream) = server.into_split();
    let (tx, mut rx) = mpsc::channel::<(Instant, Vec<u8>)>(64);
    let read = async move {
        let mut buf = [0; 16384];
        loop {
            let n = input.read(&mut buf).await?;
            if n == 0
                || tx
                    .send((Instant::now() + delay, buf[..n].to_vec()))
                    .await
                    .is_err()
            {
                return Ok::<_, io::Error>(());
            }
        }
    };
    let write = async move {
        while let Some((at, bytes)) = rx.recv().await {
            if at > Instant::now() {
                sleep_until(at).await;
            }
            output.write_all(&bytes).await?;
        }
        Ok::<_, io::Error>(())
    };
    tokio::select! {
        result = copy(&mut requests, &mut upstream) => result.map(|_| ()),
        result = async { tokio::try_join!(read, write) } => result.map(|_| ()),
    }
}

pub(super) async fn listen(host: String, port: u16, delay: Duration) -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let local = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (client, _) = listener.accept().await.unwrap();
            let host = host.clone();
            tokio::spawn(async move {
                if let Err(error) = forward(client, (&host, port), delay).await {
                    eprintln!("proxy connection ended: {error}");
                }
            });
        }
    });
    local
}
