//! Hardware-free helpers shared by integration tests.

use std::{
    io,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::broadcast,
    task::JoinHandle,
};

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// One-response local HTTP server which returns the full request bytes.
pub async fn mock_http_once(
    status: u16,
    body: &'static str,
) -> io::Result<(SocketAddr, JoinHandle<io::Result<Vec<u8>>>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let body = body.as_bytes().to_vec();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await?;
        let request = read_http_request(&mut stream).await?;
        let reason = if status == 200 { "OK" } else { "Error" };
        let response = format!(
            "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(response.as_bytes()).await?;
        stream.write_all(&body).await?;
        stream.shutdown().await?;
        Ok(request)
    });
    Ok((address, task))
}

async fn read_http_request(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut chunk = [0_u8; 1024];
    loop {
        let count = stream.read(&mut chunk).await?;
        if count == 0 {
            break;
        }
        bytes.extend_from_slice(&chunk[..count]);
        if let Some(header_end) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
            let headers = String::from_utf8_lossy(&bytes[..header_end]);
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            if bytes.len() >= header_end + 4 + content_length {
                break;
            }
        }
    }
    Ok(bytes)
}

/// Local TCP peer which sends a scripted response and captures client bytes.
pub async fn fake_tcp_peer(
    response: Vec<u8>,
) -> io::Result<(SocketAddr, JoinHandle<io::Result<Vec<u8>>>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await?;
        let mut request = Vec::new();
        let mut buffer = [0_u8; 1024];
        let count = stream.read(&mut buffer).await?;
        request.extend_from_slice(&buffer[..count]);
        stream.write_all(&response).await?;
        Ok(request)
    });
    Ok((address, task))
}

/// In-memory GATT fake recording writes and exposing queued indications.
#[derive(Debug, Default)]
pub struct FakeBleGatt {
    pub writes: Vec<(u16, Vec<u8>)>,
    pub indications: Vec<Vec<u8>>,
    pub indication_enabled: bool,
}

impl FakeBleGatt {
    pub fn enable_indications(&mut self) {
        self.indication_enabled = true;
    }

    pub fn write(&mut self, handle: u16, value: &[u8]) {
        self.writes.push((handle, value.to_vec()));
    }

    pub fn push_indication(&mut self, value: &[u8]) {
        self.indications.push(value.to_vec());
    }
}

/// In-memory MQTT broker substitute for topic/payload contract tests.
#[derive(Clone, Debug)]
pub struct SimulatedMqttBroker {
    sender: broadcast::Sender<(String, Vec<u8>)>,
}

impl Default for SimulatedMqttBroker {
    fn default() -> Self {
        let (sender, _) = broadcast::channel(64);
        Self { sender }
    }
}

impl SimulatedMqttBroker {
    pub fn subscribe(&self) -> broadcast::Receiver<(String, Vec<u8>)> {
        self.sender.subscribe()
    }

    pub fn publish(&self, topic: impl Into<String>, payload: impl Into<Vec<u8>>) {
        let _ = self.sender.send((topic.into(), payload.into()));
    }
}

/// Monotonic clock controlled by a test, so retries and TTLs need no sleeps.
#[derive(Clone, Debug, Default)]
pub struct FakeClock(Arc<AtomicU64>);

impl FakeClock {
    pub fn now(&self) -> Duration {
        Duration::from_millis(self.0.load(Ordering::SeqCst))
    }

    pub fn advance(&self, duration: Duration) {
        self.0
            .fetch_add(duration.as_millis() as u64, Ordering::SeqCst);
    }
}

/// Unique temporary directory removed automatically when the test ends.
#[derive(Debug)]
pub struct TempConfigDir(PathBuf);

impl TempConfigDir {
    pub fn new() -> io::Result<Self> {
        let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("pecron-rs-test-{}-{sequence}", std::process::id()));
        std::fs::create_dir_all(&path)?;
        Ok(Self(path))
    }

    pub fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempConfigDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub fn load_fixture(relative: &str) -> io::Result<Vec<u8>> {
    std::fs::read(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(relative),
    )
}
