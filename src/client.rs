//! Клиентская половина: подключение, приём и декодирование кадров,
//! отправка событий ввода.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Result};
use log::{info, warn};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{self, UnboundedSender};
use tokio::task::JoinHandle;

use crate::protocol::{read_msg, write_msg, InputEvent, Msg, PROTO_VERSION};

/// Один декодированный кадр (RGBA, готов к показу в egui).
pub struct FrameData {
    pub seq: u64,
    pub width: u32,
    pub height: u32,
    pub rgba: Vec<u8>,
}

#[derive(Default)]
pub struct SessionState {
    pub frame: Option<Arc<FrameData>>,
    pub fps: f32,
    pub error: Option<String>,
}

pub struct Session {
    pub peer_name: String,
    pub addr: SocketAddr,
    /// Разрешение удалённого экрана (из Welcome).
    pub width: u32,
    pub height: u32,
    pub state: Arc<Mutex<SessionState>>,
    input: UnboundedSender<InputEvent>,
    task: JoinHandle<()>,
}

impl Session {
    /// Отправить событие ввода в сеть. Не блокирует.
    pub fn send_input(&self, ev: InputEvent) {
        let _ = self.input.send(ev);
    }

    /// Ошибка, пришедшая из сетевого потока (если соединение отвалилось).
    pub fn take_error(&self) -> Option<String> {
        self.state.lock().unwrap().error.take()
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Подключиться к пиру и выполнить рукопожатие.
pub async fn connect(addr: SocketAddr, my_name: String, token: String) -> Result<Session> {
    let mut sock = tokio::time::timeout(Duration::from_secs(6), TcpStream::connect(addr))
        .await
        .map_err(|_| anyhow!("таймаут подключения к {addr}"))?
        .map_err(|e| anyhow!("не удалось подключиться к {addr}: {e}"))?;
    let _ = sock.set_nodelay(true);

    write_msg(
        &mut sock,
        &Msg::Hello {
            version: PROTO_VERSION,
            name: my_name,
            token,
        },
    )
    .await
    .map_err(|e| anyhow!("ошибка отправки Hello: {e}"))?;

    let reply = tokio::time::timeout(Duration::from_secs(10), read_msg(&mut sock))
        .await
        .map_err(|_| anyhow!("{addr} не ответил на рукопожатие"))?
        .map_err(|e| anyhow!("ошибка чтения ответа: {e}"))?;

    let (peer_name, width, height) = match reply {
        Msg::Welcome {
            version,
            name,
            width,
            height,
            ..
        } => {
            if version != PROTO_VERSION {
                bail!("версия протокола сервера {version} не поддерживается");
            }
            (name, width, height)
        }
        Msg::Reject { reason } => bail!("сервер отказал: {reason}"),
        other => bail!("неожиданный ответ: {other:?}"),
    };

    info!("подключено к {peer_name} ({addr}), экран {width}x{height}");

    let state = Arc::new(Mutex::new(SessionState::default()));
    let (input_tx, mut input_rx) = mpsc::unbounded_channel::<InputEvent>();
    let (mut rd, mut wr) = sock.into_split();

    let st = state.clone();
    let task = tokio::spawn(async move {
        // Отправка ввода отдельной задачей: чтение кадров её не блокирует.
        let writer = tokio::spawn(async move {
            while let Some(ev) = input_rx.recv().await {
                if write_msg(&mut wr, &Msg::Input(ev)).await.is_err() {
                    break;
                }
            }
        });

        let mut last = Instant::now();
        let mut fps: f32 = 0.0;
        loop {
            let msg = match read_msg(&mut rd).await {
                Ok(m) => m,
                Err(e) => {
                    if e.kind() != std::io::ErrorKind::UnexpectedEof {
                        warn!("соединение потеряно: {e}");
                    }
                    st.lock().unwrap().error = Some(format!("соединение закрыто: {e}"));
                    break;
                }
            };
            match msg {
                Msg::Frame {
                    seq,
                    width,
                    height,
                    data,
                } => match decode(&data) {
                    Ok(rgba) => {
                        let now = Instant::now();
                        let dt = now.duration_since(last).as_secs_f32();
                        last = now;
                        if dt > 0.0 {
                            let inst = 1.0 / dt;
                            fps = if fps <= 0.0 {
                                inst
                            } else {
                                fps * 0.85 + inst * 0.15
                            };
                        }
                        let mut s = st.lock().unwrap();
                        s.frame = Some(Arc::new(FrameData {
                            seq,
                            width,
                            height,
                            rgba,
                        }));
                        s.fps = fps;
                    }
                    Err(e) => warn!("не удалось декодировать кадр: {e:#}"),
                },
                Msg::Reject { reason } => {
                    st.lock().unwrap().error = Some(reason);
                    break;
                }
                Msg::Bye => break,
                _ => {}
            }
        }
        writer.abort();
    });

    Ok(Session {
        peer_name,
        addr,
        width,
        height,
        state,
        input: input_tx,
        task,
    })
}

fn decode(jpeg: &[u8]) -> Result<Vec<u8>> {
    let img = image::load_from_memory_with_format(jpeg, image::ImageFormat::Jpeg)
        .map_err(|e| anyhow!("jpeg: {e}"))?;
    Ok(img.to_rgba8().into_raw())
}
