//! Серверная половина: приём подключений и трансляция экрана.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Result};
use log::{info, warn};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, Semaphore};

use crate::capture::Capturer;
use crate::input::Injector;
use crate::protocol::{read_msg, write_msg, InputEvent, Msg, PROTO_VERSION};

/// Максимум одновременных зрителей.
const MAX_VIEWERS: usize = 4;

#[derive(Clone, Debug)]
pub struct ServerCfg {
    pub name: String,
    pub port: u16,
    pub token: String,
    pub fps: u8,
    pub quality: u8,
    pub max_width: u32,
    /// Не применять входящий ввод (только просмотр).
    pub view_only: bool,
    /// Поправка координат ввода (для Retina/HiDPI: 0.5 при масштабе 200%).
    pub input_scale: f32,
}

/// Принимает подключения бесконечно. Возвращается только при фатальной ошибке.
pub async fn run(cfg: ServerCfg) -> Result<()> {
    let listener = TcpListener::bind(("0.0.0.0", cfg.port))
        .await
        .map_err(|e| anyhow!("не удалось занять TCP-порт {}: {e}", cfg.port))?;
    info!("сервер слушает 0.0.0.0:{}", cfg.port);

    let sem = Arc::new(Semaphore::new(MAX_VIEWERS));
    loop {
        let (mut sock, peer) = match listener.accept().await {
            Ok(v) => v,
            Err(e) => {
                warn!("accept failed: {e}");
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
        };
        let Ok(permit) = sem.clone().try_acquire_owned() else {
            let _ = write_msg(
                &mut sock,
                &Msg::Reject {
                    reason: "слишком много подключений".into(),
                },
            )
            .await;
            continue;
        };
        let cfg = cfg.clone();
        tokio::spawn(async move {
            if let Err(e) = handle(sock, peer, cfg).await {
                info!("сессия с {peer} завершена: {e:#}");
            }
            drop(permit);
        });
    }
}

async fn handle(mut sock: TcpStream, peer: SocketAddr, cfg: ServerCfg) -> Result<()> {
    let _ = sock.set_nodelay(true);

    // --- рукопожатие ---
    let hello = tokio::time::timeout(Duration::from_secs(10), read_msg(&mut sock))
        .await
        .map_err(|_| anyhow!("таймаут рукопожатия"))??;

    let viewer_name = match hello {
        Msg::Hello {
            version,
            name,
            token,
        } => {
            if version != PROTO_VERSION {
                let _ = write_msg(
                    &mut sock,
                    &Msg::Reject {
                        reason: format!("версия протокола {version} != {PROTO_VERSION}"),
                    },
                )
                .await;
                return Err(anyhow!("несовпадение версии протокола"));
            }
            if !cfg.token.is_empty() && token != cfg.token {
                let _ = write_msg(
                    &mut sock,
                    &Msg::Reject {
                        reason: "неверный токен".into(),
                    },
                )
                .await;
                return Err(anyhow!("неверный токен от {peer}"));
            }
            name
        }
        other => {
            let _ = write_msg(
                &mut sock,
                &Msg::Reject {
                    reason: "ожидалось Hello".into(),
                },
            )
            .await;
            return Err(anyhow!("неожиданное сообщение: {other:?}"));
        }
    };
    info!("подключился {viewer_name} ({peer})");

    // --- запуск потока захвата ---
    let (size_tx, size_rx) = oneshot::channel::<Result<(u32, u32), String>>();
    let (frame_tx, mut frame_rx) = mpsc::channel::<Msg>(2);
    let stop = Arc::new(AtomicBool::new(false));
    {
        let stop = stop.clone();
        let (fps, quality, max_width) = (cfg.fps, cfg.quality, cfg.max_width);
        thread::Builder::new()
            .name("screen-capture".into())
            .spawn(move || streamer(stop, frame_tx, size_tx, fps, quality, max_width))
            .map_err(|e| anyhow!("не удалось создать поток захвата: {e}"))?;
    }

    let (width, height) = match tokio::time::timeout(Duration::from_secs(8), size_rx).await {
        Ok(Ok(Ok(size))) => size,
        Ok(Ok(Err(e))) => {
            let _ = write_msg(&mut sock, &Msg::Reject { reason: e.clone() }).await;
            return Err(anyhow!("захват экрана недоступен: {e}"));
        }
        _ => return Err(anyhow!("захват экрана не ответил вовремя")),
    };

    write_msg(
        &mut sock,
        &Msg::Welcome {
            version: PROTO_VERSION,
            name: cfg.name.clone(),
            width,
            height,
            fps: cfg.fps,
        },
    )
    .await?;

    // --- разделяем сокет: запись кадров и чтение ввода ---
    let (mut rd, mut wr) = sock.into_split();

    let writer = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(5));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                maybe = frame_rx.recv() => match maybe {
                    Some(msg) => {
                        if write_msg(&mut wr, &msg).await.is_err() { break; }
                    }
                    None => break,
                },
                _ = ticker.tick() => {
                    if write_msg(&mut wr, &Msg::Ping).await.is_err() { break; }
                }
            }
        }
    });

    let injector = Injector::spawn((width, height), cfg.input_scale);
    let view_only = cfg.view_only;
    let mut remote_inputs = 0u64;
    loop {
        match read_msg(&mut rd).await {
            Ok(Msg::Input(ev)) => {
                if view_only {
                    continue;
                }
                if !matches!(ev, InputEvent::PointerMove { .. }) {
                    remote_inputs += 1;
                }
                injector.send(ev);
            }
            Ok(Msg::Bye) => break,
            Ok(_) => continue,
            Err(e) => {
                if e.kind() != std::io::ErrorKind::UnexpectedEof {
                    info!("чтение от {peer}: {e}");
                }
                break;
            }
        }
    }

    stop.store(true, Ordering::Relaxed);
    writer.abort();
    info!("сессия с {viewer_name} закрыта (событий ввода: {remote_inputs})");
    Ok(())
}

/// Блокирующий цикл: снять кадр → сжать → отдать в канал (с потерей кадров).
fn streamer(
    stop: Arc<AtomicBool>,
    frames: mpsc::Sender<Msg>,
    size_tx: oneshot::Sender<Result<(u32, u32), String>>,
    fps: u8,
    quality: u8,
    max_width: u32,
) {
    let mut cap = match Capturer::new() {
        Ok(c) => c,
        Err(e) => {
            let _ = size_tx.send(Err(format!("{e:#}")));
            return;
        }
    };
    let size = cap.size();
    let _ = size_tx.send(Ok(size));

    let interval = Duration::from_micros(1_000_000 / u64::from(fps.max(1)));
    let mut seq: u64 = 0;
    let mut last_sig: Option<u64> = None;
    let mut last_sent = Instant::now();
    let mut failures = 0u32;

    while !stop.load(Ordering::Relaxed) {
        let started = Instant::now();
        match cap.grab(max_width, quality) {
            Ok(g) => {
                failures = 0;
                // Шлём кадр, только если картинка изменилась (или раз в секунду).
                let changed =
                    last_sig != Some(g.sig) || last_sent.elapsed() >= Duration::from_secs(1);
                if changed {
                    seq += 1;
                    let msg = Msg::Frame {
                        seq,
                        width: g.width,
                        height: g.height,
                        data: g.jpeg,
                    };
                    match frames.try_send(msg) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            // Сеть не успевает — теряем кадр, но стрим не рвём.
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                    }
                    last_sig = Some(g.sig);
                    last_sent = Instant::now();
                }
            }
            Err(e) => {
                failures += 1;
                if failures == 1 || failures % 20 == 0 {
                    warn!("захват экрана: {e:#}");
                }
                if failures > 100 {
                    break;
                }
                thread::sleep(Duration::from_millis(200));
            }
        }
        let rest = interval.saturating_sub(started.elapsed());
        if !rest.is_zero() {
            thread::sleep(rest);
        }
    }
}
