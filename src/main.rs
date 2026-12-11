//! LAN Remote Desktop — минимальный удалённый рабочий стол для локальной сети.
//!
//! Один и тот же процесс одновременно:
//!   * сервер — принимает подключения и транслирует свой экран;
//!   * клиент — видит другие копии в сети и подключается к ним.
//!
//! Запуск: просто `lanrd` на обоих компьютерах.

mod app;
mod capture;
mod client;
mod discovery;
mod input;
mod protocol;
mod server;

use std::net::SocketAddr;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::anyhow;
use log::{error, info, warn};

const HELP: &str = "\
lanrd — удалённый рабочий стол для локальной сети (Windows / macOS)

Использование: lanrd [параметры]

  --name <имя>        Имя компьютера в списке (по умолчанию — системное)
  --port <порт>       TCP-порт трансляции (по умолчанию 48620)
  --token <строка>    Общий пароль. Проверяется при подключении (по умолчанию пусто)
  --fps <1-60>        Частота кадров (по умолчанию 20)
  --quality <10-95>   Качество JPEG (по умолчанию 70)
  --max-width <px>    Максимальная ширина кадра, 0 = без уменьшения (по умолчанию 1600)
  --input-scale <f>   Поправка координат мыши: 0.5 для Retina/HiDPI 200%
  --connect <ip:порт> Подключиться сразу при запуске
  --view-only         Только показывать экран, не применять ввод
  --no-server         Не принимать входящие подключения
  --no-discovery      Не искать компьютеры в сети (только ручной адрес)
  --debug             Подробный лог
  -h, --help          Эта справка
";

#[derive(Debug, Clone)]
struct Args {
    name: String,
    port: u16,
    token: String,
    fps: u8,
    quality: u8,
    max_width: u32,
    input_scale: f32,
    connect: Option<String>,
    view_only: bool,
    no_server: bool,
    no_discovery: bool,
    debug: bool,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            name: hostname(),
            port: discovery::DEFAULT_TCP_PORT,
            token: String::new(),
            fps: 20,
            quality: 70,
            max_width: 1600,
            input_scale: 1.0,
            connect: None,
            view_only: false,
            no_server: false,
            no_discovery: false,
            debug: false,
        }
    }
}

fn main() -> anyhow::Result<()> {
    let args = match parse_args() {
        Ok(Some(a)) => a,
        Ok(None) => return Ok(()),
        Err(e) => {
            eprintln!("Ошибка в аргументах: {e}\n\n{HELP}");
            std::process::exit(2);
        }
    };

    let filter = if args.debug { "debug" } else { "info" };
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or(filter)).init();

    if !capture::supported() {
        warn!("захват экрана недоступен на этой ОС: программа будет работать только клиентом");
    }

    let my_id = random_id();
    let peers = discovery::new_registry();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("lanrd-net")
        .enable_all()
        .build()?;
    let handle = rt.handle().clone();

    if !args.no_discovery {
        if let Err(e) = discovery::spawn(
            peers.clone(),
            discovery::Announce {
                id: my_id.clone(),
                name: args.name.clone(),
                tcp_port: args.port,
                version: protocol::PROTO_VERSION,
            },
        ) {
            warn!("обнаружение в сети недоступно: {e:#}");
        }
    }

    let server_on = !args.no_server;
    if server_on {
        let cfg = server::ServerCfg {
            name: args.name.clone(),
            port: args.port,
            token: args.token.clone(),
            fps: args.fps,
            quality: args.quality,
            max_width: args.max_width,
            view_only: args.view_only,
            input_scale: args.input_scale,
        };
        handle.spawn(async move {
            if let Err(e) = server::run(cfg).await {
                error!("сервер остановлен: {e:#}");
            }
        });
    }

    let autoconnect: Option<SocketAddr> = match args.connect.as_deref() {
        Some(s) => match s.parse::<SocketAddr>() {
            Ok(a) => Some(a),
            Err(_) => {
                // Разрешаем короткую запись "192.168.1.10" — подставляем порт.
                match format!("{s}:{}", args.port).parse::<SocketAddr>() {
                    Ok(a) => Some(a),
                    Err(_) => {
                        warn!("не понял адрес для --connect: {s}");
                        None
                    }
                }
            }
        },
        None => None,
    };

    info!("{} готов (TCP :{})", args.name, args.port);

    let app_ctx = app::AppCtx {
        peers,
        my_id,
        my_name: args.name.clone(),
        tcp_port: args.port,
        token: args.token.clone(),
        handle,
        autoconnect,
        server_on,
    };

    let native = eframe::NativeOptions {
        viewport: eframe::egui::ViewportBuilder::default()
            .with_inner_size([1150.0, 720.0])
            .with_min_inner_size([760.0, 480.0])
            .with_title("LAN Remote Desktop"),
        ..Default::default()
    };

    let result = eframe::run_native(
        "LAN Remote Desktop",
        native,
        Box::new(move |cc| Ok(Box::new(app::App::new(cc, app_ctx)))),
    );

    drop(rt);
    result.map_err(|e| anyhow!("окно не запустилось: {e}"))
}

fn parse_args() -> Result<Option<Args>, String> {
    let mut a = Args::default();
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        let mut next = |what: &str| -> Result<String, String> {
            it.next().ok_or_else(|| format!("после {what} нужно значение"))
        };
        match arg.as_str() {
            "-h" | "--help" => {
                println!("{HELP}");
                return Ok(None);
            }
            "--name" => a.name = next("--name")?,
            "--token" => a.token = next("--token")?,
            "--connect" => a.connect = Some(next("--connect")?),
            "--port" => {
                a.port = next("--port")?
                    .parse()
                    .map_err(|_| "плохой --port".to_string())?
            }
            "--fps" => {
                a.fps = next("--fps")?
                    .parse()
                    .map_err(|_| "плохой --fps".to_string())?
            }
            "--quality" => {
                a.quality = next("--quality")?
                    .parse()
                    .map_err(|_| "плохой --quality".to_string())?
            }
            "--max-width" => {
                a.max_width = next("--max-width")?
                    .parse()
                    .map_err(|_| "плохой --max-width".to_string())?
            }
            "--input-scale" => {
                a.input_scale = next("--input-scale")?
                    .parse()
                    .map_err(|_| "плохой --input-scale".to_string())?
            }
            "--view-only" => a.view_only = true,
            "--no-server" => a.no_server = true,
            "--no-discovery" => a.no_discovery = true,
            "--debug" => a.debug = true,
            other => return Err(format!("неизвестный параметр: {other}")),
        }
    }
    a.fps = a.fps.clamp(1, 60);
    if a.input_scale <= 0.05 || !a.input_scale.is_finite() {
        a.input_scale = 1.0;
    }
    Ok(Some(a))
}

fn hostname() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .or_else(|_| std::env::var("USER"))
        .map(|s| s.trim().to_string())
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "компьютер".to_string())
}

fn random_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let pid = std::process::id() as u64;
    let mut x = nanos ^ (pid << 32) ^ 0x9E37_79B9_7F4A_7C15;
    let mut out = String::with_capacity(12);
    for _ in 0..12 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.push(char::from_digit((x % 16) as u32, 16).unwrap_or('0'));
    }
    out
}
