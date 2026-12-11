//! Графический интерфейс: список пиров, окно удалённого экрана, ввод.

use std::net::SocketAddr;
use std::time::Duration;

use eframe::egui;
use tokio::runtime::Handle;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

use crate::client::Session;
use crate::discovery::{self, Registry};
use crate::protocol::{InputEvent, KeyCode, Mods, MouseButton};

pub struct AppCtx {
    pub peers: Registry,
    pub my_id: String,
    pub my_name: String,
    pub tcp_port: u16,
    pub token: String,
    pub handle: Handle,
    pub autoconnect: Option<SocketAddr>,
    pub server_on: bool,
}

type ConnectResult = Result<Session, String>;

pub struct App {
    ctx: AppCtx,
    session: Option<Session>,
    pending: Option<String>,
    connect_tx: UnboundedSender<ConnectResult>,
    connect_rx: UnboundedReceiver<ConnectResult>,
    texture: Option<egui::TextureHandle>,
    shown_seq: u64,
    /// Захвачена ли клавиатура (клик по картинке, F12 — отпустить).
    grab: bool,
    manual: String,
    note: Option<String>,
    buttons: (bool, bool, bool),
    last_ptr: Option<(i32, i32)>,
    autoconnect_done: bool,
    disconnect_requested: bool,
}

impl App {
    pub fn new(cc: &eframe::CreationContext<'_>, ctx: AppCtx) -> Self {
        cc.egui_ctx.set_visuals(egui::Visuals::dark());
        let (connect_tx, connect_rx) = mpsc::unbounded_channel();
        Self {
            ctx,
            session: None,
            pending: None,
            connect_tx,
            connect_rx,
            texture: None,
            shown_seq: 0,
            grab: false,
            manual: String::new(),
            note: None,
            buttons: (false, false, false),
            last_ptr: None,
            autoconnect_done: false,
            disconnect_requested: false,
        }
    }

    fn start_connect(&mut self, label: String, addr: SocketAddr) {
        if self.pending.is_some() || self.session.is_some() {
            return;
        }
        self.note = None;
        self.pending = Some(format!("{label} ({addr})"));
        let tx = self.connect_tx.clone();
        let name = self.ctx.my_name.clone();
        let token = self.ctx.token.clone();
        self.ctx.handle.spawn(async move {
            let res = crate::client::connect(addr, name, token)
                .await
                .map_err(|e| format!("{e:#}"));
            let _ = tx.send(res);
        });
    }

    fn drop_session(&mut self) {
        self.session = None;
        self.texture = None;
        self.shown_seq = 0;
        self.grab = false;
        self.last_ptr = None;
        self.buttons = (false, false, false);
        self.disconnect_requested = false;
    }

    // ---------------------------------------------------------------- панели

    fn side_panel(&mut self, ctx: &egui::Context) {
        let peers = discovery::peers_except(&self.ctx.peers, &self.ctx.my_id);
        let mut want: Option<(String, SocketAddr)> = None;
        let me_ip = discovery::local_ipv4()
            .map(|ip| ip.to_string())
            .unwrap_or_else(|| "127.0.0.1".into());
        let name = self.ctx.my_name.clone();
        let port = self.ctx.tcp_port;
        let server_on = self.ctx.server_on;
        let has_token = !self.ctx.token.is_empty();
        let busy = self.pending.is_some() || self.session.is_some();

        egui::SidePanel::left("peers")
            .resizable(true)
            .default_width(310.0)
            .show(ctx, |ui| {
                ui.add_space(4.0);
                ui.heading("LAN Remote Desktop");
                ui.add_space(2.0);
                ui.label(format!("Этот компьютер: {name}"));
                ui.label(format!("Адрес: {me_ip}:{port}"));
                ui.label(if server_on {
                    egui::RichText::new(format!("Сервер: слушаю :{port}"))
                        .color(egui::Color32::LIGHT_GREEN)
                } else {
                    egui::RichText::new("Сервер: выключен").color(egui::Color32::GRAY)
                });
                ui.label(if has_token {
                    egui::RichText::new("Токен доступа: задан")
                        .color(egui::Color32::LIGHT_GREEN)
                } else {
                    egui::RichText::new("Токен доступа: нет (открытая сеть)")
                        .color(egui::Color32::YELLOW)
                });

                ui.separator();
                ui.label(egui::RichText::new("Компьютеры в сети").strong());
                if peers.is_empty() {
                    ui.add_space(4.0);
                    ui.label(
                        egui::RichText::new(
                            "Пока никого не видно. Поиск идёт по UDP-broadcast\n\
                             (раз в 2 секунды). Если сеть блокирует broadcast —\n\
                             подключитесь по адресу вручную.",
                        )
                        .weak(),
                    );
                }
                for p in peers.iter() {
                    let age = p.age().as_secs_f32();
                    ui.horizontal(|ui| {
                        ui.vertical(|ui| {
                            ui.label(egui::RichText::new(&p.name).strong());
                            ui.label(
                                egui::RichText::new(format!("{} · {:.0} с назад", p.addr, age))
                                    .weak(),
                            );
                        });
                        ui.with_layout(
                            egui::Layout::right_to_left(egui::Align::Center),
                            |ui| {
                                if ui
                                    .add_enabled(!busy, egui::Button::new("Подключиться"))
                                    .clicked()
                                {
                                    want = Some((p.name.clone(), p.addr));
                                }
                            },
                        );
                    });
                    ui.separator();
                }

                ui.add_space(6.0);
                ui.label(egui::RichText::new("Подключиться по адресу").strong());
                ui.horizontal(|ui| {
                    ui.add(
                        egui::TextEdit::singleline(&mut self.manual)
                            .hint_text("192.168.1.10:48620")
                            .desired_width(170.0),
                    );
                    if ui.add_enabled(!busy, egui::Button::new("Войти")).clicked() {
                        match self.manual.trim().parse::<SocketAddr>() {
                            Ok(addr) => want = Some((addr.to_string(), addr)),
                            Err(_) => {
                                self.note = Some(
                                    "Адрес должен быть в виде IP:порт, например 192.168.1.10:48620"
                                        .into(),
                                )
                            }
                        }
                    }
                });

                if let Some(label) = &self.pending {
                    ui.separator();
                    ui.horizontal(|ui| {
                        ui.spinner();
                        ui.label(format!("Подключаюсь: {label}"));
                    });
                }
            });

        if let Some((label, addr)) = want {
            self.start_connect(label, addr);
        }
    }

    fn top_bar(&mut self, ctx: &egui::Context) {
        egui::TopBottomPanel::top("top").show(ctx, |ui| {
            ui.horizontal(|ui| {
                if let Some(sess) = &self.session {
                    ui.label(egui::RichText::new(format!("▶ {}", sess.peer_name)).strong());
                    let (fps, has_frame, err) = {
                        let st = sess.state.lock().unwrap();
                        (st.fps, st.frame.is_some(), st.error.clone())
                    };
                    ui.label(format!("{:.0} fps", fps));
                    ui.label(
                        egui::RichText::new(format!(
                            "{}x{} · {}",
                            sess.width, sess.height, sess.addr
                        ))
                        .weak(),
                    );
                    if !has_frame {
                        ui.spinner();
                        ui.label("ждём первый кадр…");
                    }
                    if let Some(e) = err {
                        ui.colored_label(egui::Color32::LIGHT_RED, e);
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("Отключиться").clicked() {
                            self.disconnect_requested = true;
                        }
                        if ui
                            .selectable_label(self.grab, "Клавиатура захвачена (F12 — отпустить)")
                            .clicked()
                        {
                            self.grab = !self.grab;
                        }
                    });
                } else {
                    ui.label(
                        egui::RichText::new("Выберите компьютер слева, чтобы увидеть его экран")
                            .weak(),
                    );
                }
            });
        });
    }

    fn central(&mut self, ctx: &egui::Context) {
        egui::CentralPanel::default().show(ctx, |ui| {
            if self.session.is_some() {
                let mut sess = self.session.take().unwrap();
                self.draw_remote(ui, &mut sess);
                if self.disconnect_requested {
                    self.drop_session();
                } else {
                    self.session = Some(sess);
                }
            } else {
                ui.centered_and_justified(|ui| {
                    ui.label(
                        egui::RichText::new(
                            "Экран удалённого компьютера появится здесь.\n\n\
                             Клик по картинке — захват клавиатуры, F12 — отпустить.\n\
                             Мышь и клавиатура работают на удалённой машине.",
                        )
                        .weak(),
                    );
                });
            }
        });
    }

    fn draw_remote(&mut self, ui: &mut egui::Ui, sess: &mut Session) {
        // ---- обновляем текстуру, если пришёл новый кадр ----
        let frame = sess.state.lock().unwrap().frame.clone();
        if let Some(f) = &frame {
            if f.seq != self.shown_seq || self.texture.is_none() {
                let img = egui::ColorImage::from_rgba_unmultiplied(
                    [f.width as usize, f.height as usize],
                    &f.rgba,
                );
                match self.texture.as_mut() {
                    Some(t) => t.set(img, egui::TextureOptions::NEAREST),
                    None => {
                        self.texture =
                            Some(ui.ctx().load_texture("remote", img, egui::TextureOptions::NEAREST))
                    }
                }
                self.shown_seq = f.seq;
            }
        }

        let (img_w, img_h) = match &frame {
            Some(f) => (f.width as f32, f.height as f32),
            None => (sess.width as f32, sess.height as f32),
        };

        let avail = ui.available_rect_before_wrap();
        let scale = (avail.width() / img_w.max(1.0))
            .min(avail.height() / img_h.max(1.0))
            .max(0.05);
        let size = egui::vec2(img_w * scale, img_h * scale);
        let rect = egui::Rect::from_center_size(avail.center(), size);
        let resp = ui.allocate_rect(rect, egui::Sense::click());

        if let Some(tex) = &self.texture {
            ui.painter().image(
                tex.id(),
                rect,
                egui::Rect::from_min_max(egui::pos2(0.0, 0.0), egui::pos2(1.0, 1.0)),
                egui::Color32::WHITE,
            );
        } else {
            ui.painter().rect_filled(rect, 2.0, egui::Color32::from_gray(20));
        }

        // ---- клик по картинке = захват клавиатуры ----
        if resp.clicked() {
            self.grab = true;
        }
        if !ui.ctx().input(|i| i.focused) {
            self.grab = false;
        }

        // ---- мышь ----
        let hovered = resp.hover_pos();
        if let Some(p) = hovered {
            let nx = ((p.x - rect.min.x) / rect.width()).clamp(0.0, 1.0);
            let ny = ((p.y - rect.min.y) / rect.height()).clamp(0.0, 1.0);
            let key = ((nx * 1000.0) as i32, (ny * 1000.0) as i32);
            if self.last_ptr != Some(key) {
                sess.send_input(InputEvent::PointerMove { x: nx, y: ny });
                self.last_ptr = Some(key);
            }
        }

        let (p1, p2, p3) = ui.ctx().input(|i| {
            (
                i.pointer.primary_down(),
                i.pointer.secondary_down(),
                i.pointer.button_down(egui::PointerButton::Middle),
            )
        });
        for (idx, now) in [(0usize, p1), (1, p2), (2, p3)] {
            let prev = match idx {
                0 => self.buttons.0,
                1 => self.buttons.1,
                _ => self.buttons.2,
            };
            if now != prev {
                // Нажатия шлём, только когда курсор над картинкой;
                // отпускания — всегда, чтобы кнопки не залипали.
                if prev || hovered.is_some() {
                    let button = match idx {
                        0 => MouseButton::Left,
                        1 => MouseButton::Right,
                        _ => MouseButton::Middle,
                    };
                    sess.send_input(InputEvent::Button {
                        button,
                        pressed: now,
                    });
                }
                match idx {
                    0 => self.buttons.0 = now,
                    1 => self.buttons.1 = now,
                    _ => self.buttons.2 = now,
                }
            }
        }

        if hovered.is_some() {
            let delta = ui.ctx().input(|i| i.raw_scroll_delta);
            if delta.y.abs() > 0.5 || delta.x.abs() > 0.5 {
                let dy = (-delta.y / 40.0).round() as i32;
                let dx = (-delta.x / 40.0).round() as i32;
                if dy != 0 || dx != 0 {
                    sess.send_input(InputEvent::Wheel { dx, dy });
                }
            }
        }

        // ---- клавиатура ----
        if self.grab {
            let events = ui.ctx().input(|i| i.events.clone());
            for ev in events {
                match ev {
                    egui::Event::Text(t) => {
                        if !t.is_empty() {
                            sess.send_input(InputEvent::Text(t));
                        }
                    }
                    egui::Event::Key {
                        key,
                        pressed,
                        modifiers,
                        ..
                    } => {
                        if pressed && key == egui::Key::F12 && !modifiers.any() {
                            self.grab = false;
                            continue;
                        }
                        // Обычные символы приходят отдельным Event::Text.
                        // Здесь — только комбинации и служебные клавиши.
                        let combo = modifiers.ctrl || modifiers.alt || modifiers.command;
                        let kc = match map_key(key) {
                            Some(kc) => Some(kc),
                            None if combo => key_char(key).map(KeyCode::Char),
                            None => None,
                        };
                        if kc.is_none() {
                            continue;
                        }
                        if let Some(kc) = kc {
                            sess.send_input(InputEvent::Key {
                                key: kc,
                                pressed,
                                mods: Mods {
                                    shift: modifiers.shift,
                                    ctrl: modifiers.ctrl,
                                    alt: modifiers.alt,
                                    meta: modifiers.mac_cmd || modifiers.command,
                                },
                            });
                        }
                    }
                    _ => {}
                }
            }
        }
    }
}

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        while let Ok(res) = self.connect_rx.try_recv() {
            self.pending = None;
            match res {
                Ok(s) => {
                    self.note = Some(format!("Подключено к {}", s.peer_name));
                    self.texture = None;
                    self.shown_seq = 0;
                    self.grab = true;
                    self.last_ptr = None;
                    self.session = Some(s);
                }
                Err(e) => self.note = Some(e),
            }
        }

        if let Some(e) = self.session.as_ref().and_then(|s| s.take_error()) {
            self.note = Some(e);
            self.drop_session();
        }

        if !self.autoconnect_done {
            self.autoconnect_done = true;
            if let Some(addr) = self.ctx.autoconnect.take() {
                self.start_connect(addr.to_string(), addr);
            }
        }

        self.top_bar(ctx);
        self.side_panel(ctx);
        self.central(ctx);

        if let Some(note) = self.note.clone() {
            egui::TopBottomPanel::bottom("note").show(ctx, |ui| {
                ui.horizontal(|ui| {
                    ui.colored_label(egui::Color32::LIGHT_BLUE, note);
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.small_button("✕").clicked() {
                            self.note = None;
                        }
                    });
                });
            });
        }

        // Частота перерисовки: во время сессии — плавно, иначе — раз в секунду.
        if self.session.is_some() {
            ctx.request_repaint_after(Duration::from_millis(8));
        } else if self.pending.is_some() {
            ctx.request_repaint_after(Duration::from_millis(50));
        } else {
            ctx.request_repaint_after(Duration::from_millis(1000));
        }
    }
}

/// Буква/цифра клавиши — для комбинаций с Ctrl/Alt/Cmd.
fn key_char(k: egui::Key) -> Option<char> {
    let name = k.name();
    if name.len() == 1 {
        return name.chars().next();
    }
    if let Some(d) = name.strip_prefix("Num") {
        return d.chars().next().filter(|c| c.is_ascii_digit());
    }
    None
}

fn map_key(k: egui::Key) -> Option<KeyCode> {
    use egui::Key as K;
    Some(match k {
        K::Enter => KeyCode::Enter,
        K::Escape => KeyCode::Escape,
        K::Tab => KeyCode::Tab,
        K::Backspace => KeyCode::Backspace,
        K::Delete => KeyCode::Delete,
        K::Home => KeyCode::Home,
        K::End => KeyCode::End,
        K::PageUp => KeyCode::PageUp,
        K::PageDown => KeyCode::PageDown,
        K::ArrowUp => KeyCode::ArrowUp,
        K::ArrowDown => KeyCode::ArrowDown,
        K::ArrowLeft => KeyCode::ArrowLeft,
        K::ArrowRight => KeyCode::ArrowRight,
        K::F1 => KeyCode::F(1),
        K::F2 => KeyCode::F(2),
        K::F3 => KeyCode::F(3),
        K::F4 => KeyCode::F(4),
        K::F5 => KeyCode::F(5),
        K::F6 => KeyCode::F(6),
        K::F7 => KeyCode::F(7),
        K::F8 => KeyCode::F(8),
        K::F9 => KeyCode::F(9),
        K::F10 => KeyCode::F(10),
        K::F11 => KeyCode::F(11),
        K::F12 => KeyCode::F(12),
        _ => return None,
    })
}
