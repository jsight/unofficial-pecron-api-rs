//! Optional live terminal dashboard for the Pecron command-line client.
//!
//! This module is available only with the `tui` feature. Its view state and
//! rendering are deterministic for a supplied snapshot and clock value, so
//! the UI can be tested without a terminal or device.

use std::{
    borrow::Cow, collections::HashSet, future::Future, io, io::IsTerminal, net::IpAddr,
    time::Duration,
};

use crossterm::{
    event::{Event, EventStream, KeyCode, KeyEventKind, KeyModifiers},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use futures_util::StreamExt;
use ratatui::{
    Terminal,
    backend::CrosstermBackend,
    layout::{Alignment, Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Clear, List, ListItem, ListState, Paragraph, Wrap},
};
use tokio::sync::mpsc;

use crate::{
    Device, MonitorControl, MonitorQuality, MonitorSnapshot, PecronError, Region, Result,
    SecretString, monitor::DeviceStatus,
};
use zeroize::Zeroize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum View {
    Dashboard,
    Details,
    Diagnostics,
    Raw,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TuiAction {
    Continue,
    Exit,
    Reconfigure,
    Control(MonitorControl),
}

/// Result requested by the operator from the live dashboard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TuiExit {
    Quit,
    Reconfigure,
}

/// All state needed to draw a stable dashboard frame.
#[derive(Debug, Clone)]
pub struct TuiState {
    snapshot: Option<MonitorSnapshot>,
    selected_device: usize,
    view: View,
    show_help: bool,
    paused: bool,
    now_unix_ms: u64,
    refresh_interval: Duration,
    low_battery_threshold: u8,
    raw_scroll: u16,
    diagnostics_scroll: u16,
    status_message: String,
    cloud_4007_guidance: Option<String>,
    cloud_4026_warning: Option<String>,
    cloud_4026_warning_count: u64,
    cloud_4026_remediation: Option<String>,
}

impl TuiState {
    /// Create dashboard state with the active monitor cadence and alert limit.
    pub fn new(refresh_interval: Duration, low_battery_threshold: u8) -> Self {
        Self {
            snapshot: None,
            selected_device: 0,
            view: View::Dashboard,
            show_help: false,
            paused: false,
            now_unix_ms: unix_time_ms(),
            refresh_interval,
            low_battery_threshold,
            raw_scroll: 0,
            diagnostics_scroll: 0,
            status_message: "Waiting for the first status snapshot".into(),
            cloud_4007_guidance: None,
            cloud_4026_warning: None,
            cloud_4026_warning_count: 0,
            cloud_4026_remediation: None,
        }
    }

    /// Set the UI clock explicitly. Hosts and tests can advance it without
    /// sleeping, which keeps freshness rendering deterministic.
    pub fn set_clock_unix_ms(&mut self, now_unix_ms: u64) {
        self.now_unix_ms = now_unix_ms;
    }

    /// Replace the latest monitor result and keep device focus in range.
    pub fn update_snapshot(&mut self, snapshot: MonitorSnapshot) {
        if self.selected_device >= snapshot.devices.len() {
            self.selected_device = snapshot.devices.len().saturating_sub(1);
        }
        self.snapshot = Some(snapshot);
    }

    /// Apply a key press and return any monitor action the host must execute.
    fn handle_key(&mut self, key: KeyCode) -> TuiAction {
        if self.show_help {
            if matches!(key, KeyCode::Esc | KeyCode::Char('?') | KeyCode::F(1)) {
                self.show_help = false;
            }
            return TuiAction::Continue;
        }
        match key {
            KeyCode::Char('q') | KeyCode::Esc => TuiAction::Exit,
            KeyCode::Char('s') => TuiAction::Reconfigure,
            KeyCode::Char('?') | KeyCode::F(1) => {
                self.show_help = true;
                TuiAction::Continue
            }
            KeyCode::Char('j') | KeyCode::Down => {
                let count = self.device_count();
                if count > 0 {
                    self.selected_device = (self.selected_device + 1) % count;
                }
                TuiAction::Continue
            }
            KeyCode::Char('k') | KeyCode::Up => {
                let count = self.device_count();
                if count > 0 {
                    self.selected_device = if self.selected_device == 0 {
                        count - 1
                    } else {
                        self.selected_device - 1
                    };
                }
                TuiAction::Continue
            }
            KeyCode::Char('1') => {
                self.view = View::Dashboard;
                self.raw_scroll = 0;
                self.diagnostics_scroll = 0;
                TuiAction::Continue
            }
            KeyCode::Char('2') => {
                self.view = View::Details;
                self.raw_scroll = 0;
                self.diagnostics_scroll = 0;
                TuiAction::Continue
            }
            KeyCode::Char('3') => {
                self.view = View::Diagnostics;
                self.raw_scroll = 0;
                self.diagnostics_scroll = 0;
                TuiAction::Continue
            }
            KeyCode::Char('4') => {
                self.view = View::Raw;
                self.raw_scroll = 0;
                self.diagnostics_scroll = 0;
                TuiAction::Continue
            }
            KeyCode::Tab => {
                self.view = match self.view {
                    View::Dashboard => View::Details,
                    View::Details => View::Diagnostics,
                    View::Diagnostics | View::Raw => View::Dashboard,
                };
                self.raw_scroll = 0;
                self.diagnostics_scroll = 0;
                TuiAction::Continue
            }
            KeyCode::PageDown | KeyCode::Char(' ') if self.view == View::Raw => {
                self.raw_scroll = self.raw_scroll.saturating_add(10);
                TuiAction::Continue
            }
            KeyCode::PageUp | KeyCode::Backspace if self.view == View::Raw => {
                self.raw_scroll = self.raw_scroll.saturating_sub(10);
                TuiAction::Continue
            }
            KeyCode::PageDown | KeyCode::Char(' ') if self.view == View::Diagnostics => {
                self.diagnostics_scroll = self.diagnostics_scroll.saturating_add(6);
                TuiAction::Continue
            }
            KeyCode::PageUp | KeyCode::Backspace if self.view == View::Diagnostics => {
                self.diagnostics_scroll = self.diagnostics_scroll.saturating_sub(6);
                TuiAction::Continue
            }
            KeyCode::Char('p') => {
                self.paused = !self.paused;
                if self.paused {
                    self.status_message = "Polling paused".into();
                    TuiAction::Control(MonitorControl::Pause)
                } else {
                    self.status_message = "Polling resumed".into();
                    TuiAction::Control(MonitorControl::Resume)
                }
            }
            KeyCode::Char('r') => {
                self.status_message = "Poll requested; configured sources will be retried".into();
                TuiAction::Control(MonitorControl::PollNow)
            }
            _ => TuiAction::Continue,
        }
    }

    fn device_count(&self) -> usize {
        self.snapshot
            .as_ref()
            .map_or(0, |snapshot| snapshot.devices.len())
    }

    fn set_alert_notice(&mut self, notice: String) {
        self.status_message = format!("Alert: {notice}");
    }

    fn set_cloud_notice(&mut self, notice: String) {
        self.status_message = "New Pecron cloud guidance; open Connection diagnostics".into();
        if notice.starts_with("Pecron cloud reported system code 4007 ") {
            self.cloud_4007_guidance.get_or_insert(notice);
        } else if notice.starts_with("Pecron cloud system code 4026 ") {
            self.cloud_4026_warning_count = self.cloud_4026_warning_count.saturating_add(1);
            self.cloud_4026_warning = Some(notice);
        } else if notice.starts_with("Current poll interval") && notice.contains("raise it") {
            self.cloud_4026_remediation.get_or_insert(notice);
        }
    }

    fn cloud_guidance_lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        if let Some(guidance) = &self.cloud_4007_guidance {
            lines.push(format!("Code 4007 guidance: {guidance}"));
        }
        if let Some(warning) = &self.cloud_4026_warning {
            lines.push(format!(
                "Code 4026 warning ({} occurrence(s)): {warning}",
                self.cloud_4026_warning_count
            ));
        }
        if let Some(remediation) = &self.cloud_4026_remediation {
            lines.push(format!("Quota remediation: {remediation}"));
        }
        lines
    }

    fn selected(&self) -> Option<(&MonitorSnapshot, &DeviceStatus)> {
        let snapshot = self.snapshot.as_ref()?;
        let status = snapshot.devices.get(self.selected_device)?;
        Some((snapshot, status))
    }

    fn render(&self, frame: &mut ratatui::Frame<'_>) {
        let area = frame.area();
        let footer_height = if area.width < 72 { 4 } else { 3 };
        let sections = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Length(3),
                Constraint::Min(3),
                Constraint::Length(footer_height),
            ])
            .split(area);

        self.render_header(frame, sections[0]);
        match self.view {
            View::Dashboard => self.render_dashboard(frame, sections[1]),
            View::Details => self.render_details(frame, sections[1]),
            View::Diagnostics => self.render_diagnostics(frame, sections[1]),
            View::Raw => self.render_raw(frame, sections[1]),
        }
        self.render_footer(frame, sections[2]);
        if self.show_help {
            self.render_help(frame, area);
        }
    }

    fn render_header(&self, frame: &mut ratatui::Frame<'_>, area: Rect) {
        let state = if self.paused { "PAUSED" } else { "LIVE" };
        let state_style = Style::default()
            .fg(if self.paused {
                Color::Yellow
            } else {
                Color::Green
            })
            .add_modifier(Modifier::BOLD);
        let line = if area.width < 72 {
            Line::from(vec![
                Span::styled(
                    " PECRON ",
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw("· "),
                Span::styled(state, state_style),
                Span::raw(format!(" · refresh {}s", self.refresh_interval.as_secs())),
            ])
        } else {
            Line::from(vec![
                Span::styled(
                    " PECRON ",
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw("  Local + cloud power monitor"),
                Span::raw("                                      "),
                Span::styled(format!(" {state} "), state_style),
                Span::raw(format!("  refresh {}s ", self.refresh_interval.as_secs())),
            ])
        };
        frame.render_widget(
            Paragraph::new(line).block(
                Block::default()
                    .borders(Borders::ALL)
                    .border_style(Style::default().fg(Color::Cyan)),
            ),
            area,
        );
    }

    fn render_dashboard(&self, frame: &mut ratatui::Frame<'_>, area: Rect) {
        let Some((snapshot, status)) = self.selected() else {
            frame.render_widget(
                Paragraph::new("Waiting for device data…\n\nNo control writes are available in this read-only dashboard.")
                    .alignment(Alignment::Center)
                    .block(Block::default().title(" Pecron devices ").borders(Borders::ALL))
                    .wrap(Wrap { trim: true }),
                area,
            );
            return;
        };

        let (list_area, main_area) = if area.width >= 88 {
            let columns = Layout::default()
                .direction(Direction::Horizontal)
                .constraints([Constraint::Length(27), Constraint::Min(50)])
                .split(area);
            (columns[0], columns[1])
        } else {
            let rows = Layout::default()
                .direction(Direction::Vertical)
                .constraints([Constraint::Length(4), Constraint::Min(4)])
                .split(area);
            (rows[0], rows[1])
        };
        self.render_device_list(frame, list_area);
        self.render_metrics(frame, main_area, snapshot, status);
    }

    fn render_device_list(&self, frame: &mut ratatui::Frame<'_>, area: Rect) {
        let devices = self
            .snapshot
            .as_ref()
            .map(|snapshot| snapshot.devices.as_slice())
            .unwrap_or_default();
        let items = devices
            .iter()
            .map(|device| {
                let (label, color) = self.status_label(device);
                let battery = device
                    .telemetry
                    .as_ref()
                    .and_then(|telemetry| telemetry.battery_percentage)
                    .map(|value| format!("{value:>3}%"))
                    .unwrap_or_else(|| "  --".into());
                ListItem::new(Line::from(vec![
                    Span::styled(format!("{label:>7} "), Style::default().fg(color)),
                    Span::styled(battery, Style::default().add_modifier(Modifier::BOLD)),
                    Span::raw(format!(" {}", device.device_name)),
                ]))
            })
            .collect::<Vec<_>>();
        let mut state = ListState::default();
        if !items.is_empty() {
            state.select(Some(self.selected_device.min(items.len() - 1)));
        }
        let list = List::new(items)
            .block(Block::default().title(" Devices ").borders(Borders::ALL))
            .highlight_style(
                Style::default()
                    .fg(Color::Cyan)
                    .add_modifier(Modifier::BOLD),
            )
            .highlight_symbol("› ");
        frame.render_stateful_widget(list, area, &mut state);
    }

    fn render_metrics(
        &self,
        frame: &mut ratatui::Frame<'_>,
        area: Rect,
        snapshot: &MonitorSnapshot,
        status: &DeviceStatus,
    ) {
        let title = format!(" {} · {} ", status.device_name, self.status_label(status).0);
        let outer = Block::default().title(title).borders(Borders::ALL);
        let inner = outer.inner(area);
        frame.render_widget(outer, area);
        let Some(telemetry) = status.telemetry.as_ref() else {
            frame.render_widget(
                Paragraph::new(format!(
                    "No telemetry received. Connection: {} · quality: {}\n{}",
                    source_label(status),
                    quality_label(status.quality),
                    self.status_message
                ))
                .alignment(Alignment::Center)
                .wrap(Wrap { trim: true }),
                inner,
            );
            return;
        };

        if inner.width < 66 || inner.height < 13 {
            let (battery_label, battery_color) = self.status_label(status);
            let freshness = self
                .age_seconds(snapshot, status)
                .map(|seconds| format!("{} ago", format_age(seconds)))
                .unwrap_or_else(|| "unknown".into());
            let lines = vec![
                Line::from(vec![
                    Span::styled("BATTERY ", bold()),
                    Span::styled(
                        telemetry
                            .battery_percentage
                            .map_or_else(|| "unknown".into(), |value| format!("{value}%")),
                        Style::default()
                            .fg(battery_color)
                            .add_modifier(Modifier::BOLD),
                    ),
                    Span::raw(format!(" · {battery_label}")),
                ]),
                Line::from(vec![
                    Span::styled("INPUT / OUTPUT ", bold()),
                    Span::raw(format!(
                        "{} W / {} W",
                        telemetry
                            .total_input_power
                            .map_or_else(|| "?".into(), |value| value.to_string()),
                        telemetry
                            .total_output_power
                            .map_or_else(|| "?".into(), |value| value.to_string())
                    )),
                ]),
                Line::from(vec![
                    Span::styled("TEMP / VOLTAGE ", bold()),
                    Span::raw(format!(
                        "{} °C / {} V",
                        telemetry
                            .temperature
                            .map_or_else(|| "?".into(), |value| format!("{value:.1}")),
                        telemetry
                            .voltage
                            .map_or_else(|| "?".into(), |value| format!("{value:.1}"))
                    )),
                ]),
                Line::from(vec![
                    Span::styled("CONNECTION ", bold()),
                    Span::raw(format!(
                        "{} · {} · ",
                        source_label(status),
                        quality_label(status.quality)
                    )),
                    Span::styled("FRESHNESS ", bold()),
                    Span::raw(freshness),
                ]),
            ];
            frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), inner);
            return;
        }

        let rows = if inner.height >= 13 { 4 } else { 3 };
        let row_chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints(vec![Constraint::Length(3); rows])
            .split(inner);
        let metrics = [
            (
                "BATTERY",
                telemetry
                    .battery_percentage
                    .map(|value| format!("{value}%"))
                    .unwrap_or_else(|| "Unknown".into()),
            ),
            (
                "NET POWER",
                status
                    .net_battery_power_w
                    .map(|watts| format!("{watts:+.0} W"))
                    .unwrap_or_else(|| "Unknown".into()),
            ),
            (
                "INPUT",
                telemetry
                    .total_input_power
                    .map(|watts| format!("{watts} W"))
                    .unwrap_or_else(|| "Unknown".into()),
            ),
            (
                "OUTPUT",
                telemetry
                    .total_output_power
                    .map(|watts| format!("{watts} W"))
                    .unwrap_or_else(|| "Unknown".into()),
            ),
            (
                "TEMPERATURE",
                telemetry
                    .temperature
                    .map(|value| format!("{value:.1} °C"))
                    .unwrap_or_else(|| "Unknown".into()),
            ),
            (
                "VOLTAGE",
                telemetry
                    .voltage
                    .map(|value| format!("{value:.1} V"))
                    .unwrap_or_else(|| "Unknown".into()),
            ),
            (
                "CONNECTION",
                format!(
                    "{} · {}",
                    source_label(status),
                    quality_label(status.quality)
                ),
            ),
            (
                "FRESHNESS",
                self.age_seconds(snapshot, status)
                    .map(|seconds| format!("{} ago", format_age(seconds)))
                    .unwrap_or_else(|| "No observation".into()),
            ),
        ];
        for (index, row) in row_chunks.iter().enumerate() {
            let columns = Layout::default()
                .direction(Direction::Horizontal)
                .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
                .split(*row);
            for column in 0..2 {
                let metric_index = index * 2 + column;
                if let Some((label, value)) = metrics.get(metric_index) {
                    let color = if *label == "CONNECTION" {
                        self.status_label(status).1
                    } else if *label == "BATTERY" {
                        telemetry
                            .battery_percentage
                            .filter(|value| *value <= i32::from(self.low_battery_threshold))
                            .map_or(Color::Green, |_| Color::Yellow)
                    } else {
                        Color::White
                    };
                    let card = Paragraph::new(value.as_str())
                        .style(Style::default().fg(color).add_modifier(Modifier::BOLD))
                        .block(Block::default().title(*label).borders(Borders::ALL))
                        .wrap(Wrap { trim: true });
                    frame.render_widget(card, columns[column]);
                }
            }
        }
    }

    fn render_details(&self, frame: &mut ratatui::Frame<'_>, area: Rect) {
        let Some((snapshot, status)) = self.selected() else {
            self.render_empty_view(frame, area);
            return;
        };
        let mut lines = vec![
            Line::from(vec![
                Span::styled("Device  ", bold()),
                Span::raw(&status.device_name),
            ]),
            Line::from(vec![
                Span::styled("Key     ", bold()),
                Span::raw(&status.device_key),
            ]),
            Line::from(vec![
                Span::styled("Model   ", bold()),
                Span::raw(&status.model),
            ]),
            Line::from(vec![
                Span::styled("Status  ", bold()),
                Span::raw(
                    status
                        .operation_status()
                        .unwrap_or_else(|| quality_label(status.quality).into()),
                ),
            ]),
            Line::from(vec![
                Span::styled("Source  ", bold()),
                Span::raw(format!(
                    "{} ({})",
                    source_label(status),
                    quality_label(status.quality)
                )),
            ]),
            Line::from(vec![
                Span::styled("Fresh   ", bold()),
                Span::raw(
                    self.age_seconds(snapshot, status)
                        .map(|seconds| format!("{} old", format_age(seconds)))
                        .unwrap_or_else(|| "No observation".into()),
                ),
            ]),
        ];
        if let Some(cloud) = &status.cloud_availability {
            let online = match cloud.online {
                Some(true) => "online",
                Some(false) => "offline",
                None => "unknown",
            };
            let mqtt = match cloud.mqtt_connected {
                Some(true) => "connected",
                Some(false) => "disconnected",
                None => "unknown",
            };
            lines.push(Line::from(format!("Cloud {online} · MQTT {mqtt}")));
            if cloud.online == Some(false) && status.telemetry.is_none() {
                lines.push(Line::from(
                    "Check station power and its Wi-Fi connection; local status is unavailable.",
                ));
            } else if cloud.online == Some(false) {
                lines.push(Line::from(
                    "Cloud is offline; the displayed local telemetry is still usable.",
                ));
            }
            if let Some(code) = cloud.system_error_code {
                lines.push(Line::from(format!(
                    "Pecron system code {code} (message omitted)"
                )));
            }
        }
        if let Some(telemetry) = &status.telemetry {
            lines.extend([
                Line::from(format!(
                    "Battery {}% · Voltage {} · Temperature {}",
                    telemetry
                        .battery_percentage
                        .map_or_else(|| "?".into(), |v| v.to_string()),
                    telemetry
                        .voltage
                        .map_or_else(|| "?".into(), |v| format!("{v:.1} V")),
                    telemetry
                        .temperature
                        .map_or_else(|| "?".into(), |v| format!("{v:.1} °C")),
                )),
                Line::from(format!(
                    "Input {} W · Output {} W · Net battery {} W",
                    telemetry
                        .total_input_power
                        .map_or_else(|| "?".into(), |v| v.to_string()),
                    telemetry
                        .total_output_power
                        .map_or_else(|| "?".into(), |v| v.to_string()),
                    status
                        .net_battery_power_w
                        .map_or_else(|| "?".into(), |v| format!("{v:+.1}")),
                )),
                Line::from(format!(
                    "AC output {} · DC output {} · AC switch {} · DC switch {}",
                    telemetry
                        .ac_output_power
                        .map_or_else(|| "?".into(), |v| format!("{v} W")),
                    telemetry
                        .dc_output_power
                        .map_or_else(|| "?".into(), |v| format!("{v} W")),
                    switch_label(telemetry.ac_switch),
                    switch_label(telemetry.dc_switch),
                )),
                Line::from(format!(
                    "Remaining discharge {} · charge {}",
                    status.discharge_time_minutes.map_or_else(
                        || "?".into(),
                        |minutes| crate::monitor::format_duration_minutes(minutes.max(0) as u64),
                    ),
                    status.charge_time_minutes.map_or_else(
                        || "?".into(),
                        |minutes| crate::monitor::format_duration_minutes(minutes.max(0) as u64),
                    ),
                )),
            ]);
        }
        if let Some(capacity) = status.battery_capacity_wh {
            lines.push(Line::from(format!("Rated capacity {capacity:.0} Wh")));
        }
        if !status.charging_packs.is_empty() {
            lines.push(Line::from("External battery packs:"));
            for pack in &status.charging_packs {
                lines.push(Line::from(format!(
                    "  Pack {} · {}% · {} V · {}",
                    pack.index,
                    pack.battery_percentage
                        .map_or_else(|| "?".into(), |value| value.to_string()),
                    pack.voltage
                        .map_or_else(|| "?".into(), |value| format!("{value:.1}")),
                    pack.status.as_deref().unwrap_or("unknown")
                )));
            }
        }
        frame.render_widget(
            Paragraph::new(lines)
                .block(
                    Block::default()
                        .title(" Device details ")
                        .borders(Borders::ALL),
                )
                .wrap(Wrap { trim: true }),
            area,
        );
    }

    fn render_diagnostics(&self, frame: &mut ratatui::Frame<'_>, area: Rect) {
        let Some((snapshot, status)) = self.selected() else {
            self.render_empty_view(frame, area);
            return;
        };
        let mut lines = vec![
            Line::from(format!("{} · {}", status.device_name, status.device_key)),
            Line::from(format!(
                "Selected source: {} · data quality: {} · observation age: {}",
                source_label(status),
                quality_label(status.quality),
                self.age_seconds(snapshot, status)
                    .map(format_age)
                    .unwrap_or_else(|| "unknown".into())
            )),
            Line::from("Source attempts (error bodies are intentionally omitted):"),
        ];
        if let Some(cloud) = &status.cloud_availability {
            lines.push(Line::from(format!(
                "Cloud availability: {} · MQTT session: {}",
                cloud.online.map_or("unknown", |online| if online {
                    "online"
                } else {
                    "offline"
                }),
                cloud
                    .mqtt_connected
                    .map_or("unknown", |connected| if connected {
                        "connected"
                    } else {
                        "disconnected"
                    })
            )));
            if let Some(code) = cloud.system_error_code {
                lines.push(Line::from(format!("Sanitized Pecron system code: {code}")));
            }
        }
        let cloud_guidance = self.cloud_guidance_lines();
        if !cloud_guidance.is_empty() {
            lines.push(Line::from("Sanitized Pecron cloud guidance:"));
            lines.extend(cloud_guidance.into_iter().map(Line::from));
        }
        if status.source_outcomes.is_empty() {
            lines.push(Line::from("  No source attempts have completed."));
        }
        for outcome in &status.source_outcomes {
            let label = format!("{:?}", outcome.source).to_ascii_uppercase();
            lines.push(Line::from(format!(
                "  {label:<10} attempted={} data={} attempts={} timeout={} failed={}",
                outcome.attempted,
                outcome.returned_data,
                outcome.attempts,
                outcome.timed_out,
                outcome.failed
            )));
        }
        frame.render_widget(
            Paragraph::new(lines)
                .block(
                    Block::default()
                        .title(" Connection diagnostics ")
                        .borders(Borders::ALL),
                )
                .scroll((self.diagnostics_scroll, 0))
                .wrap(Wrap { trim: true }),
            area,
        );
    }

    fn render_raw(&self, frame: &mut ratatui::Frame<'_>, area: Rect) {
        let Some((_, status)) = self.selected() else {
            self.render_empty_view(frame, area);
            return;
        };
        let raw = status
            .telemetry
            .as_ref()
            .map(|telemetry| serde_json::to_string_pretty(&telemetry.raw))
            .transpose()
            .unwrap_or_else(|_| Some("Raw telemetry could not be rendered".into()))
            .unwrap_or_else(|| "No raw telemetry received".into());
        frame.render_widget(
            Paragraph::new(raw)
                .block(
                    Block::default()
                        .title(" Raw telemetry ")
                        .borders(Borders::ALL),
                )
                .scroll((self.raw_scroll, 0))
                .wrap(Wrap { trim: false }),
            area,
        );
    }

    fn render_empty_view(&self, frame: &mut ratatui::Frame<'_>, area: Rect) {
        let mut lines = vec![Line::from("Waiting for the first status snapshot…")];
        let cloud_guidance = self.cloud_guidance_lines();
        if !cloud_guidance.is_empty() {
            lines.push(Line::from("Sanitized Pecron cloud guidance:"));
            lines.extend(cloud_guidance.into_iter().map(Line::from));
            lines.push(Line::from(
                "Press 3 for connection diagnostics; PageUp/PageDown scroll.",
            ));
        }
        frame.render_widget(
            Paragraph::new(lines)
                .alignment(Alignment::Left)
                .scroll((self.diagnostics_scroll, 0))
                .wrap(Wrap { trim: true })
                .block(Block::default().title(" Pecron ").borders(Borders::ALL)),
            area,
        );
    }

    fn render_footer(&self, frame: &mut ratatui::Frame<'_>, area: Rect) {
        let help = if self.status_message.is_empty() {
            String::new()
        } else {
            format!("  {}", self.status_message)
        };
        let line = if area.width < 72 {
            Line::from(vec![
                Span::styled("↑/↓", bold()),
                Span::raw(" device · "),
                Span::styled("1–4", bold()),
                Span::raw(" view · "),
                Span::styled("p", bold()),
                Span::raw(" pause · "),
                Span::styled("r", bold()),
                Span::raw(" poll · "),
                Span::styled("s", bold()),
                Span::raw(" setup · "),
                Span::styled("?", bold()),
                Span::raw(" help · "),
                Span::styled("q", bold()),
                Span::raw(" quit"),
                Span::styled(help, Style::default().fg(Color::Yellow)),
            ])
        } else {
            Line::from(vec![
                Span::styled(" ↑/↓ ", bold()),
                Span::raw("devices  "),
                Span::styled("1–4/Tab ", bold()),
                Span::raw("views  "),
                Span::styled("p ", bold()),
                Span::raw("pause  "),
                Span::styled("r ", bold()),
                Span::raw("poll now  "),
                Span::styled("s ", bold()),
                Span::raw("setup  "),
                Span::styled("? ", bold()),
                Span::raw("help  "),
                Span::styled("q ", bold()),
                Span::raw("quit"),
                Span::styled(help, Style::default().fg(Color::Yellow)),
            ])
        };
        frame.render_widget(
            Paragraph::new(line)
                .block(Block::default().borders(Borders::ALL))
                .wrap(Wrap { trim: true }),
            area,
        );
    }

    fn render_help(&self, frame: &mut ratatui::Frame<'_>, area: Rect) {
        let popup = if area.width < 72 {
            // Keep the full keyboard guide visible on short terminals too.
            centered_rect(90, 100, area)
        } else {
            centered_rect(70, 72, area)
        };
        let lines = if area.width < 72 {
            vec![
                Line::from(Span::styled("Keyboard guide", bold())),
                Line::from(""),
                Line::from("↑/↓ or j/k  Select device"),
                Line::from("1–4          Change view"),
                Line::from("Tab          Cycle views"),
                Line::from("p            Pause/resume polling"),
                Line::from("r            Poll now"),
                Line::from("s            Reconfigure setup"),
                Line::from("q or Esc     Exit dashboard"),
                Line::from("? or Esc     Close this guide"),
                Line::from("Read-only; use `pecron set` for controls."),
            ]
        } else {
            vec![
                Line::from(Span::styled("Keyboard guide", bold())),
                Line::from(""),
                Line::from("↑ / ↓ or j / k   Select a device"),
                Line::from("1                Live metrics dashboard"),
                Line::from("2                Full device details"),
                Line::from("3                Source and freshness diagnostics"),
                Line::from("4                Scrollable raw telemetry"),
                Line::from("PageUp/PageDown  Scroll diagnostics or raw telemetry"),
                Line::from("Tab              Cycle through dashboard views"),
                Line::from("p                Pause or resume monitor polling"),
                Line::from("r                Poll now and retry configured sources"),
                Line::from("s                Reconfigure the account and device list"),
                Line::from("q or Esc         Exit the dashboard"),
                Line::from(""),
                Line::from("This view is read-only. Use `pecron set` for explicit controls."),
                Line::from("Press ? or Esc to close this guide."),
            ]
        };
        frame.render_widget(Clear, popup);
        frame.render_widget(
            Paragraph::new(lines)
                .block(
                    Block::default()
                        .title(" Help ")
                        .borders(Borders::ALL)
                        .border_style(Style::default().fg(Color::Cyan)),
                )
                .wrap(Wrap { trim: true }),
            popup,
        );
    }

    fn status_label(&self, status: &DeviceStatus) -> (&'static str, Color) {
        match status.quality {
            MonitorQuality::Offline => ("OFFLINE", Color::Red),
            MonitorQuality::Stale => ("STALE", Color::Yellow),
            MonitorQuality::Partial => ("PARTIAL", Color::Yellow),
            MonitorQuality::Telemetry => {
                if status
                    .telemetry
                    .as_ref()
                    .and_then(|telemetry| telemetry.battery_percentage)
                    .is_some_and(|value| value <= i32::from(self.low_battery_threshold))
                {
                    ("LOW BAT", Color::Yellow)
                } else {
                    ("ONLINE", Color::Green)
                }
            }
        }
    }

    fn age_seconds(&self, snapshot: &MonitorSnapshot, status: &DeviceStatus) -> Option<u64> {
        let observed_age = status.observed_age_seconds?;
        let elapsed = self
            .now_unix_ms
            .saturating_sub(snapshot.collected_at_unix_ms)
            / 1000;
        Some(observed_age.saturating_add(elapsed))
    }
}

/// Run the interactive dashboard over a host-owned monitor stream.
pub(crate) async fn run_terminal(
    mut snapshots: mpsc::Receiver<MonitorSnapshot>,
    mut notices: mpsc::Receiver<String>,
    mut cloud_notices: mpsc::UnboundedReceiver<String>,
    controls: mpsc::Sender<MonitorControl>,
    refresh_interval: Duration,
    low_battery_threshold: u8,
) -> Result<TuiExit> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Err(PecronError::InvalidInput(
            "the live dashboard requires an interactive terminal".into(),
        ));
    }

    enable_raw_mode().map_err(terminal_error)?;
    let _restore = TerminalRestore;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, crossterm::cursor::Hide).map_err(terminal_error)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend).map_err(terminal_error)?;
    let mut events = EventStream::new();
    let mut state = TuiState::new(refresh_interval, low_battery_threshold);
    let mut clock_tick = tokio::time::interval(Duration::from_secs(1));
    let mut notices_open = true;
    let mut cloud_notices_open = true;
    let mut exit = TuiExit::Quit;

    loop {
        terminal
            .draw(|frame| state.render(frame))
            .map_err(terminal_error)?;
        tokio::select! {
            snapshot = snapshots.recv() => match snapshot {
                Some(snapshot) => state.update_snapshot(snapshot),
                None => break,
            },
            notice = notices.recv(), if notices_open => match notice {
                Some(notice) => state.set_alert_notice(notice),
                None => notices_open = false,
            },
            notice = cloud_notices.recv(), if cloud_notices_open => match notice {
                Some(notice) => state.set_cloud_notice(notice),
                None => cloud_notices_open = false,
            },
            event = events.next() => match event {
                Some(Ok(Event::Key(key))) if matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) => {
                    if key.code == KeyCode::Char('c')
                        && key.modifiers.contains(crossterm::event::KeyModifiers::CONTROL)
                    {
                        break;
                    }
                    match state.handle_key(key.code) {
                        TuiAction::Continue => {}
                        TuiAction::Exit => break,
                        TuiAction::Reconfigure => {
                            exit = TuiExit::Reconfigure;
                            break;
                        }
                        TuiAction::Control(command) => controls.send(command).await.map_err(|_| {
                            PecronError::Transport("monitor control channel closed".into())
                        })?,
                    }
                }
                Some(Ok(Event::Resize(_, _))) | Some(Ok(_)) => {}
                Some(Err(error)) => return Err(terminal_error(error)),
                None => break,
            },
            _ = clock_tick.tick() => state.set_clock_unix_ms(unix_time_ms()),
        }
    }
    terminal.show_cursor().map_err(terminal_error)?;
    Ok(exit)
}

struct TerminalRestore;

impl Drop for TerminalRestore {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen, crossterm::cursor::Show);
    }
}

fn terminal_error(error: impl std::fmt::Display) -> PecronError {
    PecronError::Transport(format!("terminal dashboard failed: {error}"))
}

fn bold() -> Style {
    Style::default().add_modifier(Modifier::BOLD)
}

fn source_label(status: &DeviceStatus) -> &'static str {
    status.source.map_or("UNKNOWN", |source| match source {
        crate::TransportKind::Ble => "BLE",
        crate::TransportKind::Wifi => "Wi-Fi",
        crate::TransportKind::CloudMqtt => "Cloud MQTT",
        crate::TransportKind::CloudRest => "Cloud REST",
    })
}

fn quality_label(quality: MonitorQuality) -> &'static str {
    match quality {
        MonitorQuality::Telemetry => "TELEMETRY",
        MonitorQuality::Partial => "PARTIAL",
        MonitorQuality::Stale => "STALE",
        MonitorQuality::Offline => "OFFLINE",
    }
}

fn switch_label(value: Option<bool>) -> &'static str {
    match value {
        Some(true) => "ON",
        Some(false) => "OFF",
        None => "UNKNOWN",
    }
}

fn format_age(seconds: u64) -> String {
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3600 {
        format!("{}m {:02}s", seconds / 60, seconds % 60)
    } else {
        format!("{}h {:02}m", seconds / 3600, (seconds % 3600) / 60)
    }
}

fn centered_rect(width_percent: u16, height_percent: u16, area: Rect) -> Rect {
    let vertical = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage((100 - height_percent) / 2),
            Constraint::Percentage(height_percent),
            Constraint::Percentage((100 - height_percent) / 2),
        ])
        .split(area);
    Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage((100 - width_percent) / 2),
            Constraint::Percentage(width_percent),
            Constraint::Percentage((100 - width_percent) / 2),
        ])
        .split(vertical[1])[1]
}

fn unix_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64
}

pub(crate) struct SetupCredentials {
    pub(crate) email: String,
    pub(crate) password: SecretString,
    pub(crate) region: Region,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SetupField {
    Email,
    Password,
    Region,
}

struct SetupCredentialsState {
    email: String,
    password: String,
    region: Region,
    region_editable: bool,
    focus: SetupField,
    message: String,
}

impl Drop for SetupCredentialsState {
    fn drop(&mut self) {
        self.password.zeroize();
    }
}

impl SetupCredentialsState {
    fn new(
        email: String,
        password: Option<SecretString>,
        region: Region,
        region_editable: bool,
    ) -> Self {
        Self {
            email,
            password: password
                .map_or_else(String::new, |password| password.expose_secret().to_owned()),
            region,
            region_editable,
            focus: SetupField::Email,
            message: if region_editable {
                "Tab changes field · ←/→ changes region · Enter continues · Esc cancels".into()
            } else {
                "Region is fixed by --region · Tab changes field · Enter continues · Esc cancels"
                    .into()
            },
        }
    }

    fn handle_key(&mut self, key: KeyCode) -> SetupCredentialsAction {
        match key {
            KeyCode::Esc => SetupCredentialsAction::Cancel,
            KeyCode::Tab | KeyCode::Down => {
                self.focus = match self.focus {
                    SetupField::Email => SetupField::Password,
                    SetupField::Password => SetupField::Region,
                    SetupField::Region => SetupField::Email,
                };
                SetupCredentialsAction::Continue
            }
            KeyCode::BackTab | KeyCode::Up => {
                self.focus = match self.focus {
                    SetupField::Email => SetupField::Region,
                    SetupField::Password => SetupField::Email,
                    SetupField::Region => SetupField::Password,
                };
                SetupCredentialsAction::Continue
            }
            KeyCode::Left if self.focus == SetupField::Region && self.region_editable => {
                self.region = match self.region {
                    Region::US => Region::CN,
                    Region::EU => Region::US,
                    Region::CN => Region::EU,
                };
                SetupCredentialsAction::Continue
            }
            KeyCode::Right | KeyCode::Char(' ')
                if self.focus == SetupField::Region && self.region_editable =>
            {
                self.region = match self.region {
                    Region::US => Region::EU,
                    Region::EU => Region::CN,
                    Region::CN => Region::US,
                };
                SetupCredentialsAction::Continue
            }
            KeyCode::Backspace => {
                match self.focus {
                    SetupField::Email => {
                        self.email.pop();
                    }
                    SetupField::Password => {
                        self.password.pop();
                    }
                    SetupField::Region => {}
                }
                SetupCredentialsAction::Continue
            }
            KeyCode::Char(value) => {
                match self.focus {
                    SetupField::Email => self.email.push(value),
                    SetupField::Password => self.password.push(value),
                    SetupField::Region => {}
                }
                SetupCredentialsAction::Continue
            }
            KeyCode::Enter => {
                if self.email.trim().is_empty() || self.password.is_empty() {
                    self.message = "Enter both an email and password to continue".into();
                    SetupCredentialsAction::Continue
                } else {
                    SetupCredentialsAction::Submit
                }
            }
            _ => SetupCredentialsAction::Continue,
        }
    }

    fn take_credentials(&mut self) -> SetupCredentials {
        SetupCredentials {
            email: self.email.trim().to_owned(),
            password: SecretString::new(std::mem::take(&mut self.password)),
            region: self.region,
        }
    }

    fn render(&self, frame: &mut ratatui::Frame<'_>) {
        let area = frame.area();
        let popup = centered_rect(80, 72, area);
        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .margin(1)
            .constraints([
                Constraint::Length(3),
                Constraint::Length(3),
                Constraint::Length(3),
                Constraint::Length(3),
                Constraint::Min(2),
            ])
            .split(popup);
        frame.render_widget(Clear, popup);
        frame.render_widget(
            Paragraph::new("Connect your Pecron account to load its bound devices.")
                .block(
                    Block::default()
                        .title(" Setup · Account ")
                        .borders(Borders::ALL),
                )
                .alignment(Alignment::Center),
            chunks[0],
        );
        frame.render_widget(
            Paragraph::new(self.email.as_str()).block(
                Block::default()
                    .title(" Email ")
                    .borders(Borders::ALL)
                    .border_style(field_style(self.focus == SetupField::Email)),
            ),
            chunks[1],
        );
        let masked = "•".repeat(self.password.chars().count());
        frame.render_widget(
            Paragraph::new(masked).block(
                Block::default()
                    .title(" Password ")
                    .borders(Borders::ALL)
                    .border_style(field_style(self.focus == SetupField::Password)),
            ),
            chunks[2],
        );
        let region_title = if self.region_editable {
            " Region (←/→) "
        } else {
            " Region (fixed) "
        };
        frame.render_widget(
            Paragraph::new(region_name(self.region)).block(
                Block::default()
                    .title(region_title)
                    .borders(Borders::ALL)
                    .border_style(field_style(self.focus == SetupField::Region)),
            ),
            chunks[3],
        );
        frame.render_widget(
            Paragraph::new(self.message.as_str())
                .alignment(Alignment::Center)
                .wrap(Wrap { trim: true }),
            chunks[4],
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SetupCredentialsAction {
    Continue,
    Submit,
    Cancel,
}

/// Collect cloud credentials inside the terminal UI. Password input is masked
/// and moved into a redacted, zeroizing secret wrapper on submission.
pub(crate) async fn run_setup_credentials(
    email: String,
    password: Option<SecretString>,
    region: Region,
    region_editable: bool,
) -> Result<Option<SetupCredentials>> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Err(PecronError::InvalidInput(
            "the setup wizard requires an interactive terminal".into(),
        ));
    }
    enable_raw_mode().map_err(terminal_error)?;
    let _restore = TerminalRestore;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, crossterm::cursor::Hide).map_err(terminal_error)?;
    let mut terminal = Terminal::new(CrosstermBackend::new(stdout)).map_err(terminal_error)?;
    let mut events = EventStream::new();
    let mut state = SetupCredentialsState::new(email, password, region, region_editable);
    let result = loop {
        terminal
            .draw(|frame| state.render(frame))
            .map_err(terminal_error)?;
        match events.next().await {
            Some(Ok(Event::Key(key)))
                if matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) =>
            {
                match state.handle_key(key.code) {
                    SetupCredentialsAction::Continue => {}
                    SetupCredentialsAction::Cancel => break None,
                    SetupCredentialsAction::Submit => break Some(state.take_credentials()),
                }
            }
            Some(Ok(Event::Resize(_, _))) | Some(Ok(_)) => {}
            Some(Err(error)) => return Err(terminal_error(error)),
            None => break None,
        }
    };
    terminal.show_cursor().map_err(terminal_error)?;
    Ok(result)
}

struct SetupDeviceSelectionState {
    devices: Vec<Device>,
    selected: Vec<bool>,
    focus: usize,
    manual: bool,
    message: String,
}

impl SetupDeviceSelectionState {
    fn new(devices: Vec<Device>) -> Self {
        let selected = vec![true; devices.len()];
        Self {
            devices,
            selected,
            focus: 0,
            manual: false,
            message:
                "All bound devices are selected. Space toggles; a selects all; n selects none."
                    .into(),
        }
    }

    fn handle_key(&mut self, key: KeyCode) -> SetupDeviceAction {
        match key {
            KeyCode::Esc | KeyCode::Char('q') => SetupDeviceAction::Cancel,
            KeyCode::Up | KeyCode::Char('k') => {
                self.focus = self.focus.saturating_sub(1);
                SetupDeviceAction::Continue
            }
            KeyCode::Down | KeyCode::Char('j') => {
                self.focus = (self.focus + 1).min(self.devices.len().saturating_sub(1));
                SetupDeviceAction::Continue
            }
            KeyCode::Char(' ') if !self.devices.is_empty() => {
                self.selected[self.focus] = !self.selected[self.focus];
                SetupDeviceAction::Continue
            }
            KeyCode::Char('a') => {
                self.selected.fill(true);
                SetupDeviceAction::Continue
            }
            KeyCode::Char('n') => {
                self.selected.fill(false);
                SetupDeviceAction::Continue
            }
            KeyCode::Char('m') => {
                self.manual = !self.manual;
                SetupDeviceAction::Continue
            }
            KeyCode::Enter => {
                let mut seen_device_keys = HashSet::new();
                let selected_devices = self
                    .devices
                    .iter()
                    .zip(&self.selected)
                    .filter(|(_, selected)| **selected)
                    .collect::<Vec<_>>();
                if selected_devices.iter().any(|(device, _)| {
                    !seen_device_keys.insert(device.device_key.to_ascii_lowercase())
                }) {
                    self.message = "Only one account row per device key can be configured; deselect duplicate rows.".into();
                    return SetupDeviceAction::Continue;
                }
                let keys = selected_devices
                    .into_iter()
                    .map(|(device, _)| crate::config::device_selection_id(device))
                    .collect::<Vec<_>>();
                if keys.is_empty() && !self.manual {
                    self.message =
                        "Select at least one bound device or press m to enter a key".into();
                    SetupDeviceAction::Continue
                } else {
                    SetupDeviceAction::Submit(keys, self.manual)
                }
            }
            _ => SetupDeviceAction::Continue,
        }
    }

    fn render(&self, frame: &mut ratatui::Frame<'_>) {
        let area = frame.area();
        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Min(5), Constraint::Length(3)])
            .split(area);
        let items = self
            .devices
            .iter()
            .zip(&self.selected)
            .map(|(device, selected)| {
                let mark = if *selected { "[x]" } else { "[ ]" };
                ListItem::new(format!(
                    "{mark} {} — {} (dk: {}, pk: {})",
                    device.device_name, device.product_name, device.device_key, device.product_key
                ))
            })
            .collect::<Vec<_>>();
        let mut state = ListState::default();
        state.select(Some(self.focus));
        frame.render_stateful_widget(
            List::new(items)
                .block(
                    Block::default()
                        .title(" Setup · Devices ")
                        .borders(Borders::ALL),
                )
                .highlight_style(
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                )
                .highlight_symbol("▶ "),
            chunks[0],
            &mut state,
        );
        frame.render_widget(
            Paragraph::new(format!(
                "{} · {} selected · m adds a key [{}]",
                self.message,
                self.selected.iter().filter(|v| **v).count(),
                if self.manual { "yes" } else { "no" }
            ))
            .block(Block::default().borders(Borders::ALL))
            .wrap(Wrap { trim: true }),
            chunks[1],
        );
    }
}

enum SetupDeviceAction {
    Continue,
    Submit(Vec<String>, bool),
    Cancel,
}

/// Select account-bound devices inside the TUI. The initial selection includes
/// every device; callers may still let the operator deselect a subset.
pub(crate) async fn run_setup_device_selection(
    devices: Vec<Device>,
) -> Result<Option<(Vec<String>, bool)>> {
    if devices.is_empty() {
        return Ok(Some((Vec::new(), true)));
    }
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Err(PecronError::InvalidInput(
            "the setup wizard requires an interactive terminal".into(),
        ));
    }
    enable_raw_mode().map_err(terminal_error)?;
    let _restore = TerminalRestore;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, crossterm::cursor::Hide).map_err(terminal_error)?;
    let mut terminal = Terminal::new(CrosstermBackend::new(stdout)).map_err(terminal_error)?;
    let mut events = EventStream::new();
    let mut state = SetupDeviceSelectionState::new(devices);
    let result = loop {
        terminal
            .draw(|frame| state.render(frame))
            .map_err(terminal_error)?;
        match events.next().await {
            Some(Ok(Event::Key(key)))
                if matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) =>
            {
                match state.handle_key(key.code) {
                    SetupDeviceAction::Continue => {}
                    SetupDeviceAction::Cancel => break None,
                    SetupDeviceAction::Submit(keys, manual) => break Some((keys, manual)),
                }
            }
            Some(Ok(Event::Resize(_, _))) | Some(Ok(_)) => {}
            Some(Err(error)) => return Err(terminal_error(error)),
            None => break None,
        }
    };
    terminal.show_cursor().map_err(terminal_error)?;
    Ok(result)
}

pub(crate) async fn run_setup_product_choice(
    title: &str,
    choices: &[String],
) -> Result<Option<usize>> {
    if choices.is_empty() {
        return Ok(None);
    }
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Err(PecronError::InvalidInput(
            "the setup wizard requires an interactive terminal".into(),
        ));
    }
    enable_raw_mode().map_err(terminal_error)?;
    let _restore = TerminalRestore;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, crossterm::cursor::Hide).map_err(terminal_error)?;
    let mut terminal = Terminal::new(CrosstermBackend::new(stdout)).map_err(terminal_error)?;
    let mut events = EventStream::new();
    let mut focus = 0_usize;
    let result = loop {
        terminal
            .draw(|frame| {
                let area = centered_rect(90, 80, frame.area());
                let chunks = Layout::default()
                    .direction(Direction::Vertical)
                    .constraints([Constraint::Min(3), Constraint::Length(2)])
                    .split(area);
                frame.render_widget(Clear, area);
                let entries = choices.iter().map(|choice| ListItem::new(choice.as_str()));
                let mut state = ListState::default().with_selected(Some(focus));
                frame.render_stateful_widget(
                    List::new(entries)
                        .block(Block::default().title(title).borders(Borders::ALL))
                        .highlight_symbol("▶ ")
                        .highlight_style(
                            Style::default()
                                .fg(Color::Cyan)
                                .add_modifier(Modifier::BOLD),
                        ),
                    chunks[0],
                    &mut state,
                );
                frame.render_widget(
                    Paragraph::new("↑/↓: choose · Enter: confirm · Esc: cancel")
                        .alignment(Alignment::Center),
                    chunks[1],
                );
            })
            .map_err(terminal_error)?;
        match events.next().await {
            Some(Ok(Event::Key(key)))
                if matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) =>
            {
                match key.code {
                    KeyCode::Esc => break None,
                    KeyCode::Enter => break Some(focus),
                    KeyCode::Up => focus = focus.saturating_sub(1),
                    KeyCode::Down => focus = (focus + 1).min(choices.len() - 1),
                    KeyCode::PageUp => focus = focus.saturating_sub(10),
                    KeyCode::PageDown => focus = (focus + 10).min(choices.len() - 1),
                    _ => {}
                }
            }
            Some(Ok(_)) => {}
            Some(Err(error)) => return Err(terminal_error(error)),
            None => break None,
        }
    };
    terminal.show_cursor().map_err(terminal_error)?;
    Ok(result)
}

struct SetupPollIntervalState {
    value: String,
    minimum: u64,
    maximum: u64,
    message: String,
}

impl SetupPollIntervalState {
    fn new(current: u64, minimum: u64, maximum: u64) -> Self {
        Self {
            value: current.to_string(),
            minimum,
            maximum,
            message: format!("Enter {minimum}–{maximum} seconds · Enter saves · Esc cancels"),
        }
    }

    fn handle_key(&mut self, key: KeyCode) -> SetupPollIntervalAction {
        match key {
            KeyCode::Esc => SetupPollIntervalAction::Cancel,
            KeyCode::Backspace => {
                self.value.pop();
                SetupPollIntervalAction::Continue
            }
            KeyCode::Char(value) if value.is_ascii_digit() && self.value.len() < 5 => {
                self.value.push(value);
                SetupPollIntervalAction::Continue
            }
            KeyCode::Enter => match self.value.parse::<u64>() {
                Ok(value) if (self.minimum..=self.maximum).contains(&value) => {
                    SetupPollIntervalAction::Submit(value)
                }
                _ => {
                    self.message = format!(
                        "Choose a whole number from {} to {} seconds",
                        self.minimum, self.maximum
                    );
                    SetupPollIntervalAction::Continue
                }
            },
            _ => SetupPollIntervalAction::Continue,
        }
    }

    fn render(&self, frame: &mut ratatui::Frame<'_>) {
        let popup = centered_rect(72, 45, frame.area());
        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .margin(1)
            .constraints([
                Constraint::Length(3),
                Constraint::Length(3),
                Constraint::Min(2),
            ])
            .split(popup);
        frame.render_widget(Clear, popup);
        frame.render_widget(
            Paragraph::new("How often should Pecron telemetry be collected?")
                .block(
                    Block::default()
                        .title(" Setup · Poll interval ")
                        .borders(Borders::ALL),
                )
                .alignment(Alignment::Center),
            chunks[0],
        );
        frame.render_widget(
            Paragraph::new(self.value.as_str())
                .block(Block::default().title(" Seconds ").borders(Borders::ALL)),
            chunks[1],
        );
        frame.render_widget(
            Paragraph::new(self.message.as_str())
                .alignment(Alignment::Center)
                .wrap(Wrap { trim: true }),
            chunks[2],
        );
    }
}

enum SetupPollIntervalAction {
    Continue,
    Submit(u64),
    Cancel,
}

/// Collect and validate the cadence that setup will persist. Runtime refresh
/// overrides are intentionally not passed here, so setup cannot save one by
/// accident.
pub(crate) async fn run_setup_poll_interval(
    current: u64,
    minimum: u64,
    maximum: u64,
) -> Result<Option<u64>> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Err(PecronError::InvalidInput(
            "the setup wizard requires an interactive terminal".into(),
        ));
    }
    enable_raw_mode().map_err(terminal_error)?;
    let _restore = TerminalRestore;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, crossterm::cursor::Hide).map_err(terminal_error)?;
    let mut terminal = Terminal::new(CrosstermBackend::new(stdout)).map_err(terminal_error)?;
    let mut events = EventStream::new();
    let mut state = SetupPollIntervalState::new(current, minimum, maximum);
    let result = loop {
        terminal
            .draw(|frame| state.render(frame))
            .map_err(terminal_error)?;
        match events.next().await {
            Some(Ok(Event::Key(key)))
                if matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) =>
            {
                match state.handle_key(key.code) {
                    SetupPollIntervalAction::Continue => {}
                    SetupPollIntervalAction::Cancel => break None,
                    SetupPollIntervalAction::Submit(value) => break Some(value),
                }
            }
            Some(Ok(Event::Resize(_, _))) | Some(Ok(_)) => {}
            Some(Err(error)) => return Err(terminal_error(error)),
            None => break None,
        }
    };
    terminal.show_cursor().map_err(terminal_error)?;
    Ok(result)
}

pub(crate) async fn show_setup_message(
    title: &str,
    message: &str,
    retry_label: &str,
) -> Result<bool> {
    Ok(run_setup_message(title, message, retry_label, None)
        .await?
        .is_some())
}

pub(crate) async fn choose_setup_discovery(transport: &str) -> Result<Option<bool>> {
    run_setup_message(
        &format!("{transport} discovery"),
        "Search for nearby Pecron devices?",
        "skip scan",
        Some("scan"),
    )
    .await
}

enum SetupEntryAction<T> {
    Continue,
    Cancel,
    Submit(T),
}

#[derive(Default)]
struct SetupEntry {
    value: zeroize::Zeroizing<String>,
    error: Option<&'static str>,
}

impl SetupEntry {
    fn handle_key<T>(
        &mut self,
        key: KeyCode,
        parse: impl FnOnce(&str) -> std::result::Result<T, &'static str>,
    ) -> SetupEntryAction<T> {
        match key {
            KeyCode::Esc => return SetupEntryAction::Cancel,
            KeyCode::Enter => match parse(&self.value) {
                Ok(value) => return SetupEntryAction::Submit(value),
                Err(error) => self.error = Some(error),
            },
            KeyCode::Backspace => {
                self.value.pop();
                self.error = None;
            }
            KeyCode::Char(value) if !value.is_control() && self.value.len() < 4096 => {
                self.value.push(value);
                self.error = None;
            }
            _ => {}
        }
        SetupEntryAction::Continue
    }

    fn display(&self, masked: bool) -> Cow<'_, str> {
        if masked {
            Cow::Owned("•".repeat(self.value.chars().count()))
        } else {
            Cow::Borrowed(self.value.as_str())
        }
    }
}

pub(crate) async fn run_setup_lan_address(name: &str) -> Result<Option<Option<IpAddr>>> {
    run_setup_entry(
        &format!("LAN address for {name}"),
        "Enter: save address or skip if empty · Esc: cancel",
        false,
        parse_setup_lan_address,
    )
    .await
}

fn parse_setup_lan_address(text: &str) -> std::result::Result<Option<IpAddr>, &'static str> {
    if text.trim().is_empty() {
        Ok(None)
    } else {
        text.trim()
            .parse()
            .map(Some)
            .map_err(|_| "Enter a valid IPv4 or IPv6 address")
    }
}

pub(crate) async fn run_setup_text_field(
    label: &str,
    masked: bool,
) -> Result<Option<SecretString>> {
    run_setup_entry(label, "Enter: continue · Esc: cancel", masked, |value| {
        Ok(SecretString::new(value))
    })
    .await
}

pub(crate) async fn choose_setup_integration(label: &str, message: &str) -> Result<Option<bool>> {
    run_setup_message(label, message, "skip", Some("configure")).await
}

async fn run_setup_entry<T>(
    title: &str,
    help: &str,
    masked: bool,
    validate: impl Fn(&str) -> std::result::Result<T, &'static str>,
) -> Result<Option<T>> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Err(PecronError::InvalidInput(
            "the setup wizard requires an interactive terminal".into(),
        ));
    }
    enable_raw_mode().map_err(terminal_error)?;
    let _restore = TerminalRestore;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, crossterm::cursor::Hide).map_err(terminal_error)?;
    let mut terminal = Terminal::new(CrosstermBackend::new(stdout)).map_err(terminal_error)?;
    let mut events = EventStream::new();
    let mut state = SetupEntry::default();
    let result = loop {
        terminal
            .draw(|frame| {
                let area = centered_rect(78, 48, frame.area());
                frame.render_widget(Clear, area);
                frame.render_widget(
                    Paragraph::new(vec![
                        Line::from(title),
                        Line::from(""),
                        Line::from(state.display(masked)),
                        Line::from(""),
                        Line::from(state.error.unwrap_or(help)),
                    ])
                    .alignment(Alignment::Center)
                    .wrap(Wrap { trim: true })
                    .block(Block::default().borders(Borders::ALL)),
                    area,
                );
            })
            .map_err(terminal_error)?;
        match events.next().await {
            Some(Ok(Event::Key(key)))
                if matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) =>
            {
                match state.handle_key(key.code, &validate) {
                    SetupEntryAction::Continue => {}
                    SetupEntryAction::Submit(value) => break Some(value),
                    SetupEntryAction::Cancel => break None,
                }
            }
            Some(Ok(_)) => {}
            Some(Err(error)) => return Err(terminal_error(error)),
            None => break None,
        }
    };
    terminal.show_cursor().map_err(terminal_error)?;
    Ok(result)
}

pub(crate) async fn choose_setup_key_regeneration(cloud_available: bool) -> Result<Option<bool>> {
    let enter_label = if cloud_available {
        "continue with cloud access"
    } else {
        "skip regeneration"
    };
    run_setup_message(
        "Local access keys unavailable",
        "Regeneration may invalidate keys cached by other local clients.",
        enter_label,
        Some("regenerate"),
    )
    .await
}

async fn run_setup_message(
    title: &str,
    message: &str,
    enter_label: &str,
    alternate_label: Option<&str>,
) -> Result<Option<bool>> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Err(PecronError::InvalidInput(
            "the setup wizard requires an interactive terminal".into(),
        ));
    }
    enable_raw_mode().map_err(terminal_error)?;
    let _restore = TerminalRestore;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, crossterm::cursor::Hide).map_err(terminal_error)?;
    let mut terminal = Terminal::new(CrosstermBackend::new(stdout)).map_err(terminal_error)?;
    let mut events = EventStream::new();
    let help = if let Some(label) = alternate_label {
        format!("Enter: {enter_label} · Y: {label} · Esc: cancel")
    } else {
        format!("Enter: {enter_label} · Esc: cancel")
    };
    loop {
        terminal
            .draw(|frame| {
                let area = centered_rect(78, 48, frame.area());
                frame.render_widget(Clear, area);
                frame.render_widget(
                    Paragraph::new(vec![
                        Line::from(Span::styled(title, bold())),
                        Line::from(""),
                        Line::from(message),
                        Line::from(""),
                        Line::from(help.as_str()),
                    ])
                    .alignment(Alignment::Center)
                    .wrap(Wrap { trim: true })
                    .block(Block::default().borders(Borders::ALL)),
                    area,
                );
            })
            .map_err(terminal_error)?;
        match events.next().await {
            Some(Ok(Event::Key(key)))
                if matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) =>
            {
                if key.code == KeyCode::Enter {
                    terminal.show_cursor().map_err(terminal_error)?;
                    return Ok(Some(false));
                }
                if alternate_label.is_some() && matches!(key.code, KeyCode::Char('y' | 'Y')) {
                    terminal.show_cursor().map_err(terminal_error)?;
                    return Ok(Some(true));
                }
                if matches!(key.code, KeyCode::Esc | KeyCode::Char('q')) {
                    terminal.show_cursor().map_err(terminal_error)?;
                    return Ok(None);
                }
            }
            Some(Ok(Event::Resize(_, _))) | Some(Ok(_)) => {}
            Some(Err(error)) => return Err(terminal_error(error)),
            None => return Ok(None),
        }
    }
}

pub(crate) async fn with_setup_progress<T, E>(
    message: &str,
    operation: impl Future<Output = std::result::Result<T, E>>,
) -> std::result::Result<T, E>
where
    E: From<PecronError>,
{
    let (mut terminal, _restore) = setup_progress_screen(message, "Please wait…")?;
    let result = operation.await;
    terminal.show_cursor().map_err(terminal_error)?;
    result
}

pub(crate) async fn with_cancellable_setup_progress<T>(
    message: &str,
    operation: impl Future<Output = Result<T>>,
) -> Result<Option<T>> {
    let (mut terminal, _restore) = setup_progress_screen(message, "Esc: cancel verification")?;
    let result = wait_setup_verification(EventStream::new(), operation).await;
    terminal.show_cursor().map_err(terminal_error)?;
    result
}

async fn wait_setup_verification<T>(
    mut events: impl futures_util::Stream<Item = io::Result<Event>> + Unpin,
    operation: impl Future<Output = Result<T>>,
) -> Result<Option<T>> {
    tokio::pin!(operation);
    loop {
        tokio::select! {
            biased;
            event = events.next() => match event {
                Some(Ok(Event::Key(key))) if (key.code == KeyCode::Esc
                    || (matches!(key.code, KeyCode::Char('c' | 'C'))
                        && key.modifiers.contains(KeyModifiers::CONTROL)))
                    && key.kind == KeyEventKind::Press => return Ok(None),
                Some(Ok(_)) => {}
                Some(Err(error)) => return Err(terminal_error(error)),
                None => return Ok(None),
            },
            result = &mut operation => return result.map(Some),
        }
    }
}

type SetupProgressTerminal = Terminal<CrosstermBackend<io::Stdout>>;

fn setup_progress_screen(
    message: &str,
    hint: &str,
) -> Result<(SetupProgressTerminal, TerminalRestore)> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Err(PecronError::InvalidInput(
            "the setup wizard requires an interactive terminal".into(),
        ));
    }
    enable_raw_mode().map_err(terminal_error)?;
    let restore = TerminalRestore;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, crossterm::cursor::Hide).map_err(terminal_error)?;
    let mut terminal = Terminal::new(CrosstermBackend::new(stdout)).map_err(terminal_error)?;
    terminal
        .draw(|frame| {
            let area = centered_rect(78, 42, frame.area());
            frame.render_widget(Clear, area);
            frame.render_widget(
                Paragraph::new(vec![
                    Line::from(Span::styled("Pecron setup", bold())),
                    Line::from(""),
                    Line::from(message),
                    Line::from(""),
                    Line::from(hint),
                ])
                .alignment(Alignment::Center)
                .block(Block::default().borders(Borders::ALL)),
                area,
            );
        })
        .map_err(terminal_error)?;
    Ok((terminal, restore))
}

fn field_style(focused: bool) -> Style {
    if focused {
        Style::default()
            .fg(Color::Cyan)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default()
    }
}

fn region_name(region: Region) -> &'static str {
    match region {
        Region::US => "North America (US)",
        Region::EU => "Europe (EU)",
        Region::CN => "China (CN)",
    }
}

#[cfg(test)]
mod tests {
    use ratatui::{Terminal, backend::TestBackend};
    use serde_json::{Map, json};

    use super::*;
    use crate::{DeviceTelemetry, SourceOutcome, TransportKind};

    fn sample_snapshot() -> MonitorSnapshot {
        MonitorSnapshot {
            collected_at_unix_ms: 1_700_000_000_000,
            arrival_id_cutoff: None,
            devices: vec![DeviceStatus {
                device_key: "E1500-SYNTH".into(),
                device_name: "Cabin battery".into(),
                product_name: "E1500".into(),
                model: "E1500LFP".into(),
                source: Some(TransportKind::Wifi),
                cloud_availability: None,
                quality: MonitorQuality::Telemetry,
                observed_age_seconds: Some(3),
                telemetry: Some(DeviceTelemetry {
                    battery_percentage: Some(18),
                    voltage: Some(51.2),
                    temperature: Some(24.5),
                    total_input_power: Some(120),
                    total_output_power: Some(340),
                    ac_output_power: Some(300),
                    dc_output_power: Some(40),
                    ac_switch: Some(true),
                    dc_switch: Some(false),
                    raw: Map::from_iter([("battery_soc".into(), json!(18))]),
                    ..DeviceTelemetry::default()
                }),
                fresh_observations: None,
                mqtt_resync: None,
                mqtt_ingress_resync: None,
                mqtt_gap_generation: None,
                source_outcomes: vec![SourceOutcome {
                    source: TransportKind::Wifi,
                    attempted: true,
                    returned_data: true,
                    timed_out: false,
                    failed: false,
                    attempts: 1,
                }],
                battery_capacity_wh: Some(1536.0),
                net_battery_power_w: Some(-220.0),
                discharge_time_minutes: Some(90),
                discharge_time_unreliable_from_local: false,
                charge_time_minutes: None,
                estimated_empty_minutes: Some(75),
                estimated_full_minutes: None,
                charging_packs: vec![],
            }],
        }
    }

    fn buffer_lines(terminal: &Terminal<TestBackend>) -> Vec<String> {
        let buffer = terminal.backend().buffer();
        (0..buffer.area.height)
            .map(|y| {
                (0..buffer.area.width)
                    .map(|x| {
                        buffer
                            .cell((x, y))
                            .expect("coordinates are inside the test buffer")
                            .symbol()
                    })
                    .collect::<String>()
            })
            .collect()
    }

    #[test]
    fn dashboard_render_is_deterministic_and_labels_low_battery_without_color() {
        let mut state = TuiState::new(Duration::from_secs(70), 20);
        state.set_clock_unix_ms(1_700_000_005_000);
        state.update_snapshot(sample_snapshot());
        let mut terminal = Terminal::new(TestBackend::new(104, 28)).unwrap();
        terminal.draw(|frame| state.render(frame)).unwrap();
        let first = buffer_lines(&terminal);
        terminal.draw(|frame| state.render(frame)).unwrap();
        assert_eq!(first, buffer_lines(&terminal));
        let rendered = first.join("\n");
        for expected in ["Cabin battery", "LOW BAT", "18%", "NET POWER", "8s ago"] {
            assert!(
                rendered.contains(expected),
                "missing {expected:?}: {rendered}"
            );
        }
    }

    #[test]
    fn setup_credentials_render_masks_password_and_region_selection_moves() {
        let mut state = SetupCredentialsState::new(
            "synthetic@example.invalid".into(),
            Some(SecretString::new("private-password")),
            Region::US,
            true,
        );
        state.focus = SetupField::Password;
        let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
        terminal.draw(|frame| state.render(frame)).unwrap();
        let rendered = buffer_lines(&terminal).join("\n");
        assert!(!rendered.contains("private-password"));
        assert!(rendered.contains("••••••••••••••••"));
        state.focus = SetupField::Region;
        assert_eq!(
            state.handle_key(KeyCode::Right),
            SetupCredentialsAction::Continue
        );
        assert_eq!(state.region, Region::EU);
        assert_eq!(
            state.handle_key(KeyCode::Left),
            SetupCredentialsAction::Continue
        );
        assert_eq!(state.region, Region::US);
        let mut locked =
            SetupCredentialsState::new("synthetic@example.invalid".into(), None, Region::EU, false);
        locked.focus = SetupField::Region;
        assert_eq!(
            locked.handle_key(KeyCode::Right),
            SetupCredentialsAction::Continue
        );
        assert_eq!(locked.region, Region::EU);
        assert_eq!(
            locked.handle_key(KeyCode::Enter),
            SetupCredentialsAction::Continue
        );
        assert!(locked.message.contains("email and password"));
        assert_eq!(
            locked.handle_key(KeyCode::Esc),
            SetupCredentialsAction::Cancel
        );
    }

    #[test]
    fn manual_device_option_can_be_toggled_without_selecting_an_account_row() {
        let mut state = SetupDeviceSelectionState::new(vec![Device {
            product_key: "PK".into(),
            device_key: "DK".into(),
            ..Device::default()
        }]);
        assert!(matches!(
            state.handle_key(KeyCode::Char('n')),
            SetupDeviceAction::Continue
        ));
        assert!(matches!(
            state.handle_key(KeyCode::Enter),
            SetupDeviceAction::Continue
        ));
        assert!(matches!(
            state.handle_key(KeyCode::Char('m')),
            SetupDeviceAction::Continue
        ));
        assert!(matches!(
            state.handle_key(KeyCode::Enter),
            SetupDeviceAction::Submit(keys, true) if keys.is_empty()
        ));
        assert!(matches!(
            state.handle_key(KeyCode::Char('a')),
            SetupDeviceAction::Continue
        ));
        assert!(matches!(
            state.handle_key(KeyCode::Enter),
            SetupDeviceAction::Submit(keys, true) if keys == ["PK::DK"]
        ));
        assert!(matches!(
            state.handle_key(KeyCode::Esc),
            SetupDeviceAction::Cancel
        ));
    }

    #[tokio::test]
    async fn manual_device_can_cancel_active_verification() {
        use crossterm::event::KeyEvent;

        for key in [
            KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE),
            KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL),
        ] {
            let events = futures_util::stream::iter([Ok(Event::Key(key))]);
            let result =
                wait_setup_verification(events, std::future::pending::<Result<()>>()).await;
            assert!(result.unwrap().is_none());
        }
    }

    #[test]
    fn setup_device_selection_starts_with_every_bound_device_selected() {
        let devices = vec![
            Device {
                device_name: "E300 first".into(),
                product_key: "PK-ONE".into(),
                device_key: "SYNTH-ONE".into(),
                ..Device::default()
            },
            Device {
                device_name: "E300 second".into(),
                product_key: "PK-TWO".into(),
                device_key: "SYNTH-TWO".into(),
                ..Device::default()
            },
        ];
        let mut state = SetupDeviceSelectionState::new(devices);
        let SetupDeviceAction::Submit(all, false) = state.handle_key(KeyCode::Enter) else {
            panic!("all devices should be selected by default");
        };
        assert_eq!(all, ["PK-ONE::SYNTH-ONE", "PK-TWO::SYNTH-TWO"]);

        state.handle_key(KeyCode::Char('n'));
        assert!(matches!(
            state.handle_key(KeyCode::Enter),
            SetupDeviceAction::Continue
        ));
        assert!(state.message.contains("Select at least one"));
        state.handle_key(KeyCode::Char(' '));
        let SetupDeviceAction::Submit(subset, false) = state.handle_key(KeyCode::Enter) else {
            panic!("a selected subset should be accepted");
        };
        assert_eq!(subset, ["PK-ONE::SYNTH-ONE"]);
        assert!(matches!(
            state.handle_key(KeyCode::Char('q')),
            SetupDeviceAction::Cancel
        ));
    }

    #[test]
    fn setup_device_selection_rejects_duplicate_keys_until_one_account_row_is_deselected() {
        let devices = vec![
            Device {
                device_name: "First station".into(),
                product_key: "PK-ONE".into(),
                device_key: "DK-SHARED".into(),
                ..Device::default()
            },
            Device {
                device_name: "Second station".into(),
                product_key: "PK-TWO".into(),
                device_key: "dk-shared".into(),
                ..Device::default()
            },
        ];
        let mut state = SetupDeviceSelectionState::new(devices);
        assert!(matches!(
            state.handle_key(KeyCode::Enter),
            SetupDeviceAction::Continue
        ));
        assert!(state.message.contains("Only one account row"));

        state.handle_key(KeyCode::Char(' '));
        let SetupDeviceAction::Submit(selected, false) = state.handle_key(KeyCode::Enter) else {
            panic!("one selected account row should be accepted");
        };
        assert_eq!(selected, ["PK-TWO::dk-shared"]);
    }

    #[test]
    fn cli_cadence_entrypoint_status_cadence_setup_tui_poll_interval_requires_a_valid_explicit_saved_value()
     {
        let mut state = SetupPollIntervalState::new(62, 63, 86_400);
        assert!(matches!(
            state.handle_key(KeyCode::Enter),
            SetupPollIntervalAction::Continue
        ));
        assert!(state.message.contains("63 to 86400"));

        state.handle_key(KeyCode::Backspace);
        state.handle_key(KeyCode::Backspace);
        state.handle_key(KeyCode::Char('7'));
        state.handle_key(KeyCode::Char('0'));
        assert!(matches!(
            state.handle_key(KeyCode::Enter),
            SetupPollIntervalAction::Submit(70)
        ));

        let mut too_large = SetupPollIntervalState::new(86_401, 63, 86_400);
        assert!(matches!(
            too_large.handle_key(KeyCode::Enter),
            SetupPollIntervalAction::Continue
        ));
        assert!(matches!(
            too_large.handle_key(KeyCode::Esc),
            SetupPollIntervalAction::Cancel
        ));

        let mut local = SetupPollIntervalState::new(1, 1, 86_400);
        assert!(matches!(
            local.handle_key(KeyCode::Enter),
            SetupPollIntervalAction::Submit(1)
        ));

        let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
        terminal.draw(|frame| state.render(frame)).unwrap();
        let rendered = buffer_lines(&terminal).join("\n");
        assert!(rendered.contains("Setup · Poll interval"));
        assert!(rendered.contains("70"));
    }

    #[test]
    fn keyboard_navigation_views_pause_poll_and_help_have_explicit_actions() {
        let mut state = TuiState::new(Duration::from_secs(70), 20);
        let mut snapshot = sample_snapshot();
        let mut second = snapshot.devices[0].clone();
        second.device_key = "E300-SYNTH".into();
        second.device_name = "Workshop battery".into();
        snapshot.devices.push(second);
        state.update_snapshot(snapshot);
        assert_eq!(state.handle_key(KeyCode::Down), TuiAction::Continue);
        assert_eq!(state.selected_device, 1);
        assert_eq!(state.handle_key(KeyCode::Up), TuiAction::Continue);
        assert_eq!(state.selected_device, 0);
        assert_eq!(state.handle_key(KeyCode::Char('3')), TuiAction::Continue);
        assert_eq!(state.view, View::Diagnostics);
        assert_eq!(
            state.handle_key(KeyCode::Char('p')),
            TuiAction::Control(MonitorControl::Pause)
        );
        assert_eq!(
            state.handle_key(KeyCode::Char('p')),
            TuiAction::Control(MonitorControl::Resume)
        );
        assert_eq!(
            state.handle_key(KeyCode::Char('r')),
            TuiAction::Control(MonitorControl::PollNow)
        );
        assert_eq!(state.handle_key(KeyCode::Char('?')), TuiAction::Continue);
        assert!(state.show_help);
        assert_eq!(state.handle_key(KeyCode::Esc), TuiAction::Continue);
        assert!(!state.show_help);
        assert_eq!(state.handle_key(KeyCode::Char('s')), TuiAction::Reconfigure);
    }

    #[test]
    fn narrow_terminal_and_raw_diagnostics_views_render() {
        let mut state = TuiState::new(Duration::from_secs(70), 20);
        state.update_snapshot(sample_snapshot());
        let mut terminal = Terminal::new(TestBackend::new(52, 19)).unwrap();
        terminal.draw(|frame| state.render(frame)).unwrap();
        let dashboard = buffer_lines(&terminal).join("\n");
        for expected in [
            "PECRON",
            "BATTERY",
            "INPUT / OUTPUT",
            "TEMP / VOLTAGE",
            "CONNECTION",
            "FRESHNESS",
        ] {
            assert!(
                dashboard.contains(expected),
                "missing {expected:?}: {dashboard}"
            );
        }
        state.handle_key(KeyCode::Char('?'));
        terminal.draw(|frame| state.render(frame)).unwrap();
        let help = buffer_lines(&terminal).join("\n");
        assert!(help.contains("Keyboard guide"));
        assert!(
            help.contains("q or Esc"),
            "help did not show exit key:\n{help}"
        );
        state.handle_key(KeyCode::Esc);
        for (key, expected) in [
            (KeyCode::Char('2'), "Device details"),
            (KeyCode::Char('3'), "Connection diagnostics"),
            (KeyCode::Char('4'), "Raw telemetry"),
        ] {
            state.handle_key(key);
            terminal.draw(|frame| state.render(frame)).unwrap();
            assert!(buffer_lines(&terminal).join("\n").contains(expected));
        }
    }

    #[test]
    fn offline_and_stale_states_keep_textual_connection_cues() {
        let mut snapshot = sample_snapshot();
        snapshot.devices[0].quality = MonitorQuality::Stale;
        let mut state = TuiState::new(Duration::from_secs(70), 20);
        state.update_snapshot(snapshot.clone());
        let mut terminal = Terminal::new(TestBackend::new(100, 24)).unwrap();
        terminal.draw(|frame| state.render(frame)).unwrap();
        assert!(buffer_lines(&terminal).join("\n").contains("STALE"));

        snapshot.devices[0].quality = MonitorQuality::Offline;
        snapshot.devices[0].source = None;
        snapshot.devices[0].telemetry = None;
        snapshot.devices[0].observed_age_seconds = None;
        state.update_snapshot(snapshot);
        terminal.draw(|frame| state.render(frame)).unwrap();
        let rendered = buffer_lines(&terminal).join("\n");
        assert!(rendered.contains("OFFLINE"));
        assert!(rendered.contains("No telemetry received"));
        assert!(rendered.contains("UNKNOWN"));
    }

    #[test]
    fn cloud_offline_diagnostics_keep_local_source_and_omit_cloud_messages() {
        let mut snapshot = sample_snapshot();
        snapshot.devices[0].cloud_availability =
            Some(crate::transport::selection::CloudAvailabilitySnapshot {
                online: Some(false),
                mqtt_connected: Some(false),
                system_error_code: Some(4021),
                mqtt_ingress_resync: None,
            });
        let mut state = TuiState::new(Duration::from_secs(70), 20);
        state.update_snapshot(snapshot);
        state.view = View::Details;
        let mut terminal = Terminal::new(TestBackend::new(100, 24)).unwrap();
        terminal.draw(|frame| state.render(frame)).unwrap();
        let details = buffer_lines(&terminal).join("\n");
        assert!(details.contains("Cloud offline · MQTT disconnected"));
        assert!(
            details.contains("Cloud is offline; the displayed local telemetry is still usable.")
        );
        assert!(details.contains("Wi-Fi (TELEMETRY)"));

        state.view = View::Diagnostics;
        terminal.draw(|frame| state.render(frame)).unwrap();
        let diagnostics = buffer_lines(&terminal).join("\n");
        assert!(diagnostics.contains("Cloud availability: offline · MQTT session: disconnected"));
        assert!(diagnostics.contains("Sanitized Pecron system code: 4021"));
        assert!(!diagnostics.contains("device offline"));
    }

    #[test]
    fn cloud_mqtt_actionable_guidance_survives_repeat_warnings_and_first_snapshot_delay() {
        let mut state = TuiState::new(Duration::from_secs(70), 20);
        state.set_cloud_notice(
            "Pecron cloud reported system code 4007 (device is not bound); verify product_key/device_key.".into(),
        );
        state.set_cloud_notice(
            "Pecron cloud system code 4026 (Insufficient resources) indicates the per-account polling rate limit.".into(),
        );
        state.set_cloud_notice(
            "Current poll interval=85s; raise it to at least 70s using the CLI poll interval setting.".into(),
        );
        for _ in 0..20 {
            state.set_cloud_notice(
                "Pecron cloud system code 4026 (Insufficient resources) indicates the per-account polling rate limit.".into(),
            );
        }
        state.view = View::Diagnostics;
        let mut terminal = Terminal::new(TestBackend::new(120, 24)).unwrap();
        terminal.draw(|frame| state.render(frame)).unwrap();
        let diagnostics = buffer_lines(&terminal).join("\n");
        assert!(diagnostics.contains("Sanitized Pecron cloud guidance:"));
        assert!(diagnostics.contains("Code 4007 guidance:"));
        assert!(diagnostics.contains("Code 4026 warning (21 occurrence(s))"));
        assert!(diagnostics.contains("Quota remediation:"));
        assert!(diagnostics.contains("Current poll interval=85s"));
        assert!(state.status_message.contains("open Connection diagnostics"));
        assert!(!diagnostics.contains("vendor-secret"));

        let mut empty_state = TuiState::new(Duration::from_secs(70), 20);
        empty_state.set_cloud_notice(
            "Pecron cloud system code 4026 (Insufficient resources) indicates the per-account polling rate limit.".into(),
        );
        empty_state.set_cloud_notice("Current poll interval=85s; raise it to at least 70s.".into());
        empty_state.view = View::Diagnostics;
        terminal.draw(|frame| empty_state.render(frame)).unwrap();
        let without_snapshot = buffer_lines(&terminal).join("\n");
        assert!(without_snapshot.contains("Waiting for the first status snapshot"));
        assert!(without_snapshot.contains("Quota remediation:"));
        assert!(empty_state.handle_key(KeyCode::PageDown) == TuiAction::Continue);
        assert_eq!(empty_state.diagnostics_scroll, 6);

        let mut long_interval = TuiState::new(Duration::from_secs(4_007), 20);
        long_interval.set_cloud_notice(
            "Pecron cloud reported system code 4007 (device is not bound); verify product_key/device_key.".into(),
        );
        long_interval.set_cloud_notice(
            "Current poll interval=4007s; raise it to at least 70s using the host poll interval setting, then restart.".into(),
        );
        assert!(
            long_interval
                .cloud_4007_guidance
                .as_deref()
                .is_some_and(|notice| {
                    notice.starts_with("Pecron cloud reported system code 4007 ")
                })
        );
        assert!(
            long_interval
                .cloud_4026_remediation
                .as_deref()
                .is_some_and(|notice| { notice.contains("Current poll interval=4007s") })
        );
    }
    #[test]
    fn tui_setup_local_choices_skip_and_manual_address_validates_typed_ip() {
        let mut input = SetupEntry::default();
        assert!(matches!(
            input.handle_key(KeyCode::Enter, parse_setup_lan_address),
            SetupEntryAction::Submit(None)
        ));
        for c in "192.168.1.999".chars() {
            input.handle_key(KeyCode::Char(c), parse_setup_lan_address);
        }
        assert!(matches!(
            input.handle_key(KeyCode::Enter, parse_setup_lan_address),
            SetupEntryAction::Continue
        ));
        assert!(input.error.is_some());
        for _ in 0..3 {
            input.handle_key(KeyCode::Backspace, parse_setup_lan_address);
        }
        for c in "50".chars() {
            input.handle_key(KeyCode::Char(c), parse_setup_lan_address);
        }
        assert!(matches!(
            input.handle_key(KeyCode::Enter, parse_setup_lan_address),
            SetupEntryAction::Submit(Some(address)) if address == "192.168.1.50".parse::<IpAddr>().unwrap()
        ));
        assert!(matches!(
            input.handle_key(KeyCode::Esc, parse_setup_lan_address),
            SetupEntryAction::Cancel
        ));
    }

    #[test]
    fn setup_optional_integrations_preserve_existing_configuration_masks_tui_secrets() {
        let mut entry = SetupEntry::default();
        for c in "synthetic MQTT password".chars() {
            entry.handle_key(KeyCode::Char(c), |_| Ok(()));
        }
        assert_eq!(
            entry.display(true),
            "•".repeat("synthetic MQTT password".len())
        );
        assert!(!entry.display(true).contains("synthetic"));
        assert!(matches!(
            entry.handle_key(KeyCode::Esc, |_| Ok(())),
            SetupEntryAction::Cancel
        ));
    }
}
