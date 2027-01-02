use crate::evidence::EvidenceReport;
use crate::fmt::{
    detail_has_inline_samples, fmt_num as fmt_opt, fmt_version, non_empty, sanitize_term,
};
use std::time::Duration;

use anyhow::Result;
use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use dataslice_core::check::{CheckReport, DqDimension, Severity};
use dataslice_core::diff::DiffReport;
use dataslice_core::profile::{ColumnKind, ColumnProfile, ProfileReport};
use ratatui::{
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{
        Bar, BarChart, BarGroup, Block, Borders, List, ListItem, ListState, Paragraph, Wrap,
    },
    Frame,
};

fn is_ctrl_c(key: &crossterm::event::KeyEvent) -> bool {
    key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExploreSort {
    Original,
    NullsDesc,
    WarningsDesc,
    NameAsc,
}

impl ExploreSort {
    fn label(self) -> &'static str {
        match self {
            Self::Original => "schema",
            Self::NullsDesc => "nulls↓",
            Self::WarningsDesc => "warnings↓",
            Self::NameAsc => "name",
        }
    }
}

fn rebuild_explore_order(report: &ProfileReport, sort: ExploreSort, query: &str) -> Vec<usize> {
    let q = query.to_ascii_lowercase();
    let mut order: Vec<usize> = report
        .column_profiles
        .iter()
        .enumerate()
        .filter(|(_, c)| q.is_empty() || c.name.to_ascii_lowercase().contains(&q))
        .map(|(i, _)| i)
        .collect();
    match sort {
        ExploreSort::Original => {}
        ExploreSort::NullsDesc => order.sort_by(|&a, &b| {
            report.column_profiles[b]
                .null_pct
                .total_cmp(&report.column_profiles[a].null_pct)
        }),
        ExploreSort::WarningsDesc => {
            order.sort_by_key(|&i| std::cmp::Reverse(report.column_profiles[i].warnings.len()));
        }
        ExploreSort::NameAsc => order.sort_by(|&a, &b| {
            report.column_profiles[a]
                .name
                .cmp(&report.column_profiles[b].name)
        }),
    }
    order
}

pub fn run_explore(report: &ProfileReport) -> Result<()> {
    let mut terminal = ratatui::init();
    let res = run_explore_loop(&mut terminal, report);
    ratatui::restore();
    res
}

fn run_explore_loop(terminal: &mut ratatui::DefaultTerminal, report: &ProfileReport) -> Result<()> {
    let mut sort = ExploreSort::Original;
    let mut search = String::new();
    let mut searching = false;
    let mut log_scale = false;
    let mut order = rebuild_explore_order(report, sort, &search);
    let mut list_state = ListState::default();
    if !order.is_empty() {
        list_state.select(Some(0));
    }

    loop {
        terminal.draw(|frame| {
            let outer = Layout::default()
                .direction(Direction::Vertical)
                .constraints([
                    Constraint::Length(3),
                    Constraint::Min(8),
                    Constraint::Length(2),
                ])
                .split(frame.area());

            let mode = if report.streaming {
                "streaming (t-digest)"
            } else {
                "exact"
            };
            let hist_mode = if log_scale { "log" } else { "lin" };
            let header = Paragraph::new(Line::from(vec![
                Span::styled(
                    " dataslice explore ",
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::styled(&report.path, Style::default().add_modifier(Modifier::BOLD)),
                Span::raw(format!(
                    "  [{} | {} rows | {} cols | {} | sort: {} | hist: {}]",
                    report.format,
                    report.rows,
                    report.columns,
                    mode,
                    sort.label(),
                    hist_mode,
                )),
            ]))
            .block(Block::default().borders(Borders::ALL));
            frame.render_widget(header, outer[0]);

            let body = Layout::default()
                .direction(Direction::Horizontal)
                .constraints([Constraint::Percentage(34), Constraint::Percentage(66)])
                .split(outer[1]);

            let list_title = if search.is_empty() {
                format!(" Columns ({}) ", order.len())
            } else {
                format!(" Columns ({}) [/{search}] ", order.len())
            };
            let items: Vec<ListItem> = order
                .iter()
                .map(|&idx| {
                    let c = &report.column_profiles[idx];
                    let warn_mark = if c.warnings.is_empty() { " " } else { "!" };
                    let warn_style = if c.warnings.is_empty() {
                        Style::default().fg(Color::DarkGray)
                    } else {
                        Style::default().fg(Color::Yellow)
                    };
                    let null_str = if c.null_pct >= 5.0 {
                        Span::styled(
                            format!(" {:.1}% null", c.null_pct),
                            Style::default().fg(Color::Yellow),
                        )
                    } else if c.null_count > 0 {
                        Span::styled(
                            format!(" {:.1}% null", c.null_pct),
                            Style::default().fg(Color::DarkGray),
                        )
                    } else {
                        Span::raw("")
                    };
                    ListItem::new(Line::from(vec![
                        Span::styled(format!("{warn_mark} "), warn_style),
                        Span::raw(format!("{} ({})", c.name, c.dtype)),
                        null_str,
                    ]))
                })
                .collect();

            let list = List::new(items)
                .block(Block::default().title(list_title).borders(Borders::ALL))
                .highlight_style(
                    Style::default()
                        .bg(Color::Blue)
                        .fg(Color::White)
                        .add_modifier(Modifier::BOLD),
                )
                .highlight_symbol("▸ ");
            frame.render_stateful_widget(list, body[0], &mut list_state);

            if let Some(sel) = list_state.selected() {
                if let Some(&col_idx) = order.get(sel) {
                    render_column_detail(
                        frame,
                        body[1],
                        &report.column_profiles[col_idx],
                        log_scale,
                    );
                }
            }

            let footer_line = if searching {
                Line::from(vec![
                    Span::styled(" search: /", Style::default().fg(Color::Yellow)),
                    Span::raw(format!("{search}▏")),
                    Span::styled(
                        "   (Enter keep, Esc clear)",
                        Style::default().fg(Color::DarkGray),
                    ),
                ])
            } else {
                Line::from(vec![
                    Span::styled(" ↑/↓ j/k ", Style::default().fg(Color::Cyan)),
                    Span::raw("move  "),
                    Span::styled(" / ", Style::default().fg(Color::Cyan)),
                    Span::raw("search  "),
                    Span::styled(" l ", Style::default().fg(Color::Cyan)),
                    Span::raw("log hist  "),
                    Span::styled(" n ", Style::default().fg(Color::Cyan)),
                    Span::raw("nulls  "),
                    Span::styled(" w ", Style::default().fg(Color::Cyan)),
                    Span::raw("warns  "),
                    Span::styled(" a ", Style::default().fg(Color::Cyan)),
                    Span::raw("name  "),
                    Span::styled(" r ", Style::default().fg(Color::Cyan)),
                    Span::raw("reset  "),
                    Span::styled(" q ", Style::default().fg(Color::Cyan)),
                    Span::raw("quit"),
                ])
            };
            frame.render_widget(Paragraph::new(footer_line), outer[2]);
        })?;

        if event::poll(Duration::from_millis(200))? {
            if let Event::Key(key) = event::read()? {
                if key.kind != KeyEventKind::Press {
                    continue;
                }
                if is_ctrl_c(&key) {
                    break;
                }
                if searching {
                    match key.code {
                        KeyCode::Enter => searching = false,
                        KeyCode::Esc => {
                            search.clear();
                            searching = false;
                            order = rebuild_explore_order(report, sort, &search);
                            list_state.select((!order.is_empty()).then_some(0));
                        }
                        KeyCode::Backspace => {
                            search.pop();
                            order = rebuild_explore_order(report, sort, &search);
                            list_state.select((!order.is_empty()).then_some(0));
                        }
                        KeyCode::Char(c) => {
                            search.push(c);
                            order = rebuild_explore_order(report, sort, &search);
                            list_state.select((!order.is_empty()).then_some(0));
                        }
                        _ => {}
                    }
                    continue;
                }
                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => break,
                    KeyCode::Char('/') => searching = true,
                    KeyCode::Char('l') => log_scale = !log_scale,
                    KeyCode::Down | KeyCode::Char('j') => {
                        if !order.is_empty() {
                            let next = list_state.selected().map_or(0, |i| (i + 1) % order.len());
                            list_state.select(Some(next));
                        }
                    }
                    KeyCode::Up | KeyCode::Char('k') => {
                        if !order.is_empty() {
                            let prev = list_state.selected().map_or(0, |i| {
                                if i == 0 {
                                    order.len() - 1
                                } else {
                                    i - 1
                                }
                            });
                            list_state.select(Some(prev));
                        }
                    }
                    KeyCode::Char('n') => {
                        sort = ExploreSort::NullsDesc;
                        order = rebuild_explore_order(report, sort, &search);
                        list_state.select((!order.is_empty()).then_some(0));
                    }
                    KeyCode::Char('w') => {
                        sort = ExploreSort::WarningsDesc;
                        order = rebuild_explore_order(report, sort, &search);
                        list_state.select((!order.is_empty()).then_some(0));
                    }
                    KeyCode::Char('a') => {
                        sort = ExploreSort::NameAsc;
                        order = rebuild_explore_order(report, sort, &search);
                        list_state.select((!order.is_empty()).then_some(0));
                    }
                    KeyCode::Char('r') => {
                        sort = ExploreSort::Original;
                        search.clear();
                        order = rebuild_explore_order(report, sort, &search);
                        list_state.select((!order.is_empty()).then_some(0));
                    }
                    _ => {}
                }
            }
        }
    }

    Ok(())
}

fn render_column_detail(
    frame: &mut ratatui::Frame,
    area: ratatui::layout::Rect,
    col: &ColumnProfile,
    log_scale: bool,
) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(10),
            Constraint::Min(6),
            Constraint::Length(6),
        ])
        .split(area);

    let mut lines = vec![
        Line::from(vec![
            Span::styled(&col.name, Style::default().add_modifier(Modifier::BOLD)),
            Span::raw(format!(
                "  [{} | nulls: {} ({:.1}%)]",
                col.dtype, col.null_count, col.null_pct
            )),
        ]),
        Line::from(""),
    ];

    match col.kind {
        ColumnKind::Numeric => {
            if let Some(n) = &col.numeric {
                lines.push(Line::from(format!(
                    "finite: {}   NaN: {}   +Inf: {}   -Inf: {}   zeros: {}",
                    n.finite_count, n.nan_count, n.pos_inf_count, n.neg_inf_count, n.zero_count
                )));
                lines.push(Line::from(format!(
                    "mean: {}   std: {}   min: {}   max: {}",
                    fmt_opt(n.mean),
                    fmt_opt(n.std),
                    fmt_opt(n.min),
                    fmt_opt(n.max)
                )));
                lines.push(Line::from(format!(
                    "p0.1: {}   p1: {}   p5: {}   p50: {}",
                    fmt_opt(n.p0_1),
                    fmt_opt(n.p1),
                    fmt_opt(n.p5),
                    fmt_opt(n.p50)
                )));
                lines.push(Line::from(format!(
                    "p95:  {}   p99: {}   p99.9: {}",
                    fmt_opt(n.p95),
                    fmt_opt(n.p99),
                    fmt_opt(n.p99_9)
                )));
                lines.push(Line::from(format!(
                    "ES95↓: {}   ES99↓: {}   skew: {}   ex.kurt: {}",
                    fmt_opt(n.es_95_low),
                    fmt_opt(n.es_99_low),
                    fmt_opt(n.skewness),
                    fmt_opt(n.excess_kurtosis)
                )));
            }
        }
        ColumnKind::Categorical | ColumnKind::Boolean => {
            if let Some(c) = &col.categorical {
                let cap = if c.distinct_capped { "+" } else { "" };
                lines.push(Line::from(format!(
                    "distinct: {}{}   whitespace values: {}",
                    c.distinct_count, cap, c.whitespace_count
                )));
                for tv in c.top_values.iter().take(5) {
                    lines.push(Line::from(format!(
                        "  {:<20} {:>8} ({:.1}%)",
                        format!("{:?}", tv.value),
                        tv.count,
                        tv.pct
                    )));
                }
            }
        }
        ColumnKind::Temporal => {
            if let Some(t) = &col.temporal {
                lines.push(Line::from(format!(
                    "range: {} -> {}",
                    t.min_date.as_deref().unwrap_or("-"),
                    t.max_date.as_deref().unwrap_or("-")
                )));
                lines.push(Line::from(format!(
                    "distinct days: {}   span: {}   missing calendar: {}   missing weekdays: {}",
                    t.distinct_days,
                    t.span_days.unwrap_or(0),
                    t.missing_days.unwrap_or(0),
                    t.missing_weekdays.unwrap_or(0)
                )));
            }
        }
        ColumnKind::Other => {
            lines.push(Line::from("No detailed summary for this Arrow type."));
        }
    }

    let stats_widget = Paragraph::new(lines)
        .block(Block::default().title(" Summary ").borders(Borders::ALL))
        .wrap(Wrap { trim: true });
    frame.render_widget(stats_widget, chunks[0]);

    if let Some(n) = &col.numeric {
        if !n.histogram.is_empty() {
            let bars: Vec<Bar> = n
                .histogram
                .iter()
                .map(|b| {
                    let lbl = fmt_opt(Some(b.lo));
                    let short: String = lbl.chars().take(6).collect();
                    let height = if log_scale {
                        ((b.count as f64 + 1.0).ln() * 100.0).round() as u64
                    } else {
                        b.count as u64
                    };
                    Bar::default()
                        .value(height)
                        .text_value(b.count.to_string())
                        .label(Line::from(short))
                        .style(Style::default().fg(Color::Cyan))
                })
                .collect();
            let title = if log_scale {
                " Histogram (12 bins, log scale) "
            } else {
                " Histogram (12 bins, linear) "
            };
            let chart = BarChart::default()
                .block(Block::default().title(title).borders(Borders::ALL))
                .data(BarGroup::default().bars(&bars))
                .bar_width(6)
                .bar_gap(1);
            frame.render_widget(chart, chunks[1]);
        } else {
            let empty = Paragraph::new("No finite values to plot.")
                .block(Block::default().title(" Histogram ").borders(Borders::ALL));
            frame.render_widget(empty, chunks[1]);
        }
    } else if let Some(c) = &col.categorical {
        let bars: Vec<Bar> = c
            .top_values
            .iter()
            .take(6)
            .map(|tv| {
                let short: String = tv.value.chars().take(10).collect();
                Bar::default()
                    .value(tv.count as u64)
                    .label(Line::from(short))
                    .style(Style::default().fg(Color::Green))
            })
            .collect();
        let chart = BarChart::default()
            .block(Block::default().title(" Top Values ").borders(Borders::ALL))
            .data(BarGroup::default().bars(&bars))
            .bar_width(10)
            .bar_gap(1);
        frame.render_widget(chart, chunks[1]);
    } else {
        let empty = Paragraph::new("No distribution chart for this column type.").block(
            Block::default()
                .title(" Distribution ")
                .borders(Borders::ALL),
        );
        frame.render_widget(empty, chunks[1]);
    }

    let warn_lines: Vec<Line> = if col.warnings.is_empty() {
        vec![Line::from(Span::styled(
            "No warnings.",
            Style::default().fg(Color::Green),
        ))]
    } else {
        col.warnings
            .iter()
            .map(|w| {
                Line::from(Span::styled(
                    format!("! {w}"),
                    Style::default().fg(Color::Yellow),
                ))
            })
            .collect()
    };
    let warn_widget = Paragraph::new(warn_lines)
        .block(Block::default().title(" Warnings ").borders(Borders::ALL))
        .wrap(Wrap { trim: true });
    frame.render_widget(warn_widget, chunks[2]);
}

#[derive(Clone, Copy)]
enum DiffItem {
    Numeric(usize),
    Category(usize),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DiffSort {
    Default,
    PsiDesc,
    NullDesc,
}

impl DiffSort {
    fn label(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::PsiDesc => "PSI↓",
            Self::NullDesc => "|null Δ|↓",
        }
    }
}

fn rebuild_diff_items(report: &DiffReport, sort: DiffSort, query: &str) -> Vec<DiffItem> {
    let q = query.to_ascii_lowercase();
    let mut items: Vec<DiffItem> = (0..report.numeric_drifts.len())
        .filter(|&i| {
            q.is_empty()
                || report.numeric_drifts[i]
                    .column
                    .to_ascii_lowercase()
                    .contains(&q)
        })
        .map(DiffItem::Numeric)
        .chain(
            (0..report.category_drifts.len())
                .filter(|&i| {
                    q.is_empty()
                        || report.category_drifts[i]
                            .column
                            .to_ascii_lowercase()
                            .contains(&q)
                })
                .map(DiffItem::Category),
        )
        .collect();
    match sort {
        DiffSort::Default => {}
        DiffSort::PsiDesc => items.sort_by(|a, b| {
            let score = |it: &DiffItem| match *it {
                DiffItem::Numeric(i) => report.numeric_drifts[i].psi.unwrap_or(-1.0),
                DiffItem::Category(_) => -2.0,
            };
            score(b).total_cmp(&score(a))
        }),
        DiffSort::NullDesc => items.sort_by(|a, b| {
            let score = |it: &DiffItem| match *it {
                DiffItem::Numeric(i) => report.numeric_drifts[i].null_pct_delta.abs(),
                DiffItem::Category(_) => -1.0,
            };
            score(b).total_cmp(&score(a))
        }),
    }
    items
}

pub fn run_diff_tui(report: &DiffReport) -> Result<()> {
    let mut terminal = ratatui::init();
    let res = run_diff_tui_loop(&mut terminal, report);
    ratatui::restore();
    res
}

fn run_diff_tui_loop(terminal: &mut ratatui::DefaultTerminal, report: &DiffReport) -> Result<()> {
    let mut sort = DiffSort::Default;
    let mut search = String::new();
    let mut searching = false;
    let mut items = rebuild_diff_items(report, sort, &search);
    let mut list_state = ListState::default();
    if !items.is_empty() {
        list_state.select(Some(0));
    }

    loop {
        terminal.draw(|frame| {
            let outer = Layout::default()
                .direction(Direction::Vertical)
                .constraints([
                    Constraint::Length(3),
                    Constraint::Min(8),
                    Constraint::Length(2),
                ])
                .split(frame.area());

            let schema_badge = if report.schema_diff.has_changes {
                Span::styled("  SCHEMA CHANGED", Style::default().fg(Color::Yellow))
            } else {
                Span::styled("  schema ok", Style::default().fg(Color::Green))
            };
            let mode = if report.streaming { " [streaming]" } else { "" };
            let header = Paragraph::new(Line::from(vec![
                Span::styled(
                    " dataslice diff ",
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw(format!(
                    "{} -> {}{}  [rows {} -> {} ({:+.1}%) | sort: {}]",
                    report.left_path,
                    report.right_path,
                    mode,
                    report.left_rows,
                    report.right_rows,
                    report.row_delta_pct,
                    sort.label(),
                )),
                schema_badge,
            ]))
            .block(Block::default().borders(Borders::ALL));
            frame.render_widget(header, outer[0]);

            let body = Layout::default()
                .direction(Direction::Horizontal)
                .constraints([Constraint::Percentage(38), Constraint::Percentage(62)])
                .split(outer[1]);

            let list_title = if search.is_empty() {
                format!(" Drift Columns ({}) ", items.len())
            } else {
                format!(" Drift Columns ({}) [/{search}] ", items.len())
            };
            let list_items: Vec<ListItem> = items
                .iter()
                .map(|item| match *item {
                    DiffItem::Numeric(idx) => {
                        let d = &report.numeric_drifts[idx];
                        let psi = d.psi.unwrap_or(0.0);
                        let color = if psi >= 0.25 {
                            Color::Red
                        } else if psi >= 0.1 || d.scale_shift_ratio.is_some() {
                            Color::Yellow
                        } else {
                            Color::Reset
                        };
                        ListItem::new(Line::from(vec![
                            Span::styled("[num] ", Style::default().fg(Color::Cyan)),
                            Span::styled(
                                format!("{}  PSI {}", d.column, fmt_opt(d.psi)),
                                Style::default().fg(color),
                            ),
                        ]))
                    }
                    DiffItem::Category(idx) => {
                        let c = &report.category_drifts[idx];
                        let color = if !c.added_labels.is_empty() || !c.removed_labels.is_empty() {
                            Color::Yellow
                        } else {
                            Color::Reset
                        };
                        ListItem::new(Line::from(vec![
                            Span::styled("[cat] ", Style::default().fg(Color::Green)),
                            Span::styled(
                                format!("{}  Δ {:.1}pp", c.column, c.max_share_delta_pct),
                                Style::default().fg(color),
                            ),
                        ]))
                    }
                })
                .collect();

            let list = List::new(list_items)
                .block(Block::default().title(list_title).borders(Borders::ALL))
                .highlight_style(
                    Style::default()
                        .bg(Color::Blue)
                        .fg(Color::White)
                        .add_modifier(Modifier::BOLD),
                )
                .highlight_symbol("▸ ");
            frame.render_stateful_widget(list, body[0], &mut list_state);

            if let Some(sel) = list_state.selected() {
                if let Some(item) = items.get(sel) {
                    let mut detail_lines = match *item {
                        DiffItem::Numeric(idx) => {
                            let d = &report.numeric_drifts[idx];
                            let mut ls = vec![
                                Line::from(Span::styled(
                                    format!("{} (numeric)", d.column),
                                    Style::default().add_modifier(Modifier::BOLD),
                                )),
                                Line::from(""),
                                Line::from(format!(
                                    "PSI: {}   KS: {}   Scale shift: {}",
                                    fmt_opt(d.psi),
                                    fmt_opt(d.ks),
                                    d.scale_shift_ratio
                                        .map(|r| format!("x{r:.2}"))
                                        .unwrap_or_else(|| "-".to_string())
                                )),
                                Line::from(format!(
                                    "null%: {:.2}% -> {:.2}%  ({:+.2}pp)",
                                    d.left_null_pct, d.right_null_pct, d.null_pct_delta
                                )),
                                Line::from(format!(
                                    "mean:  {} -> {}",
                                    fmt_opt(d.left_mean),
                                    fmt_opt(d.right_mean)
                                )),
                                Line::from(format!(
                                    "p50:   {} -> {}",
                                    fmt_opt(d.left_p50),
                                    fmt_opt(d.right_p50)
                                )),
                                Line::from(format!(
                                    "p99:   {} -> {}",
                                    fmt_opt(d.left_p99),
                                    fmt_opt(d.right_p99)
                                )),
                            ];
                            if !d.flags.is_empty() {
                                ls.push(Line::from(""));
                                for f in &d.flags {
                                    ls.push(Line::from(Span::styled(
                                        format!("! {f}"),
                                        Style::default().fg(Color::Yellow),
                                    )));
                                }
                            }
                            ls
                        }
                        DiffItem::Category(idx) => {
                            let c = &report.category_drifts[idx];
                            let mut ls = vec![
                                Line::from(Span::styled(
                                    format!("{} (categorical)", c.column),
                                    Style::default().add_modifier(Modifier::BOLD),
                                )),
                                Line::from(""),
                                Line::from(format!(
                                    "distinct: {} -> {}   max share Δ: {:.2}pp",
                                    c.left_distinct, c.right_distinct, c.max_share_delta_pct
                                )),
                                Line::from(format!(
                                    "added:   {}",
                                    if c.added_labels.is_empty() {
                                        "-".to_string()
                                    } else {
                                        c.added_labels.join(", ")
                                    }
                                )),
                                Line::from(format!(
                                    "removed: {}",
                                    if c.removed_labels.is_empty() {
                                        "-".to_string()
                                    } else {
                                        c.removed_labels.join(", ")
                                    }
                                )),
                            ];
                            if !c.flags.is_empty() {
                                ls.push(Line::from(""));
                                for f in &c.flags {
                                    ls.push(Line::from(Span::styled(
                                        format!("! {f}"),
                                        Style::default().fg(Color::Yellow),
                                    )));
                                }
                            }
                            ls
                        }
                    };
                    if report.schema_diff.has_changes {
                        detail_lines.push(Line::from(""));
                        detail_lines.push(Line::from(Span::styled(
                            "Schema Changes:",
                            Style::default().add_modifier(Modifier::BOLD),
                        )));
                        for c in &report.schema_diff.added_columns {
                            detail_lines.push(Line::from(Span::styled(
                                format!("  + {} ({})", c.name, c.dtype),
                                Style::default().fg(Color::Green),
                            )));
                        }
                        for c in &report.schema_diff.removed_columns {
                            detail_lines.push(Line::from(Span::styled(
                                format!("  - {} ({})", c.name, c.dtype),
                                Style::default().fg(Color::Red),
                            )));
                        }
                        for tc in &report.schema_diff.type_changes {
                            detail_lines.push(Line::from(Span::styled(
                                format!(
                                    "  ~ {} ({} -> {})",
                                    tc.name, tc.left_dtype, tc.right_dtype
                                ),
                                Style::default().fg(Color::Yellow),
                            )));
                        }
                    }
                    if let Some(r) = &report.restatements {
                        detail_lines.push(Line::from(""));
                        detail_lines.push(Line::from(Span::styled(
                            format!(
                                "Restatements (key={}): {} / {} changed ({:.1}%)",
                                r.key_column, r.changed_keys, r.overlapping_keys, r.changed_pct
                            ),
                            Style::default().add_modifier(Modifier::BOLD),
                        )));
                        for cc in r.column_changes.iter().take(5) {
                            detail_lines.push(Line::from(format!(
                                "  {}: {} rows ({:.1}%)",
                                cc.column, cc.changed_rows, cc.changed_pct
                            )));
                        }
                    }
                    let detail = Paragraph::new(detail_lines)
                        .block(Block::default().title(" Details ").borders(Borders::ALL))
                        .wrap(Wrap { trim: true });
                    frame.render_widget(detail, body[1]);
                }
            }

            let footer_line = if searching {
                Line::from(vec![
                    Span::styled(" search: /", Style::default().fg(Color::Yellow)),
                    Span::raw(format!("{search}▏")),
                    Span::styled(
                        "   (Enter keep, Esc clear)",
                        Style::default().fg(Color::DarkGray),
                    ),
                ])
            } else {
                Line::from(vec![
                    Span::styled(" ↑/↓ j/k ", Style::default().fg(Color::Cyan)),
                    Span::raw("move  "),
                    Span::styled(" / ", Style::default().fg(Color::Cyan)),
                    Span::raw("search  "),
                    Span::styled(" p ", Style::default().fg(Color::Cyan)),
                    Span::raw("sort PSI  "),
                    Span::styled(" n ", Style::default().fg(Color::Cyan)),
                    Span::raw("sort null Δ  "),
                    Span::styled(" r ", Style::default().fg(Color::Cyan)),
                    Span::raw("reset  "),
                    Span::styled(" q ", Style::default().fg(Color::Cyan)),
                    Span::raw("quit"),
                ])
            };
            frame.render_widget(Paragraph::new(footer_line), outer[2]);
        })?;

        if event::poll(Duration::from_millis(200))? {
            if let Event::Key(key) = event::read()? {
                if key.kind != KeyEventKind::Press {
                    continue;
                }
                if is_ctrl_c(&key) {
                    break;
                }
                if searching {
                    match key.code {
                        KeyCode::Enter => searching = false,
                        KeyCode::Esc => {
                            search.clear();
                            searching = false;
                            items = rebuild_diff_items(report, sort, &search);
                            list_state.select((!items.is_empty()).then_some(0));
                        }
                        KeyCode::Backspace => {
                            search.pop();
                            items = rebuild_diff_items(report, sort, &search);
                            list_state.select((!items.is_empty()).then_some(0));
                        }
                        KeyCode::Char(c) => {
                            search.push(c);
                            items = rebuild_diff_items(report, sort, &search);
                            list_state.select((!items.is_empty()).then_some(0));
                        }
                        _ => {}
                    }
                    continue;
                }
                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => break,
                    KeyCode::Char('/') => searching = true,
                    KeyCode::Down | KeyCode::Char('j') => {
                        if !items.is_empty() {
                            let next = list_state.selected().map_or(0, |i| (i + 1) % items.len());
                            list_state.select(Some(next));
                        }
                    }
                    KeyCode::Up | KeyCode::Char('k') => {
                        if !items.is_empty() {
                            let prev = list_state.selected().map_or(0, |i| {
                                if i == 0 {
                                    items.len() - 1
                                } else {
                                    i - 1
                                }
                            });
                            list_state.select(Some(prev));
                        }
                    }
                    KeyCode::Char('p') => {
                        sort = DiffSort::PsiDesc;
                        items = rebuild_diff_items(report, sort, &search);
                        list_state.select((!items.is_empty()).then_some(0));
                    }
                    KeyCode::Char('n') => {
                        sort = DiffSort::NullDesc;
                        items = rebuild_diff_items(report, sort, &search);
                        list_state.select((!items.is_empty()).then_some(0));
                    }
                    KeyCode::Char('r') => {
                        sort = DiffSort::Default;
                        search.clear();
                        items = rebuild_diff_items(report, sort, &search);
                        list_state.select((!items.is_empty()).then_some(0));
                    }
                    _ => {}
                }
            }
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Interactive DQ Pillar TUI (`dataslice check --tui`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CheckPane {
    Pillars,
    Rules,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CheckSort {
    Default,
    SeverityDesc,
    FailedFirst,
}

impl CheckSort {
    fn next(self) -> Self {
        match self {
            Self::Default => Self::SeverityDesc,
            Self::SeverityDesc => Self::FailedFirst,
            Self::FailedFirst => Self::Default,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Default => "order",
            Self::SeverityDesc => "severity↓",
            Self::FailedFirst => "failed↑",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PillarRow {
    pub dimension: Option<DqDimension>,
    pub passed: usize,
    pub failed: usize,
    pub worst_fail_severity: Option<Severity>,
}

impl PillarRow {
    fn label(&self) -> &'static str {
        match self.dimension {
            None => "all",
            Some(d) => d.as_str(),
        }
    }

    fn total(&self) -> usize {
        self.passed.saturating_add(self.failed)
    }
}

pub(crate) const ALL_DQ_DIMENSIONS: [DqDimension; 7] = [
    DqDimension::Completeness,
    DqDimension::Validity,
    DqDimension::Accuracy,
    DqDimension::Consistency,
    DqDimension::Uniqueness,
    DqDimension::Timeliness,
    DqDimension::Stability,
];

pub(crate) fn build_check_pillars(report: &CheckReport) -> Vec<PillarRow> {
    let mut all_passed = 0usize;
    let mut all_failed = 0usize;
    let mut all_worst: Option<Severity> = None;

    for r in &report.results {
        if r.passed {
            all_passed += 1;
        } else {
            all_failed += 1;
            all_worst = Some(all_worst.map_or(r.severity, |w| w.max(r.severity)));
        }
    }

    let mut rows = Vec::with_capacity(ALL_DQ_DIMENSIONS.len() + 1);
    rows.push(PillarRow {
        dimension: None,
        passed: all_passed,
        failed: all_failed,
        worst_fail_severity: all_worst,
    });

    for dim in ALL_DQ_DIMENSIONS {
        let mut passed = 0usize;
        let mut failed = 0usize;
        let mut worst: Option<Severity> = None;
        for r in report.results.iter().filter(|r| r.dimension == dim) {
            if r.passed {
                passed += 1;
            } else {
                failed += 1;
                worst = Some(worst.map_or(r.severity, |w| w.max(r.severity)));
            }
        }
        rows.push(PillarRow {
            dimension: Some(dim),
            passed,
            failed,
            worst_fail_severity: worst,
        });
    }
    rows
}

fn mini_ratio_bar(passed: usize, total: usize, width: usize) -> String {
    if total == 0 {
        return "·".repeat(width);
    }
    let failed = total.saturating_sub(passed);
    let frac = (passed as f64 / total as f64).clamp(0.0, 1.0);
    let mut filled = (frac * width as f64).round() as usize;
    if failed > 0 && filled >= width {
        filled = width.saturating_sub(1);
    } else if passed > 0 && filled == 0 && width > 1 {
        filled = 1;
    }
    format!(
        "{}{}",
        "█".repeat(filled),
        "░".repeat(width.saturating_sub(filled))
    )
}

fn severity_tag(sev: Severity) -> (&'static str, Color) {
    match sev {
        Severity::Critical => ("CRIT", Color::Red),
        Severity::High => ("HIGH", Color::LightRed),
        Severity::Medium => ("MED ", Color::Yellow),
        Severity::Low => ("LOW ", Color::Gray),
    }
}

pub(crate) struct CheckTuiState {
    pub focus: CheckPane,
    pub pillars: Vec<PillarRow>,
    pub pillar_list: ListState,
    pub rule_list: ListState,
    pub visible_rules: Vec<usize>,
    pub sort: CheckSort,
    pub failed_only: bool,
    pub search: String,
    pub searching: bool,
}

impl CheckTuiState {
    pub fn new(report: &CheckReport) -> Self {
        let pillars = build_check_pillars(report);
        let mut pillar_list = ListState::default();
        pillar_list.select((!pillars.is_empty()).then_some(0));
        let mut state = Self {
            focus: CheckPane::Pillars,
            pillars,
            pillar_list,
            rule_list: ListState::default(),
            visible_rules: Vec::new(),
            sort: CheckSort::Default,
            failed_only: false,
            search: String::new(),
            searching: false,
        };
        state.rebuild_visible_rules(report);
        state
    }

    pub fn selected_dimension(&self) -> Option<DqDimension> {
        self.pillar_list
            .selected()
            .and_then(|i| self.pillars.get(i))
            .and_then(|p| p.dimension)
    }

    pub fn rebuild_visible_rules(&mut self, report: &CheckReport) {
        let dim_filter = self.selected_dimension();
        let q = self.search.trim().to_ascii_lowercase();

        let mut indices: Vec<usize> = report
            .results
            .iter()
            .enumerate()
            .filter(|(_, r)| {
                if let Some(d) = dim_filter {
                    if r.dimension != d {
                        return false;
                    }
                }
                if self.failed_only && r.passed {
                    return false;
                }
                if !q.is_empty() {
                    let hit = r.column.to_ascii_lowercase().contains(&q)
                        || r.check.to_ascii_lowercase().contains(&q)
                        || r.detail.to_ascii_lowercase().contains(&q)
                        || r.dimension.as_str().contains(&q)
                        || r.severity.as_str().contains(&q)
                        || r.samples
                            .iter()
                            .any(|s| s.to_ascii_lowercase().contains(&q))
                        || r.rationale
                            .as_deref()
                            .is_some_and(|s| s.to_ascii_lowercase().contains(&q));
                    if !hit {
                        return false;
                    }
                }
                true
            })
            .map(|(i, _)| i)
            .collect();

        match self.sort {
            CheckSort::Default => {}
            CheckSort::SeverityDesc => {
                indices.sort_by(|&a, &b| {
                    let ra = &report.results[a];
                    let rb = &report.results[b];
                    rb.severity
                        .cmp(&ra.severity)
                        .then_with(|| ra.passed.cmp(&rb.passed))
                        .then_with(|| a.cmp(&b))
                });
            }
            CheckSort::FailedFirst => {
                indices.sort_by(|&a, &b| {
                    let ra = &report.results[a];
                    let rb = &report.results[b];
                    ra.passed
                        .cmp(&rb.passed)
                        .then_with(|| rb.severity.cmp(&ra.severity))
                        .then_with(|| a.cmp(&b))
                });
            }
        }

        self.visible_rules = indices;
        let next_sel = if self.visible_rules.is_empty() {
            None
        } else {
            Some(
                self.rule_list
                    .selected()
                    .map_or(0, |i| i.min(self.visible_rules.len() - 1)),
            )
        };
        self.rule_list.select(next_sel);
    }

    pub fn handle_key(&mut self, key: crossterm::event::KeyEvent, report: &CheckReport) -> bool {
        if key.kind != KeyEventKind::Press {
            return false;
        }
        if is_ctrl_c(&key) {
            return true;
        }
        if self.searching {
            match key.code {
                KeyCode::Enter => self.searching = false,
                KeyCode::Esc => {
                    self.search.clear();
                    self.searching = false;
                    self.rebuild_visible_rules(report);
                }
                KeyCode::Backspace => {
                    self.search.pop();
                    self.rebuild_visible_rules(report);
                }
                KeyCode::Char(c)
                    if !key
                        .modifiers
                        .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT) =>
                {
                    self.search.push(c);
                    self.rebuild_visible_rules(report);
                }
                _ => {}
            }
            return false;
        }
        match key.code {
            KeyCode::Char('q') | KeyCode::Esc => return true,
            KeyCode::Tab | KeyCode::BackTab => {
                self.focus = match self.focus {
                    CheckPane::Pillars => CheckPane::Rules,
                    CheckPane::Rules => CheckPane::Pillars,
                };
            }
            KeyCode::Left | KeyCode::Char('h') => self.focus = CheckPane::Pillars,
            KeyCode::Right | KeyCode::Char('l') | KeyCode::Enter => self.focus = CheckPane::Rules,
            KeyCode::Down | KeyCode::Char('j') => match self.focus {
                CheckPane::Pillars => {
                    if !self.pillars.is_empty() {
                        let next = self
                            .pillar_list
                            .selected()
                            .map_or(0, |i| (i + 1) % self.pillars.len());
                        self.pillar_list.select(Some(next));
                        self.rule_list.select(None);
                        self.rebuild_visible_rules(report);
                    }
                }
                CheckPane::Rules => {
                    if !self.visible_rules.is_empty() {
                        let next = self
                            .rule_list
                            .selected()
                            .map_or(0, |i| (i + 1) % self.visible_rules.len());
                        self.rule_list.select(Some(next));
                    }
                }
            },
            KeyCode::Up | KeyCode::Char('k') => match self.focus {
                CheckPane::Pillars => {
                    if !self.pillars.is_empty() {
                        let prev = self.pillar_list.selected().map_or(0, |i| {
                            if i == 0 {
                                self.pillars.len() - 1
                            } else {
                                i - 1
                            }
                        });
                        self.pillar_list.select(Some(prev));
                        self.rule_list.select(None);
                        self.rebuild_visible_rules(report);
                    }
                }
                CheckPane::Rules => {
                    if !self.visible_rules.is_empty() {
                        let prev = self.rule_list.selected().map_or(0, |i| {
                            if i == 0 {
                                self.visible_rules.len() - 1
                            } else {
                                i - 1
                            }
                        });
                        self.rule_list.select(Some(prev));
                    }
                }
            },
            KeyCode::Char('/') => self.searching = true,
            KeyCode::Char('f') => {
                self.failed_only = !self.failed_only;
                self.rebuild_visible_rules(report);
            }
            KeyCode::Char('s') => {
                self.sort = self.sort.next();
                self.rebuild_visible_rules(report);
            }
            KeyCode::Char('r') => {
                self.sort = CheckSort::Default;
                self.failed_only = false;
                self.search.clear();
                self.pillar_list
                    .select((!self.pillars.is_empty()).then_some(0));
                self.rule_list.select(None);
                self.rebuild_visible_rules(report);
            }
            _ => {}
        }
        false
    }
}

pub(crate) fn draw_check_body(
    frame: &mut Frame,
    area: Rect,
    report: &CheckReport,
    state: &mut CheckTuiState,
) {
    // Size the left DQ Pillars pane dynamically so `passed/total` and severity badges stay
    // visible on 80-col terminals while leaving extra width for rule expressions on wide ones.
    let max_total = state
        .pillars
        .iter()
        .map(PillarRow::total)
        .max()
        .unwrap_or(0);
    let count_w = max_total.to_string().len().max(2);
    let full_left_w = (2 + 13 + 8 + (2 + 2 * count_w) + 5 + 2) as u16; // 36 cols for <100 rules
    let left_w = if area.width >= 80 {
        full_left_w.min(area.width.saturating_sub(24))
    } else {
        (area.width.saturating_mul(45) / 100)
            .max(20)
            .min(full_left_w)
            .min(area.width)
    };
    let bar_w = if left_w >= full_left_w {
        8
    } else if left_w >= full_left_w.saturating_sub(4) {
        4
    } else {
        0
    };

    let body = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Length(left_w), Constraint::Min(0)])
        .split(area);

    // Left pane: 7 DQ Pillars + All
    let pillar_items: Vec<ListItem> = state
        .pillars
        .iter()
        .map(|p| {
            let total = p.total();
            let bar_color = if total == 0 {
                Color::DarkGray
            } else if p.failed > 0 {
                Color::Red
            } else {
                Color::Green
            };
            let mut spans = vec![Span::raw(format!("{:<12} ", p.label()))];
            if bar_w > 0 {
                spans.push(Span::styled(
                    mini_ratio_bar(p.passed, total, bar_w),
                    Style::default().fg(bar_color),
                ));
                spans.push(Span::raw(" "));
            }
            spans.push(Span::raw(format!(
                "{:>cw$}/{:<cw$}",
                p.passed,
                total,
                cw = count_w
            )));
            if let Some(sev) = p.worst_fail_severity {
                let (tag, col) = severity_tag(sev);
                spans.push(Span::styled(format!(" {tag}"), Style::default().fg(col)));
            }
            ListItem::new(Line::from(spans))
        })
        .collect();
    let pillar_focused = state.focus == CheckPane::Pillars;
    let pillar_border = if pillar_focused {
        Style::default().fg(Color::Cyan)
    } else {
        Style::default()
    };
    let pillar_hl = if pillar_focused {
        Style::default()
            .bg(Color::Blue)
            .fg(Color::White)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default().add_modifier(Modifier::REVERSED)
    };
    let pillars_widget = List::new(pillar_items)
        .block(
            Block::default()
                .title(" DQ Pillars ")
                .borders(Borders::ALL)
                .border_style(pillar_border),
        )
        .highlight_style(pillar_hl)
        .highlight_symbol("▸ ");
    frame.render_stateful_widget(pillars_widget, body[0], &mut state.pillar_list);

    // Right pane: Rules list + compact Detail card (ensures Rationale fits on 80x24).
    let right = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Min(5),
            Constraint::Length(10.min(area.height / 2)),
        ])
        .split(body[1]);

    let rule_items: Vec<ListItem> = state
        .visible_rules
        .iter()
        .map(|&idx| {
            let r = &report.results[idx];
            let (st_lbl, st_col) = if r.passed {
                ("PASS", Color::Green)
            } else {
                ("FAIL", Color::Red)
            };
            let (sev_lbl, sev_col) = severity_tag(r.severity);
            ListItem::new(Line::from(vec![
                Span::styled(st_lbl, Style::default().fg(st_col)),
                Span::raw(" "),
                Span::styled(sev_lbl, Style::default().fg(sev_col)),
                Span::raw(format!(
                    "  {}  {}",
                    sanitize_term(&r.column),
                    sanitize_term(&r.check)
                )),
            ]))
        })
        .collect();
    let search_badge = if !state.search.trim().is_empty() {
        format!(" [/{}]", sanitize_term(state.search.trim()))
    } else {
        String::new()
    };
    let rules_title = format!(
        " Rules ({}) — {}{} ",
        state.visible_rules.len(),
        state
            .selected_dimension()
            .map_or("all", DqDimension::as_str),
        search_badge
    );
    let rule_focused = state.focus == CheckPane::Rules;
    let rule_border = if rule_focused {
        Style::default().fg(Color::Cyan)
    } else {
        Style::default()
    };
    let rule_hl = if rule_focused {
        Style::default()
            .bg(Color::Blue)
            .fg(Color::White)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default().add_modifier(Modifier::REVERSED)
    };
    let rules_widget = List::new(rule_items)
        .block(
            Block::default()
                .title(rules_title)
                .borders(Borders::ALL)
                .border_style(rule_border),
        )
        .highlight_style(rule_hl)
        .highlight_symbol("▸ ");
    frame.render_stateful_widget(rules_widget, right[0], &mut state.rule_list);

    // Bottom-right detail card
    let detail_lines = if let Some(sel) = state.rule_list.selected() {
        if let Some(&idx) = state.visible_rules.get(sel) {
            let r = &report.results[idx];
            let (st_lbl, st_col) = if r.passed {
                ("PASS", Color::Green)
            } else {
                ("FAIL", Color::Red)
            };
            let (sev_lbl, sev_col) = severity_tag(r.severity);
            let mut col_line = vec![
                Span::styled("Column: ", Style::default().add_modifier(Modifier::BOLD)),
                Span::raw(sanitize_term(&r.column)),
            ];
            if let Some(ev) = r.evaluated_rows {
                col_line.push(Span::raw("   "));
                col_line.push(Span::styled(
                    "Evaluated rows: ",
                    Style::default().add_modifier(Modifier::BOLD),
                ));
                col_line.push(Span::raw(ev.to_string()));
            }
            let mut lines = vec![
                Line::from(vec![
                    Span::styled("Status: ", Style::default().add_modifier(Modifier::BOLD)),
                    Span::styled(st_lbl, Style::default().fg(st_col)),
                    Span::raw("   "),
                    Span::styled("Severity: ", Style::default().add_modifier(Modifier::BOLD)),
                    Span::styled(sev_lbl.trim(), Style::default().fg(sev_col)),
                    Span::raw("   "),
                    Span::styled("Pillar: ", Style::default().add_modifier(Modifier::BOLD)),
                    Span::raw(r.dimension.as_str()),
                ]),
                Line::from(col_line),
                Line::from(vec![
                    Span::styled("Rule:   ", Style::default().add_modifier(Modifier::BOLD)),
                    Span::raw(sanitize_term(&r.check)),
                ]),
                Line::from(vec![
                    Span::styled("Detail: ", Style::default().add_modifier(Modifier::BOLD)),
                    Span::raw(sanitize_term(&r.detail)),
                ]),
            ];
            if !r.samples.is_empty() && !detail_has_inline_samples(&r.check) {
                let s = r
                    .samples
                    .iter()
                    .map(|v| sanitize_term(v))
                    .collect::<Vec<_>>()
                    .join(", ");
                lines.push(Line::from(vec![
                    Span::styled("Samples: ", Style::default().add_modifier(Modifier::BOLD)),
                    Span::raw(s),
                ]));
            }
            if let Some(rat) = non_empty(&r.rationale) {
                if right[1].height >= 12 {
                    lines.push(Line::from(""));
                }
                lines.push(Line::from(vec![
                    Span::styled("Rationale: ", Style::default().add_modifier(Modifier::BOLD)),
                    Span::raw(sanitize_term(rat)),
                ]));
            }
            lines
        } else {
            vec![Line::from("No rule selected.")]
        }
    } else {
        vec![Line::from("No matching rules for current filters.")]
    };
    let detail_widget = Paragraph::new(detail_lines)
        .block(
            Block::default()
                .title(" Rule Details ")
                .borders(Borders::ALL),
        )
        .wrap(Wrap { trim: true });
    frame.render_widget(detail_widget, right[1]);
}

pub(crate) fn draw_check_view(
    frame: &mut Frame,
    area: Rect,
    report: &CheckReport,
    state: &mut CheckTuiState,
) {
    let outer = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(8),
            Constraint::Length(1),
        ])
        .split(area);

    let overall_badge = if report.all_passed {
        Span::styled(
            "  PASS",
            Style::default()
                .fg(Color::Green)
                .add_modifier(Modifier::BOLD),
        )
    } else {
        Span::styled(
            format!("  FAIL ({})", report.failed_count),
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
        )
    };
    let ruleset_lbl = match (
        non_empty(&report.ruleset_name),
        non_empty(&report.ruleset_version),
    ) {
        (Some(n), Some(v)) => format!(" | {} v{}", sanitize_term(n), sanitize_term(fmt_version(v))),
        (Some(n), None) => format!(" | {}", sanitize_term(n)),
        (None, Some(v)) => format!(" | v{}", sanitize_term(fmt_version(v))),
        (None, None) => String::new(),
    };
    let filter_tag = if state.failed_only {
        " | failed-only"
    } else {
        ""
    };
    let header = Paragraph::new(Line::from(vec![
        Span::styled(
            " dataslice check ",
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(format!(
            "{}{}  [{}/{} passed | sort: {}{}]",
            sanitize_term(&report.path),
            ruleset_lbl,
            report.passed_count,
            report.results.len(),
            state.sort.label(),
            filter_tag,
        )),
        overall_badge,
    ]))
    .block(Block::default().borders(Borders::ALL));
    frame.render_widget(header, outer[0]);

    draw_check_body(frame, outer[1], report, state);

    // Footer
    let footer_line = if state.searching {
        Line::from(vec![
            Span::styled(" search: /", Style::default().fg(Color::Yellow)),
            Span::raw(format!("{}▏", sanitize_term(&state.search))),
            Span::styled(
                "   (Enter keep, Esc clear)",
                Style::default().fg(Color::DarkGray),
            ),
        ])
    } else {
        Line::from(vec![
            Span::styled(" Tab/h/l ", Style::default().fg(Color::Cyan)),
            Span::raw("pane  "),
            Span::styled(" ↑/↓ j/k ", Style::default().fg(Color::Cyan)),
            Span::raw("move  "),
            Span::styled(" / ", Style::default().fg(Color::Cyan)),
            Span::raw("search  "),
            Span::styled(" f ", Style::default().fg(Color::Cyan)),
            Span::raw("failed-only  "),
            Span::styled(" s ", Style::default().fg(Color::Cyan)),
            Span::raw("sort  "),
            Span::styled(" r ", Style::default().fg(Color::Cyan)),
            Span::raw("reset  "),
            Span::styled(" q ", Style::default().fg(Color::Cyan)),
            Span::raw("quit"),
        ])
    };
    frame.render_widget(Paragraph::new(footer_line), outer[2]);
}

pub fn ensure_tty() -> Result<()> {
    use std::io::IsTerminal;
    if !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal() {
        anyhow::bail!("--tui requires an interactive terminal (TTY)");
    }
    Ok(())
}

pub fn run_check_tui(report: &CheckReport) -> Result<()> {
    ensure_tty()?;
    let mut terminal =
        ratatui::try_init().map_err(|e| anyhow::anyhow!("failed to initialize terminal: {e}"))?;
    let res = run_check_tui_loop(&mut terminal, report);
    ratatui::restore();
    res
}

fn run_check_tui_loop(terminal: &mut ratatui::DefaultTerminal, report: &CheckReport) -> Result<()> {
    let mut state = CheckTuiState::new(report);
    loop {
        terminal.draw(|frame| {
            let area = frame.area();
            draw_check_view(frame, area, report, &mut state);
        })?;

        if event::poll(Duration::from_millis(200))? {
            if let Event::Key(key) = event::read()? {
                if state.handle_key(key, report) {
                    break;
                }
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Tabbed Evidence Dossier TUI (`dataslice evidence --tui`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EvidenceTab {
    Check,
    Profile,
    Diff,
    Corr,
}

impl EvidenceTab {
    fn title(self) -> &'static str {
        match self {
            Self::Check => "DQ Pillars",
            Self::Profile => "Profile",
            Self::Diff => "Diff",
            Self::Corr => "Corr",
        }
    }
}

pub(crate) struct EvidenceTuiState {
    pub tabs: Vec<EvidenceTab>,
    pub active_tab: usize,
    pub check: CheckTuiState,
    pub profile_list: ListState,
    pub diff_list: ListState,
    pub corr_list: ListState,
}

impl EvidenceTuiState {
    pub fn new(evidence: &EvidenceReport) -> Self {
        let mut tabs = vec![EvidenceTab::Check, EvidenceTab::Profile];
        if evidence.diff.is_some() {
            tabs.push(EvidenceTab::Diff);
        }
        if evidence.corr.is_some() {
            tabs.push(EvidenceTab::Corr);
        }
        let mut profile_list = ListState::default();
        profile_list.select((!evidence.profile.column_profiles.is_empty()).then_some(0));
        let mut diff_list = ListState::default();
        let diff_len = evidence
            .diff
            .as_ref()
            .map_or(0, |d| d.numeric_drifts.len() + d.category_drifts.len());
        diff_list.select((diff_len > 0).then_some(0));
        let mut corr_list = ListState::default();
        let corr_len = evidence.corr.as_ref().map_or(0, |c| c.top_pairs.len());
        corr_list.select((corr_len > 0).then_some(0));
        Self {
            tabs,
            active_tab: 0,
            check: CheckTuiState::new(&evidence.check),
            profile_list,
            diff_list,
            corr_list,
        }
    }

    pub fn current_tab(&self) -> EvidenceTab {
        self.tabs[self.active_tab]
    }

    pub fn handle_key(
        &mut self,
        key: crossterm::event::KeyEvent,
        evidence: &EvidenceReport,
    ) -> bool {
        if key.kind != KeyEventKind::Press {
            return false;
        }
        if is_ctrl_c(&key) {
            return true;
        }
        let check_searching = self.current_tab() == EvidenceTab::Check && self.check.searching;
        if !check_searching {
            match key.code {
                KeyCode::Char(c @ '1'..='4') => {
                    let idx = (c as usize) - ('1' as usize);
                    if idx < self.tabs.len() {
                        self.active_tab = idx;
                    }
                    return false;
                }
                KeyCode::Char(']') => {
                    self.active_tab = (self.active_tab + 1) % self.tabs.len();
                    return false;
                }
                KeyCode::Char('[') => {
                    self.active_tab = if self.active_tab == 0 {
                        self.tabs.len() - 1
                    } else {
                        self.active_tab - 1
                    };
                    return false;
                }
                _ => {}
            }
        }

        match self.current_tab() {
            EvidenceTab::Check => self.check.handle_key(key, &evidence.check),
            EvidenceTab::Profile => {
                let len = evidence.profile.column_profiles.len();
                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => true,
                    KeyCode::Down | KeyCode::Char('j') if len > 0 => {
                        let next = self.profile_list.selected().map_or(0, |i| (i + 1) % len);
                        self.profile_list.select(Some(next));
                        false
                    }
                    KeyCode::Up | KeyCode::Char('k') if len > 0 => {
                        let prev = self.profile_list.selected().map_or(0, |i| {
                            if i == 0 {
                                len - 1
                            } else {
                                i - 1
                            }
                        });
                        self.profile_list.select(Some(prev));
                        false
                    }
                    _ => false,
                }
            }
            EvidenceTab::Diff => {
                let len = evidence
                    .diff
                    .as_ref()
                    .map_or(0, |d| d.numeric_drifts.len() + d.category_drifts.len());
                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => true,
                    KeyCode::Down | KeyCode::Char('j') if len > 0 => {
                        let next = self.diff_list.selected().map_or(0, |i| (i + 1) % len);
                        self.diff_list.select(Some(next));
                        false
                    }
                    KeyCode::Up | KeyCode::Char('k') if len > 0 => {
                        let prev = self.diff_list.selected().map_or(0, |i| {
                            if i == 0 {
                                len - 1
                            } else {
                                i - 1
                            }
                        });
                        self.diff_list.select(Some(prev));
                        false
                    }
                    _ => false,
                }
            }
            EvidenceTab::Corr => {
                let len = evidence.corr.as_ref().map_or(0, |c| c.top_pairs.len());
                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => true,
                    KeyCode::Down | KeyCode::Char('j') if len > 0 => {
                        let next = self.corr_list.selected().map_or(0, |i| (i + 1) % len);
                        self.corr_list.select(Some(next));
                        false
                    }
                    KeyCode::Up | KeyCode::Char('k') if len > 0 => {
                        let prev = self.corr_list.selected().map_or(0, |i| {
                            if i == 0 {
                                len - 1
                            } else {
                                i - 1
                            }
                        });
                        self.corr_list.select(Some(prev));
                        false
                    }
                    _ => false,
                }
            }
        }
    }
}

pub(crate) fn draw_evidence_view(
    frame: &mut Frame,
    area: Rect,
    evidence: &EvidenceReport,
    state: &mut EvidenceTuiState,
) {
    let outer = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(8),
            Constraint::Length(1),
        ])
        .split(area);

    let mut header_spans = vec![Span::styled(
        " dataslice evidence ",
        Style::default()
            .fg(Color::Cyan)
            .add_modifier(Modifier::BOLD),
    )];
    for (i, tab) in state.tabs.iter().enumerate() {
        let lbl = format!("{} {}", i + 1, tab.title());
        if i == state.active_tab {
            header_spans.push(Span::styled(
                format!(" [{lbl}] "),
                Style::default()
                    .bg(Color::Blue)
                    .fg(Color::White)
                    .add_modifier(Modifier::BOLD),
            ));
        } else {
            header_spans.push(Span::raw(format!("  {lbl}  ")));
        }
    }
    frame.render_widget(
        Paragraph::new(Line::from(header_spans)).block(Block::default().borders(Borders::ALL)),
        outer[0],
    );

    match state.current_tab() {
        EvidenceTab::Check => {
            draw_check_body(frame, outer[1], &evidence.check, &mut state.check);
        }
        EvidenceTab::Profile => {
            let body = Layout::default()
                .direction(Direction::Horizontal)
                .constraints([Constraint::Percentage(40), Constraint::Percentage(60)])
                .split(outer[1]);
            let items: Vec<ListItem> = evidence
                .profile
                .column_profiles
                .iter()
                .map(|c| {
                    ListItem::new(Line::from(format!(
                        "{}  ({})  nulls: {:.1}%",
                        sanitize_term(&c.name),
                        sanitize_term(&c.dtype),
                        c.null_pct
                    )))
                })
                .collect();
            let list = List::new(items)
                .block(
                    Block::default()
                        .title(format!(
                            " Profile Columns ({}) ",
                            evidence.profile.column_profiles.len()
                        ))
                        .borders(Borders::ALL)
                        .border_style(Style::default().fg(Color::Cyan)),
                )
                .highlight_style(
                    Style::default()
                        .bg(Color::Blue)
                        .fg(Color::White)
                        .add_modifier(Modifier::BOLD),
                )
                .highlight_symbol("▸ ");
            frame.render_stateful_widget(list, body[0], &mut state.profile_list);

            let detail_lines = state
                .profile_list
                .selected()
                .and_then(|i| evidence.profile.column_profiles.get(i))
                .map_or_else(
                    || vec![Line::from("No columns.")],
                    |c| {
                        let mut ls = vec![
                            Line::from(format!("Column: {}", sanitize_term(&c.name))),
                            Line::from(format!("Type:   {}", sanitize_term(&c.dtype))),
                            Line::from(format!("Nulls:  {} ({:.2}%)", c.null_count, c.null_pct)),
                        ];
                        if let Some(n) = &c.numeric {
                            ls.push(Line::from(format!(
                                "Mean: {}  Std: {}",
                                fmt_opt(n.mean),
                                fmt_opt(n.std)
                            )));
                            ls.push(Line::from(format!(
                                "Min: {}  p50: {}  p99: {}  Max: {}",
                                fmt_opt(n.min),
                                fmt_opt(n.p50),
                                fmt_opt(n.p99),
                                fmt_opt(n.max)
                            )));
                            ls.push(Line::from(format!(
                                "ES95↓: {}  ES99↓: {}  Skew: {}",
                                fmt_opt(n.es_95_low),
                                fmt_opt(n.es_99_low),
                                fmt_opt(n.skewness)
                            )));
                        }
                        if let Some(cat) = &c.categorical {
                            ls.push(Line::from(format!(
                                "Distinct: {}{}  Whitespace: {}",
                                cat.distinct_count,
                                if cat.distinct_capped { "+" } else { "" },
                                cat.whitespace_count
                            )));
                            for tv in cat.top_values.iter().take(5) {
                                ls.push(Line::from(format!(
                                    "  {} — {} ({:.1}%)",
                                    sanitize_term(&tv.value),
                                    tv.count,
                                    tv.pct
                                )));
                            }
                        }
                        if let Some(t) = &c.temporal {
                            ls.push(Line::from(format!(
                                "Range: {} -> {}",
                                sanitize_term(t.min_date.as_deref().unwrap_or("-")),
                                sanitize_term(t.max_date.as_deref().unwrap_or("-"))
                            )));
                            ls.push(Line::from(format!(
                                "Distinct days: {}  Span: {}  Missing: {} ({} wkdays)",
                                t.distinct_days,
                                t.span_days.unwrap_or(0),
                                t.missing_days.unwrap_or(0),
                                t.missing_weekdays.unwrap_or(0)
                            )));
                        }
                        if !c.warnings.is_empty() {
                            ls.push(Line::from(""));
                            for w in &c.warnings {
                                ls.push(Line::from(Span::styled(
                                    format!("! {}", sanitize_term(w)),
                                    Style::default().fg(Color::Yellow),
                                )));
                            }
                        }
                        ls
                    },
                );
            frame.render_widget(
                Paragraph::new(detail_lines)
                    .block(
                        Block::default()
                            .title(" Column Details ")
                            .borders(Borders::ALL),
                    )
                    .wrap(Wrap { trim: true }),
                body[1],
            );
        }
        EvidenceTab::Diff => {
            if let Some(diff) = &evidence.diff {
                let body = Layout::default()
                    .direction(Direction::Horizontal)
                    .constraints([Constraint::Percentage(45), Constraint::Percentage(55)])
                    .split(outer[1]);
                let mut items: Vec<ListItem> = Vec::new();
                for d in &diff.numeric_drifts {
                    items.push(ListItem::new(format!(
                        "[num] {}  PSI {}  KS {}",
                        sanitize_term(&d.column),
                        fmt_opt(d.psi),
                        fmt_opt(d.ks)
                    )));
                }
                for c in &diff.category_drifts {
                    items.push(ListItem::new(format!(
                        "[cat] {}  max Δ {:.1}pp",
                        sanitize_term(&c.column),
                        c.max_share_delta_pct
                    )));
                }
                let list = List::new(items)
                    .block(
                        Block::default()
                            .title(format!(
                                " Drift ({} → {} rows) ",
                                diff.left_rows, diff.right_rows
                            ))
                            .borders(Borders::ALL)
                            .border_style(Style::default().fg(Color::Cyan)),
                    )
                    .highlight_style(
                        Style::default()
                            .bg(Color::Blue)
                            .fg(Color::White)
                            .add_modifier(Modifier::BOLD),
                    )
                    .highlight_symbol("▸ ");
                frame.render_stateful_widget(list, body[0], &mut state.diff_list);

                let detail_lines = state
                    .diff_list
                    .selected()
                    .map(|idx| {
                        let n_num = diff.numeric_drifts.len();
                        if idx < n_num {
                            let d = &diff.numeric_drifts[idx];
                            let mut ls = vec![
                                Line::from(format!("Numeric: {}", sanitize_term(&d.column))),
                                Line::from(format!(
                                    "p50: {} -> {}   p99: {} -> {}",
                                    fmt_opt(d.left_p50),
                                    fmt_opt(d.right_p50),
                                    fmt_opt(d.left_p99),
                                    fmt_opt(d.right_p99)
                                )),
                                Line::from(format!(
                                    "PSI: {}   KS: {}   Null Δ: {:+.2}pp",
                                    fmt_opt(d.psi),
                                    fmt_opt(d.ks),
                                    d.null_pct_delta
                                )),
                            ];
                            for f in &d.flags {
                                ls.push(Line::from(Span::styled(
                                    format!("! {}", sanitize_term(f)),
                                    Style::default().fg(Color::Yellow),
                                )));
                            }
                            ls
                        } else if let Some(c) = diff.category_drifts.get(idx - n_num) {
                            vec![
                                Line::from(format!("Category: {}", sanitize_term(&c.column))),
                                Line::from(format!(
                                    "Distinct: {} -> {}",
                                    c.left_distinct, c.right_distinct
                                )),
                                Line::from(format!("Max share Δ: {:.2}pp", c.max_share_delta_pct)),
                            ]
                        } else {
                            vec![Line::from("No drift items.")]
                        }
                    })
                    .unwrap_or_else(|| vec![Line::from("No drift items.")]);
                frame.render_widget(
                    Paragraph::new(detail_lines)
                        .block(
                            Block::default()
                                .title(" Drift Details ")
                                .borders(Borders::ALL),
                        )
                        .wrap(Wrap { trim: true }),
                    body[1],
                );
            }
        }
        EvidenceTab::Corr => {
            if let Some(corr) = &evidence.corr {
                let items: Vec<ListItem> = corr
                    .top_pairs
                    .iter()
                    .map(|p| {
                        ListItem::new(format!(
                            "{}  ×  {}   {:+.4}  (n={})",
                            sanitize_term(&p.col_a),
                            sanitize_term(&p.col_b),
                            p.r,
                            p.n
                        ))
                    })
                    .collect();
                let list = List::new(items)
                    .block(
                        Block::default()
                            .title(format!(
                                " Top Correlated Pairs ({}, {} cols) ",
                                corr.method.as_str(),
                                corr.columns.len()
                            ))
                            .borders(Borders::ALL)
                            .border_style(Style::default().fg(Color::Cyan)),
                    )
                    .highlight_style(
                        Style::default()
                            .bg(Color::Blue)
                            .fg(Color::White)
                            .add_modifier(Modifier::BOLD),
                    )
                    .highlight_symbol("▸ ");
                frame.render_stateful_widget(list, outer[1], &mut state.corr_list);
            }
        }
    }

    let footer = if state.current_tab() == EvidenceTab::Check && state.check.searching {
        Line::from(vec![
            Span::styled(" search: /", Style::default().fg(Color::Yellow)),
            Span::raw(format!("{}▏", sanitize_term(&state.check.search))),
            Span::styled(
                "   (Enter keep, Esc clear)",
                Style::default().fg(Color::DarkGray),
            ),
        ])
    } else {
        let tab_hint = format!(" 1-{}/[/] ", state.tabs.len());
        Line::from(vec![
            Span::styled(tab_hint, Style::default().fg(Color::Cyan)),
            Span::raw("tab  "),
            Span::styled(" ↑/↓ j/k ", Style::default().fg(Color::Cyan)),
            Span::raw("move  "),
            Span::styled(" Tab ", Style::default().fg(Color::Cyan)),
            Span::raw("pane  "),
            Span::styled(" / f s r ", Style::default().fg(Color::Cyan)),
            Span::raw("check filters  "),
            Span::styled(" q ", Style::default().fg(Color::Cyan)),
            Span::raw("quit"),
        ])
    };
    frame.render_widget(Paragraph::new(footer), outer[2]);
}

pub fn run_evidence_tui(evidence: &EvidenceReport) -> Result<()> {
    ensure_tty()?;
    let mut terminal =
        ratatui::try_init().map_err(|e| anyhow::anyhow!("failed to initialize terminal: {e}"))?;
    let mut state = EvidenceTuiState::new(evidence);
    let res = (|| -> Result<()> {
        loop {
            terminal.draw(|frame| {
                let area = frame.area();
                draw_evidence_view(frame, area, evidence, &mut state);
            })?;
            if event::poll(Duration::from_millis(200))? {
                if let Event::Key(key) = event::read()? {
                    if state.handle_key(key, evidence) {
                        break;
                    }
                }
            }
        }
        Ok(())
    })();
    ratatui::restore();
    res
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::KeyEvent;
    use dataslice_core::check::RuleResult;

    fn sample_check_report() -> CheckReport {
        CheckReport {
            path: "trades.parquet".to_string(),
            ruleset_name: Some("Credit IRB".to_string()),
            ruleset_version: Some("1.0".to_string()),
            ruleset_description: None,
            rows: 100,
            passed_count: 2,
            failed_count: 2,
            all_passed: false,
            dimensions: vec![],
            results: vec![
                RuleResult {
                    column: "trade_id".to_string(),
                    check: "unique".to_string(),
                    dimension: DqDimension::Uniqueness,
                    severity: Severity::Critical,
                    rationale: Some("Primary key must be unique".to_string()),
                    evaluated_rows: None,
                    passed: true,
                    detail: "all unique".to_string(),
                    samples: vec![],
                },
                RuleResult {
                    column: "lgd".to_string(),
                    check: "max <= 1".to_string(),
                    dimension: DqDimension::Accuracy,
                    severity: Severity::High,
                    rationale: Some("Loss Given Default in [0, 1]".to_string()),
                    evaluated_rows: Some(40),
                    passed: false,
                    detail: "actual max 1.5".to_string(),
                    samples: vec!["1.5".to_string()],
                },
                RuleResult {
                    column: "segment".to_string(),
                    check: "allowed_values".to_string(),
                    dimension: DqDimension::Validity,
                    severity: Severity::Medium,
                    rationale: None,
                    evaluated_rows: None,
                    passed: false,
                    detail: "disallowed value".to_string(),
                    samples: vec!["BAD".to_string()],
                },
                RuleResult {
                    column: "as_of_date".to_string(),
                    check: "max_age_days <= 3".to_string(),
                    dimension: DqDimension::Timeliness,
                    severity: Severity::Critical,
                    rationale: None,
                    evaluated_rows: None,
                    passed: true,
                    detail: "0 days old".to_string(),
                    samples: vec![],
                },
            ],
        }
    }

    #[test]
    fn check_tui_pillars_filter_sort_and_search() {
        let report = sample_check_report();
        let mut st = CheckTuiState::new(&report);

        assert_eq!(st.pillars.len(), 8);
        assert_eq!(st.pillars[0].dimension, None);
        assert_eq!(st.pillars[0].passed, 2);
        assert_eq!(st.pillars[0].failed, 2);
        assert_eq!(st.pillars[0].worst_fail_severity, Some(Severity::High));
        assert_eq!(st.visible_rules.len(), 4);

        st.handle_key(KeyEvent::from(KeyCode::Char('f')), &report);
        assert!(st.failed_only);
        assert_eq!(st.visible_rules, vec![1, 2]);

        st.handle_key(KeyEvent::from(KeyCode::Char('s')), &report);
        assert_eq!(st.sort, CheckSort::SeverityDesc);
        assert_eq!(st.visible_rules, vec![1, 2]);

        st.handle_key(KeyEvent::from(KeyCode::Char('/')), &report);
        for c in ['L', 'G', 'D'] {
            st.handle_key(KeyEvent::from(KeyCode::Char(c)), &report);
        }
        st.handle_key(KeyEvent::from(KeyCode::Enter), &report);
        assert_eq!(st.visible_rules, vec![1]);

        st.handle_key(KeyEvent::from(KeyCode::Char('r')), &report);
        assert!(!st.failed_only);
        assert_eq!(st.sort, CheckSort::Default);
        assert!(st.search.is_empty());
        assert_eq!(st.visible_rules.len(), 4);

        st.handle_key(KeyEvent::from(KeyCode::Down), &report);
        st.handle_key(KeyEvent::from(KeyCode::Down), &report);
        assert_eq!(st.selected_dimension(), Some(DqDimension::Validity));
        assert_eq!(st.visible_rules, vec![2]);

        assert!(st.handle_key(KeyEvent::from(KeyCode::Char('q')), &report));
    }

    #[test]
    fn mini_ratio_bar_never_renders_failing_pillar_full() {
        assert_eq!(mini_ratio_bar(0, 0, 8), "········");
        assert_eq!(mini_ratio_bar(4, 4, 8), "████████");
        assert_eq!(mini_ratio_bar(19, 20, 8), "███████░");
        assert_eq!(mini_ratio_bar(1, 20, 8), "█░░░░░░░");
    }

    #[test]
    fn check_tui_renders_unclipped_80x24_zero_rule_and_sanitizes() {
        use ratatui::backend::TestBackend;
        use ratatui::Terminal;

        let mut report = sample_check_report();
        report.results[1].rationale = Some("Keep LGD bounded\x1b]0;bad\x07 [0, 1]".to_string());
        let mut st = CheckTuiState::new(&report);
        st.handle_key(KeyEvent::from(KeyCode::Char('l')), &report);
        st.handle_key(KeyEvent::from(KeyCode::Down), &report);
        assert_eq!(st.rule_list.selected(), Some(1));

        let mut term = Terminal::new(TestBackend::new(80, 24)).unwrap();
        term.draw(|f| {
            let area = f.area();
            draw_check_view(f, area, &report, &mut st);
        })
        .unwrap();
        let buf = term.backend().buffer();
        let screen: String = (0..buf.area.height)
            .map(|y| {
                (0..buf.area.width)
                    .map(|x| buf[(x, y)].symbol())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(screen.contains("2/4"));
        assert!(screen.contains("HIGH"));
        assert!(screen.contains("Evaluated rows: 40"));
        assert!(screen.contains("Rationale:"));
        assert!(!screen.contains('\x1b'));
        assert!(!screen.contains('\x07'));

        // Active search filter badge shown after Enter, Ctrl+U ignored in search mode.
        st.handle_key(KeyEvent::from(KeyCode::Char('/')), &report);
        st.handle_key(KeyEvent::from(KeyCode::Char('l')), &report);
        st.handle_key(
            KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL),
            &report,
        );
        st.handle_key(KeyEvent::from(KeyCode::Char('g')), &report);
        st.handle_key(KeyEvent::from(KeyCode::Char('d')), &report);
        st.handle_key(KeyEvent::from(KeyCode::Enter), &report);
        assert_eq!(st.search, "lgd");
        term.draw(|f| {
            let area = f.area();
            draw_check_view(f, area, &report, &mut st);
        })
        .unwrap();
        let buf2 = term.backend().buffer();
        let screen2: String = (0..buf2.area.height)
            .map(|y| {
                (0..buf2.area.width)
                    .map(|x| buf2[(x, y)].symbol())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(screen2.contains("[/lgd]"));

        // Reset returns rule_list selection to row 0.
        st.handle_key(KeyEvent::from(KeyCode::Char('r')), &report);
        assert_eq!(st.rule_list.selected(), Some(0));

        // Zero-rule report & tiny 20x6 viewport render without panicking.
        let empty = CheckReport {
            path: "empty.parquet".to_string(),
            ruleset_name: None,
            ruleset_version: None,
            ruleset_description: None,
            rows: 0,
            passed_count: 0,
            failed_count: 0,
            all_passed: true,
            dimensions: vec![],
            results: vec![],
        };
        let mut empty_st = CheckTuiState::new(&empty);
        let mut tiny = Terminal::new(TestBackend::new(20, 6)).unwrap();
        tiny.draw(|f| {
            let area = f.area();
            draw_check_view(f, area, &empty, &mut empty_st);
        })
        .unwrap();
    }
}
