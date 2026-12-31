use crate::fmt::fmt_num as fmt_opt;
use std::time::Duration;

use anyhow::Result;
use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use dataslice_core::diff::DiffReport;
use dataslice_core::profile::{ColumnKind, ColumnProfile, ProfileReport};
use ratatui::{
    layout::{Constraint, Direction, Layout},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{
        Bar, BarChart, BarGroup, Block, Borders, List, ListItem, ListState, Paragraph, Wrap,
    },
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
