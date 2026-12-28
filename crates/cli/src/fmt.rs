/// Shared compact numeric formatting across CLI table, Markdown, HTML, and TUI views.
pub fn fmt_num(v: Option<f64>) -> String {
    match v {
        None => "-".to_string(),
        Some(x) => {
            let ax = x.abs();
            if ax == 0.0 {
                "0".to_string()
            } else if ax >= 1_000_000.0 || ax < 0.001 {
                format!("{x:.3e}")
            } else if ax >= 100.0 {
                format!("{x:.1}")
            } else {
                format!("{x:.4}")
            }
        }
    }
}
