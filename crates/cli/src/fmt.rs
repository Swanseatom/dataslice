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

/// Return trimmed non-empty text from an optional string.
pub fn non_empty(opt: &Option<String>) -> Option<&str> {
    opt.as_deref().map(str::trim).filter(|s| !s.is_empty())
}

/// Normalize a ruleset version string for display without double-prefixing `vv1.0`.
pub fn fmt_version(v: &str) -> &str {
    let bytes = v.as_bytes();
    if bytes.len() >= 2 && matches!(bytes[0], b'v' | b'V') && bytes[1].is_ascii_digit() {
        &v[1..]
    } else {
        v
    }
}

/// Return `true` for rule check names whose `detail` string already embeds sample values
/// (`allowed_values`, `no_whitespace`, `pattern /.../`), optionally followed by a ` [when ...]` suffix.
pub fn detail_has_inline_samples(check: &str) -> bool {
    let base = check.split(" [").next().unwrap_or(check);
    matches!(base, "allowed_values" | "no_whitespace") || base.starts_with("pattern /")
}

/// Sanitize untrusted text for terminal output: collapse newlines/tabs to spaces and strip
/// C0/C1 control characters (including ANSI/OSC escape sequences).
pub fn sanitize_term(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\n' | '\r' | '\t' => out.push(' '),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out
}
