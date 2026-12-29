pub mod arrow_ext;
pub mod check;
pub mod corr;
pub mod diff;
pub mod gen;
pub mod io;
pub mod join;
pub mod profile;
pub mod provenance;
pub mod stats;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("arrow error: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),

    #[error("parquet error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),

    #[error("failed to parse rules JSON: {0}")]
    RulesParse(#[from] serde_json::Error),

    #[error("invalid rule: {0}")]
    InvalidRule(String),

    #[error("unsupported file format: {0}")]
    UnsupportedFormat(String),

    #[error("column not found: {0}")]
    ColumnNotFound(String),
}

pub type Result<T> = std::result::Result<T, Error>;
