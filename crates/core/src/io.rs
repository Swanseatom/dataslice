use std::fs::File;
use std::io::{Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;

use arrow::array::{RecordBatch, RecordBatchReader};
use arrow_csv::reader::{Format as CsvFormat, ReaderBuilder as CsvReaderBuilder};
use arrow_schema::SchemaRef;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;

use crate::{Error, Result};

const DEFAULT_BATCH_SIZE: usize = 65_536;
const CSV_INFER_MAX_RECORDS: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileFormat {
    Parquet,
    Csv,
}

impl FileFormat {
    pub fn from_path(path: &Path) -> Result<Self> {
        match path
            .extension()
            .and_then(|e| e.to_str())
            .map(|s| s.to_ascii_lowercase())
            .as_deref()
        {
            Some("parquet") | Some("pq") => Ok(Self::Parquet),
            Some("csv") => Ok(Self::Csv),
            _ => Err(Error::UnsupportedFormat(path.display().to_string())),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Csv => "csv",
        }
    }
}

pub struct BatchStream {
    pub format: FileFormat,
    pub schema: SchemaRef,
    iter: Box<dyn Iterator<Item = Result<RecordBatch>>>,
}

impl Iterator for BatchStream {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.iter.next()
    }
}

/// Estimate uncompressed memory needed to hold numeric columns (in bytes).
///
/// For Parquet files this inspects only the footer metadata (`num_rows * num_numeric_cols * 8`),
/// avoiding reading any data pages. For CSV files it falls back to on-disk file size.
pub fn estimate_numeric_memory_bytes(path: &Path) -> Option<u64> {
    let format = FileFormat::from_path(path).ok()?;
    match format {
        FileFormat::Parquet => {
            let file = File::open(path).ok()?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(file).ok()?;
            let num_rows = builder.metadata().file_metadata().num_rows().max(0) as u64;
            let num_numeric_cols = builder
                .schema()
                .fields()
                .iter()
                .filter(|f| crate::arrow_ext::is_numeric(f.data_type()))
                .count() as u64;
            Some(num_rows.saturating_mul(num_numeric_cols).saturating_mul(8))
        }
        FileFormat::Csv => std::fs::metadata(path).ok().map(|m| m.len()),
    }
}

/// Open a Parquet or CSV file as a streaming iterator of Arrow `RecordBatch`es.
pub fn open_batches(path: &Path) -> Result<BatchStream> {
    let format = FileFormat::from_path(path)?;
    match format {
        FileFormat::Parquet => open_parquet(path, None),
        FileFormat::Csv => open_csv(path, None),
    }
}

/// Open a Parquet or CSV file projecting only the requested column names.
///
/// For Parquet files this uses column projection pushdown so unused columns
/// are never decoded from disk. Unknown column names are silently ignored.
pub fn open_batches_projected(path: &Path, columns: &[&str]) -> Result<BatchStream> {
    let format = FileFormat::from_path(path)?;
    match format {
        FileFormat::Parquet => open_parquet(path, Some(columns)),
        FileFormat::Csv => open_csv(path, Some(columns)),
    }
}

fn open_parquet(path: &Path, columns: Option<&[&str]>) -> Result<BatchStream> {
    let file = File::open(path)?;
    let mut builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    if let Some(cols) = columns {
        let arrow_schema = builder.schema().clone();
        let mut indices: Vec<usize> = cols
            .iter()
            .filter_map(|name| arrow_schema.index_of(name).ok())
            .collect();
        indices.sort_unstable();
        indices.dedup();
        let mask = ProjectionMask::roots(builder.parquet_schema(), indices);
        builder = builder.with_projection(mask);
    }
    let reader = builder.with_batch_size(DEFAULT_BATCH_SIZE).build()?;
    let schema = reader.schema();
    let iter = reader.map(|r| r.map_err(Error::from));
    Ok(BatchStream {
        format: FileFormat::Parquet,
        schema,
        iter: Box::new(iter),
    })
}

fn open_csv(path: &Path, columns: Option<&[&str]>) -> Result<BatchStream> {
    let mut file = File::open(path)?;
    let csv_format = CsvFormat::default().with_header(true);
    let (schema, _) = csv_format.infer_schema(&mut file, Some(CSV_INFER_MAX_RECORDS))?;
    file.seek(SeekFrom::Start(0))?;
    let schema = Arc::new(schema);
    let mut builder = CsvReaderBuilder::new(schema.clone())
        .with_header(true)
        .with_batch_size(DEFAULT_BATCH_SIZE);
    if let Some(cols) = columns {
        let mut indices: Vec<usize> = cols
            .iter()
            .filter_map(|name| schema.index_of(name).ok())
            .collect();
        indices.sort_unstable();
        indices.dedup();
        builder = builder.with_projection(indices);
    }
    let reader = builder.build(file)?;
    let out_schema = reader.schema();
    let iter = reader.map(|r| r.map_err(Error::from));
    Ok(BatchStream {
        format: FileFormat::Csv,
        schema: out_schema,
        iter: Box::new(iter),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::ArrowWriter;
    use std::io::Write;

    #[test]
    fn detects_supported_formats() {
        assert_eq!(
            FileFormat::from_path(Path::new("data/trades.parquet")).unwrap(),
            FileFormat::Parquet
        );
        assert_eq!(
            FileFormat::from_path(Path::new("data/trades.CSV")).unwrap(),
            FileFormat::Csv
        );
        assert!(FileFormat::from_path(Path::new("data/trades.xlsx")).is_err());
    }

    #[test]
    fn reads_parquet_batches() {
        let dir = std::env::temp_dir();
        let path = dir.join("dataslice_test_io.parquet");

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Float64, true),
            Field::new("tag", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Float64Array::from(vec![Some(1.5), None, Some(3.5)])),
                Arc::new(StringArray::from(vec![Some("a"), Some("b"), None])),
            ],
        )
        .unwrap();

        let file = File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let stream = open_batches(&path).unwrap();
        assert_eq!(stream.format, FileFormat::Parquet);
        let batches: Vec<_> = stream.collect::<Result<Vec<_>>>().unwrap();
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 3);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn reads_csv_batches() {
        let dir = std::env::temp_dir();
        let path = dir.join("dataslice_test_io.csv");

        let mut file = File::create(&path).unwrap();
        writeln!(file, "id,val,tag").unwrap();
        writeln!(file, "1,1.5,a").unwrap();
        writeln!(file, "2,,b").unwrap();
        writeln!(file, "3,3.5,").unwrap();
        drop(file);

        let stream = open_batches(&path).unwrap();
        assert_eq!(stream.format, FileFormat::Csv);
        assert_eq!(stream.schema.fields().len(), 3);
        let batches: Vec<_> = stream.collect::<Result<Vec<_>>>().unwrap();
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 3);

        let _ = std::fs::remove_file(&path);
    }
}
