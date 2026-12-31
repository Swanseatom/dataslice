use std::fs::File;
use std::io::{BufReader, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;

use arrow::array::{RecordBatch, RecordBatchReader};
use arrow_csv::reader::{Format as CsvFormat, ReaderBuilder as CsvReaderBuilder};
use arrow_ipc::reader::{FileReader as IpcFileReader, StreamReader as IpcStreamReader};
use arrow_json::reader::infer_json_schema_from_seekable;
use arrow_json::ReaderBuilder as JsonReaderBuilder;
use arrow_schema::SchemaRef;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;

use crate::{Error, Result};

const DEFAULT_BATCH_SIZE: usize = 65_536;
const CSV_INFER_MAX_RECORDS: usize = 10_000;
const JSONL_INFER_MAX_RECORDS: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileFormat {
    Parquet,
    Csv,
    ArrowIpc,
    Jsonl,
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
            Some("arrow") | Some("ipc") | Some("feather") => Ok(Self::ArrowIpc),
            Some("jsonl") | Some("ndjson") => Ok(Self::Jsonl),
            _ => Err(Error::UnsupportedFormat(path.display().to_string())),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Csv => "csv",
            Self::ArrowIpc => "arrow_ipc",
            Self::Jsonl => "jsonl",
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
/// avoiding reading any data pages. For CSV, Arrow IPC, and JSONL files it falls back to on-disk
/// file size.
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
        FileFormat::Csv | FileFormat::ArrowIpc | FileFormat::Jsonl => {
            std::fs::metadata(path).ok().map(|m| m.len())
        }
    }
}

/// Open a Parquet, CSV, Arrow IPC, or JSONL/NDJSON file as a streaming iterator of Arrow `RecordBatch`es.
pub fn open_batches(path: &Path) -> Result<BatchStream> {
    let format = FileFormat::from_path(path)?;
    match format {
        FileFormat::Parquet => open_parquet(path, None),
        FileFormat::Csv => open_csv(path, None),
        FileFormat::ArrowIpc => open_arrow_ipc(path, None),
        FileFormat::Jsonl => open_jsonl(path, None),
    }
}

/// Open a Parquet, CSV, Arrow IPC, or JSONL/NDJSON file projecting only the requested column names.
///
/// For Parquet and Arrow IPC files this uses native column projection so unused columns
/// are never decoded. Unknown column names are silently ignored.
pub fn open_batches_projected(path: &Path, columns: &[&str]) -> Result<BatchStream> {
    let format = FileFormat::from_path(path)?;
    match format {
        FileFormat::Parquet => open_parquet(path, Some(columns)),
        FileFormat::Csv => open_csv(path, Some(columns)),
        FileFormat::ArrowIpc => open_arrow_ipc(path, Some(columns)),
        FileFormat::Jsonl => open_jsonl(path, Some(columns)),
    }
}

fn projection_indices(schema: &SchemaRef, columns: &[&str]) -> Vec<usize> {
    let mut indices: Vec<usize> = columns
        .iter()
        .filter_map(|name| schema.index_of(name).ok())
        .collect();
    indices.sort_unstable();
    indices.dedup();
    indices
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

fn open_arrow_ipc(path: &Path, columns: Option<&[&str]>) -> Result<BatchStream> {
    use std::io::Read;

    let mut file = File::open(path)?;
    let mut header = [0u8; 6];
    let mut header_len = 0usize;
    while header_len < header.len() {
        match file.read(&mut header[header_len..])? {
            0 => break,
            n => header_len += n,
        }
    }
    file.seek(SeekFrom::Start(0))?;

    if header_len == 6 && &header == b"ARROW1" {
        if let Some(cols) = columns {
            let base_schema = IpcFileReader::try_new_buffered(&mut file, None)?.schema();
            let indices = projection_indices(&base_schema, cols);
            file.seek(SeekFrom::Start(0))?;
            let proj_reader = IpcFileReader::try_new_buffered(file, Some(indices))?;
            let out_schema = proj_reader.schema();
            return Ok(BatchStream {
                format: FileFormat::ArrowIpc,
                schema: out_schema,
                iter: Box::new(proj_reader.map(|r| r.map_err(Error::from))),
            });
        }
        let reader = IpcFileReader::try_new_buffered(file, None)?;
        let out_schema = reader.schema();
        return Ok(BatchStream {
            format: FileFormat::ArrowIpc,
            schema: out_schema,
            iter: Box::new(reader.map(|r| r.map_err(Error::from))),
        });
    }

    if header_len >= 4 && &header[..4] == b"FEA1" {
        return Err(Error::Arrow(arrow_schema::ArrowError::ParseError(
            "legacy Feather v1 (FEA1) format is not supported; convert to Arrow IPC / Feather v2"
                .to_string(),
        )));
    }

    // Arrow IPC stream format (no `ARROW1` file header/footer).
    if let Some(cols) = columns {
        let base_schema = IpcStreamReader::try_new_buffered(&mut file, None)?.schema();
        let indices = projection_indices(&base_schema, cols);
        file.seek(SeekFrom::Start(0))?;
        let proj_reader = IpcStreamReader::try_new_buffered(file, Some(indices))?;
        let out_schema = proj_reader.schema();
        return Ok(BatchStream {
            format: FileFormat::ArrowIpc,
            schema: out_schema,
            iter: Box::new(proj_reader.map(|r| r.map_err(Error::from))),
        });
    }
    let stream_reader = IpcStreamReader::try_new_buffered(file, None)?;
    let out_schema = stream_reader.schema();
    Ok(BatchStream {
        format: FileFormat::ArrowIpc,
        schema: out_schema,
        iter: Box::new(stream_reader.map(|r| r.map_err(Error::from))),
    })
}

fn open_jsonl(path: &Path, columns: Option<&[&str]>) -> Result<BatchStream> {
    let file = File::open(path)?;
    let mut buf = BufReader::new(file);
    let (schema, _) = infer_json_schema_from_seekable(&mut buf, Some(JSONL_INFER_MAX_RECORDS))?;
    buf.seek(SeekFrom::Start(0))?;
    let schema = Arc::new(schema);
    let out_schema = match columns {
        Some(cols) => {
            let indices = projection_indices(&schema, cols);
            Arc::new(schema.project(&indices)?)
        }
        None => schema,
    };
    let reader = JsonReaderBuilder::new(out_schema.clone())
        .with_batch_size(DEFAULT_BATCH_SIZE)
        .build(buf)?;

    Ok(BatchStream {
        format: FileFormat::Jsonl,
        schema: out_schema,
        iter: Box::new(reader.map(|r| r.map_err(Error::from))),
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
        assert_eq!(
            FileFormat::from_path(Path::new("data/trades.arrow")).unwrap(),
            FileFormat::ArrowIpc
        );
        assert_eq!(
            FileFormat::from_path(Path::new("data/trades.IPC")).unwrap(),
            FileFormat::ArrowIpc
        );
        assert_eq!(
            FileFormat::from_path(Path::new("data/trades.feather")).unwrap(),
            FileFormat::ArrowIpc
        );
        assert_eq!(
            FileFormat::from_path(Path::new("data/trades.jsonl")).unwrap(),
            FileFormat::Jsonl
        );
        assert_eq!(
            FileFormat::from_path(Path::new("data/trades.NDJSON")).unwrap(),
            FileFormat::Jsonl
        );
        assert!(FileFormat::from_path(Path::new("data/trades.xlsx")).is_err());
    }

    #[test]
    fn reads_arrow_ipc_file_and_stream_with_projection() {
        use arrow_ipc::writer::{FileWriter, StreamWriter};

        let dir = std::env::temp_dir();
        let file_path = dir.join("dataslice_test_io.arrow");
        let stream_path = dir.join("dataslice_test_io_stream.ipc");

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

        {
            let file = File::create(&file_path).unwrap();
            let mut writer = FileWriter::try_new(file, &schema).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        {
            let file = File::create(&stream_path).unwrap();
            let mut writer = StreamWriter::try_new(file, &schema).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }

        for p in [&file_path, &stream_path] {
            let s = open_batches(p).unwrap();
            assert_eq!(s.format, FileFormat::ArrowIpc);
            assert_eq!(s.schema.fields().len(), 3);
            let rows: usize = s
                .collect::<Result<Vec<_>>>()
                .unwrap()
                .iter()
                .map(RecordBatch::num_rows)
                .sum();
            assert_eq!(rows, 3);

            let sp = open_batches_projected(p, &["tag", "id", "missing"]).unwrap();
            assert_eq!(sp.schema.fields().len(), 2);
            let batches: Vec<_> = sp.collect::<Result<Vec<_>>>().unwrap();
            assert_eq!(batches[0].num_columns(), 2);
            assert_eq!(batches[0].num_rows(), 3);

            // Zero-column projection preserves row count (used by `corr` when no numeric cols exist).
            let empty_proj = open_batches_projected(p, &[]).unwrap();
            assert_eq!(empty_proj.schema.fields().len(), 0);
            let ebatches: Vec<_> = empty_proj.collect::<Result<Vec<_>>>().unwrap();
            assert_eq!(ebatches[0].num_columns(), 0);
            assert_eq!(ebatches[0].num_rows(), 3);

            assert!(estimate_numeric_memory_bytes(p).unwrap() > 0);
        }

        // Cross-module round-trip: profile + diff + check on Arrow IPC
        let prof = crate::profile::profile_file(&file_path, None).unwrap();
        assert_eq!(prof.rows, 3);
        let diff = crate::diff::diff_files(&file_path, &stream_path, Some("id"), None).unwrap();
        assert_eq!(diff.left_rows, 3);
        assert_eq!(diff.right_rows, 3);
        assert!(!diff.schema_diff.has_changes);

        let _ = std::fs::remove_file(&file_path);
        let _ = std::fs::remove_file(&stream_path);
    }

    #[test]
    fn reads_compressed_arrow_ipc_and_rejects_corrupt_or_feather_v1() {
        use arrow_ipc::writer::{FileWriter, IpcWriteOptions, StreamWriter};
        use arrow_ipc::CompressionType;

        let dir = std::env::temp_dir();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![10, 20, 30])),
                Arc::new(Float64Array::from(vec![Some(1.0), Some(2.0), None])),
            ],
        )
        .unwrap();

        for (tag, comp) in [
            ("lz4", CompressionType::LZ4_FRAME),
            ("zstd", CompressionType::ZSTD),
        ] {
            let fp = dir.join(format!("dataslice_test_{tag}.feather"));
            let sp = dir.join(format!("dataslice_test_{tag}_stream.ipc"));
            let opts = IpcWriteOptions::default()
                .try_with_compression(Some(comp))
                .unwrap();
            {
                let f = File::create(&fp).unwrap();
                let mut w = FileWriter::try_new_with_options(f, &schema, opts.clone()).unwrap();
                w.write(&batch).unwrap();
                w.finish().unwrap();
            }
            {
                let f = File::create(&sp).unwrap();
                let mut w = StreamWriter::try_new_with_options(f, &schema, opts).unwrap();
                w.write(&batch).unwrap();
                w.finish().unwrap();
            }
            for p in [&fp, &sp] {
                let s = open_batches(p).unwrap();
                let rows: usize = s
                    .collect::<Result<Vec<_>>>()
                    .unwrap()
                    .iter()
                    .map(RecordBatch::num_rows)
                    .sum();
                assert_eq!(rows, 3);
                let proj = open_batches_projected(p, &["val"]).unwrap();
                let pbatches = proj.collect::<Result<Vec<_>>>().unwrap();
                assert_eq!(pbatches[0].num_columns(), 1);
                assert_eq!(pbatches[0].num_rows(), 3);
            }
            let _ = std::fs::remove_file(&fp);
            let _ = std::fs::remove_file(&sp);
        }

        // Truncated ARROW1 file must report FileReader error, not StreamReader's bogus metadata size.
        let trunc_path = dir.join("dataslice_test_trunc.arrow");
        std::fs::write(&trunc_path, b"ARROW1\0\0short").unwrap();
        let err = open_batches(&trunc_path)
            .err()
            .expect("truncated ARROW1 must fail")
            .to_string();
        assert!(
            !err.contains("1330795073"),
            "must not fall back to StreamReader on ARROW1 magic, got: {err}"
        );
        let _ = std::fs::remove_file(&trunc_path);

        // Legacy Feather v1 (`FEA1`) is rejected cleanly.
        let fea1_path = dir.join("dataslice_test_v1.feather");
        std::fs::write(&fea1_path, b"FEA1dummybytes").unwrap();
        let fea_err = open_batches(&fea1_path)
            .err()
            .expect("FEA1 must fail")
            .to_string();
        assert!(
            fea_err.contains("Feather v1"),
            "expected Feather v1 error, got: {fea_err}"
        );
        let _ = std::fs::remove_file(&fea1_path);
    }

    #[test]
    fn reads_jsonl_batches_with_projection_and_roundtrips() {
        let dir = std::env::temp_dir();
        let path = dir.join("dataslice_test_io.jsonl");

        let mut file = File::create(&path).unwrap();
        writeln!(file, r#"{{"id": 1, "val": 1.5, "tag": "a"}}"#).unwrap();
        writeln!(file, r#"{{"id": 2, "val": null, "tag": "b"}}"#).unwrap();
        writeln!(file, r#"{{"id": 3, "val": 3.5, "tag": "c"}}"#).unwrap();
        drop(file);

        let stream = open_batches(&path).unwrap();
        assert_eq!(stream.format, FileFormat::Jsonl);
        assert_eq!(stream.schema.fields().len(), 3);
        let batches: Vec<_> = stream.collect::<Result<Vec<_>>>().unwrap();
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 3);

        let proj = open_batches_projected(&path, &["val", "missing"]).unwrap();
        assert_eq!(proj.schema.fields().len(), 1);
        assert_eq!(proj.schema.field(0).name(), "val");
        let pbatches: Vec<_> = proj.collect::<Result<Vec<_>>>().unwrap();
        assert_eq!(pbatches[0].num_columns(), 1);
        assert_eq!(pbatches[0].num_rows(), 3);

        // Zero-column projection preserves row count.
        let empty_proj = open_batches_projected(&path, &[]).unwrap();
        assert_eq!(empty_proj.schema.fields().len(), 0);
        let ebatches: Vec<_> = empty_proj.collect::<Result<Vec<_>>>().unwrap();
        assert_eq!(ebatches[0].num_columns(), 0);
        assert_eq!(ebatches[0].num_rows(), 3);

        assert!(estimate_numeric_memory_bytes(&path).unwrap() > 0);

        let prof = crate::profile::profile_file(&path, None).unwrap();
        assert_eq!(prof.rows, 3);
        let rules: crate::check::RuleSet =
            serde_json::from_str(r#"{"rules":[{"column":"val","min":1.0,"max":4.0}]}"#).unwrap();
        assert!(crate::check::check_file(&path, &rules).unwrap().all_passed);
        let _ = std::fs::remove_file(&path);

        // Empty JSONL yields 0 batches cleanly.
        let empty_path = dir.join("dataslice_test_empty.jsonl");
        std::fs::write(&empty_path, b"").unwrap();
        let es = open_batches(&empty_path).unwrap();
        assert_eq!(es.collect::<Result<Vec<_>>>().unwrap().len(), 0);
        let _ = std::fs::remove_file(&empty_path);

        // Type drift in an unused column must not break schema-projected JSONL reads.
        let drift_path = dir.join("dataslice_test_jsonl_drift.jsonl");
        {
            let mut df = File::create(&drift_path).unwrap();
            for i in 0..10_005 {
                if i < 10_000 {
                    writeln!(df, r#"{{"id": {i}, "unused": 123}}"#).unwrap();
                } else {
                    writeln!(df, r#"{{"id": {i}, "unused": "now_string"}}"#).unwrap();
                }
            }
        }
        let ds = open_batches_projected(&drift_path, &["id"]).unwrap();
        let drows: usize = ds
            .collect::<Result<Vec<_>>>()
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(drows, 10_005);
        let _ = std::fs::remove_file(&drift_path);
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
