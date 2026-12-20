//! Compare Arrow inference with the official Kernel Parquet handler on identical bytes.

use std::error::Error;
use std::sync::Arc;

use arrow::array::{AsArray, types::Int64Type};
use arrow::datatypes::{DataType as ArrowType, TimeUnit};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::schema::{DataType, StructField, StructType};
use delta_kernel::{Engine, FileMeta};
use delta_kernel_default_engine::DefaultEngineBuilder;
use object_store::{ObjectStoreExt as _, memory::InMemory, path::Path};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{ConvertedType, LogicalType, TimeUnit as ParquetUnit, Type};

const DURATION: &[u8] =
    include_bytes!("../../../crates/arco-uc/tests/fixtures/delta-long/duration-us.parquet");
const TIMESTAMP: &[u8] =
    include_bytes!("../../../crates/arco-uc/tests/fixtures/delta-long/timestamp-us.parquet");

#[tokio::test]
async fn parquet_long_uses_the_file_annotation() -> Result<(), Box<dyn Error>> {
    let store = Arc::new(InMemory::new());
    let engine = DefaultEngineBuilder::new(store.clone()).build();
    let handler = engine.parquet_handler();
    let long = Arc::new(StructType::try_new([StructField::nullable(
        "amount",
        DataType::LONG,
    )])?);

    let mut duration_hint = None;
    for (name, bytes, arrow_type, annotation, kernel_type) in [
        (
            "duration",
            DURATION,
            ArrowType::Duration(TimeUnit::Microsecond),
            ConvertedType::NONE,
            DataType::LONG,
        ),
        (
            "timestamp",
            TIMESTAMP,
            ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            ConvertedType::TIMESTAMP_MICROS,
            DataType::TIMESTAMP,
        ),
    ] {
        let data = Bytes::from_static(bytes);
        let reader = ParquetRecordBatchReaderBuilder::try_new(data.clone())?;
        let column = reader.parquet_schema().column(0);
        assert_eq!(column.physical_type(), Type::INT64);
        assert_eq!(column.converted_type(), annotation);
        let logical_type = (annotation == ConvertedType::TIMESTAMP_MICROS)
            .then(|| LogicalType::timestamp(true, ParquetUnit::MICROS));
        assert_eq!(column.logical_type_ref(), logical_type.as_ref());
        let hint = reader
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .unwrap()
            .iter()
            .find(|kv| kv.key == "ARROW:schema")
            .unwrap()
            .value
            .as_ref()
            .unwrap();
        assert_eq!(duration_hint.get_or_insert_with(|| hint.clone()), hint);
        assert_eq!(reader.schema().field(0).data_type(), &arrow_type);

        store.put(&Path::from(name), data.into()).await?;
        let file = FileMeta::new(
            format!("memory:///{name}").parse()?,
            0,
            bytes.len().try_into()?,
        );
        let footer = handler.read_parquet_footer(&file)?;
        assert_eq!(
            footer.schema.field("amount").unwrap().data_type(),
            &kernel_type
        );
        let batches = handler
            .read_parquet_files(&[file], long.clone(), None)?
            .collect::<Result<Vec<_>, _>>();
        if kernel_type == DataType::LONG {
            let mut batches = batches?;
            assert_eq!(batches.len(), 1);
            let data = ArrowEngineData::try_from_engine_data(batches.pop().unwrap())?;
            let batch: RecordBatch = (*data).into();
            assert_eq!(
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .iter()
                    .collect::<Vec<_>>(),
                [Some(42)]
            );
        } else {
            let error = batches
                .err()
                .expect("timestamp decoded as long")
                .to_string();
            assert!(
                error.contains("Incorrect datatype.") && error.contains("Timestamp"),
                "{error}"
            );
        }
    }
    Ok(())
}
