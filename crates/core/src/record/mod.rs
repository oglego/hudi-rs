/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
use crate::Result;
use crate::error::CoreError;
use crate::metadata::meta_field::MetaField;
use crate::util::arrow::{create_row_converter, get_column_arrays, nested_column, nested_field};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, Scalar};
use arrow_row::{RowConverter, Rows, SortField};
use arrow_schema::{DataType, SchemaRef};

pub fn create_record_key_converter(schema: SchemaRef) -> Result<RowConverter> {
    create_row_converter(schema, [MetaField::RecordKey.as_ref()])
}

/// Each of `ordering_fields` is a top-level name or a dotted path to a nested
/// field. The converter has one sort field per ordering field, in order, so the
/// rows it produces compare lexicographically across all of them.
pub fn create_event_time_ordering_converter<S: AsRef<str>>(
    schema: SchemaRef,
    ordering_fields: &[S],
) -> Result<RowConverter> {
    let sort_fields = ordering_fields
        .iter()
        .map(|name| {
            let name = name.as_ref();
            nested_field(schema.fields(), name)
                .map(|f| SortField::new(f.data_type().clone()))
                .ok_or_else(|| CoreError::Schema(format!("Column {name} not found")))
        })
        .collect::<Result<Vec<_>>>()?;
    RowConverter::new(sort_fields).map_err(CoreError::ArrowError)
}

/// The column of `ordering_field`, a top-level name or a dotted path to a
/// nested field.
pub fn event_time_ordering_column(batch: &RecordBatch, ordering_field: &str) -> Result<ArrayRef> {
    nested_column(batch, ordering_field)?
        .ok_or_else(|| CoreError::Schema(format!("Column {ordering_field} not found")))
}

pub fn create_commit_time_ordering_converter(schema: SchemaRef) -> Result<RowConverter> {
    create_row_converter(schema, [MetaField::CommitTime.as_ref()])
}

pub fn extract_record_keys(converter: &RowConverter, batch: &RecordBatch) -> Result<Rows> {
    let columns = get_column_arrays(batch, [MetaField::RecordKey.as_ref()])?;
    converter
        .convert_columns(&columns)
        .map_err(CoreError::ArrowError)
}

/// `column` as data records are ordered by it: a null in an integer, boolean,
/// date or timestamp column compares as 0, as in file group reader version 2.
/// Nulls of other types are left to sort lowest.
pub fn null_ordering_as_default(column: ArrayRef) -> Result<ArrayRef> {
    let data_type = column.data_type();
    let zero_is_default = data_type.is_signed_integer()
        || matches!(
            data_type,
            DataType::Boolean | DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
        );
    if column.logical_null_count() == 0 || !zero_is_default {
        return Ok(column);
    }
    let zero = arrow_cast::cast(&Int64Array::from(vec![0]), data_type)?;
    let is_valid = arrow::compute::is_not_null(column.as_ref())?;
    Ok(arrow_select::zip::zip(
        &is_valid,
        &column,
        &Scalar::new(zero),
    )?)
}

/// [`event_time_ordering_columns`] of data records, with nulls resolved by
/// [`null_ordering_as_default`]. Not for delete records, whose nulls mean
/// ordering by commit time.
pub fn data_ordering_columns<S: AsRef<str>>(
    batch: &RecordBatch,
    ordering_fields: &[S],
) -> Result<Vec<ArrayRef>> {
    event_time_ordering_columns(batch, ordering_fields)?
        .into_iter()
        .map(null_ordering_as_default)
        .collect()
}

/// The columns of `ordering_fields`, in order.
pub fn event_time_ordering_columns<S: AsRef<str>>(
    batch: &RecordBatch,
    ordering_fields: &[S],
) -> Result<Vec<ArrayRef>> {
    ordering_fields
        .iter()
        .map(|name| event_time_ordering_column(batch, name.as_ref()))
        .collect()
}

pub fn extract_event_time_ordering_values<S: AsRef<str>>(
    converter: &RowConverter,
    batch: &RecordBatch,
    ordering_fields: &[S],
) -> Result<Rows> {
    let ordering_columns = event_time_ordering_columns(batch, ordering_fields)?;
    converter
        .convert_columns(&ordering_columns)
        .map_err(CoreError::ArrowError)
}

pub fn extract_commit_time_ordering_values(
    converter: &RowConverter,
    batch: &RecordBatch,
) -> Result<Rows> {
    let ordering_columns = get_column_arrays(batch, [MetaField::CommitTime.as_ref()])?;
    converter
        .convert_columns(&ordering_columns)
        .map_err(CoreError::ArrowError)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int32Array, StringArray};
    use arrow_schema::{Field, Schema};
    use std::sync::Arc;

    fn batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Int32, false),
            Field::new("seq", DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 1, 2])),
                Arc::new(StringArray::from(vec!["b", "a", "a"])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_multi_field_event_time_rows_compare_lexicographically() {
        let batch = batch();
        let fields = vec!["ts".to_string(), "seq".to_string()];
        let converter = create_event_time_ordering_converter(batch.schema(), &fields).unwrap();
        let rows = extract_event_time_ordering_values(&converter, &batch, &fields).unwrap();
        // (1,"a") < (1,"b") < (2,"a"): ties on `ts` break on `seq`.
        assert!(rows.row(1) < rows.row(0));
        assert!(rows.row(0) < rows.row(2));
    }

    #[test]
    fn test_event_time_converter_reports_missing_field() {
        let batch = batch();
        let err = create_event_time_ordering_converter(batch.schema(), &["ts", "nope"])
            .unwrap_err()
            .to_string();
        assert!(err.contains("nope"), "{err}");
    }
}
