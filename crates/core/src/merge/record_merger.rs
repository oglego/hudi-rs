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
use crate::config::HudiConfigs;
use crate::config::error::ConfigError;
use crate::config::error::Result as ConfigResult;
use crate::config::table::HudiTableConfig::{
    OrderingFields, PopulatesMetaFields, RecordMergeStrategy,
};
use crate::file_group::record_batches::RecordBatches;
use crate::merge::RecordMergeStrategyValue;
use crate::merge::ordering::{MaxOrderingInfo, process_batch_for_max_orderings};
use crate::metadata::meta_field::MetaField;
use crate::record::{
    create_commit_time_ordering_converter, create_event_time_ordering_converter,
    create_record_key_converter, event_time_ordering_columns, extract_commit_time_ordering_values,
    extract_event_time_ordering_values, extract_record_keys,
};
use crate::util::arrow::ColumnAsArray;
use crate::util::arrow::lexsort_to_indices;
use arrow_array::{BooleanArray, RecordBatch};
use arrow_row::{OwnedRow, Row};
use arrow_schema::SchemaRef;
use arrow_select::take::take_record_batch;
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct RecordMerger {
    pub schema: SchemaRef,
    pub hudi_configs: Arc<HudiConfigs>,
}

impl RecordMerger {
    /// Validates the given [HudiConfigs] against the [RecordMergeStrategy].
    pub fn validate_configs(hudi_configs: &HudiConfigs) -> ConfigResult<()> {
        let merge_strategy: String = hudi_configs.get_or_default(RecordMergeStrategy).into();
        let merge_strategy = RecordMergeStrategyValue::from_str(&merge_strategy)?;

        let populate_meta_fields: bool = hudi_configs.get_or_default(PopulatesMetaFields).into();
        if !populate_meta_fields && merge_strategy != RecordMergeStrategyValue::AppendOnly {
            return Err(ConfigError::InvalidValue(format!(
                "When {:?} is false, {:?} must be {:?}.",
                PopulatesMetaFields,
                RecordMergeStrategy,
                RecordMergeStrategyValue::AppendOnly
            )));
        }

        let precombine_field = hudi_configs.try_get(OrderingFields)?;
        // Ordering/precombine is optional: absent → COMMIT_TIME_ORDERING in Java.
        let _ = precombine_field;

        Ok(())
    }

    pub fn new(schema: SchemaRef, hudi_configs: Arc<HudiConfigs>) -> Self {
        Self {
            schema,
            hudi_configs,
        }
    }

    pub fn merge_record_batches(&self, record_batches: RecordBatches) -> Result<RecordBatch> {
        let merge_strategy: String = self.hudi_configs.get_or_default(RecordMergeStrategy).into();
        let merge_strategy = RecordMergeStrategyValue::from_str(&merge_strategy)?;
        match merge_strategy {
            RecordMergeStrategyValue::AppendOnly => {
                record_batches.concat_data_batches(self.schema.clone())
            }
            RecordMergeStrategyValue::OverwriteWithLatest => {
                let data_batch = record_batches.concat_data_batches(self.schema.clone())?;
                let num_records = data_batch.num_rows();
                if num_records == 0 {
                    return Ok(data_batch.clone());
                }

                // Use sorting fields to get sorted indices of the data batch (inserts and updates).
                // No precombine → COMMIT_TIME_ORDERING (order by _hoodie_commit_time).
                let ordering_fields: Vec<String> = self
                    .hudi_configs
                    .try_get(OrderingFields)?
                    .map(Into::into)
                    .unwrap_or_default();
                let commit_time_field = MetaField::CommitTime.as_ref().to_string();
                // All ordering fields participate, compared lexicographically.
                let ordering_fields = if ordering_fields.is_empty() {
                    vec![commit_time_field]
                } else {
                    ordering_fields
                };
                let key_array = data_batch.get_array(MetaField::RecordKey.as_ref())?;
                let ordering_arrays = event_time_ordering_columns(&data_batch, &ordering_fields)?;
                let commit_seqno_array = data_batch.get_array(MetaField::CommitSeqno.as_ref())?;
                let mut sort_arrays = Vec::with_capacity(ordering_arrays.len() + 2);
                sort_arrays.push(key_array);
                sort_arrays.extend(ordering_arrays);
                sort_arrays.push(commit_seqno_array);
                let desc_indices = lexsort_to_indices(&sort_arrays, true);

                // Create shared converters for record keys and ordering values
                let key_converter = create_record_key_converter(data_batch.schema())?;
                // Deletes are compared on every ordering field too.
                let event_time_converter =
                    create_event_time_ordering_converter(data_batch.schema(), &ordering_fields)?;
                let commit_time_converter =
                    create_commit_time_ordering_converter(data_batch.schema())?;

                // Process the delete batches to get the max ordering of each deleting key
                let delete_orderings: HashMap<OwnedRow, MaxOrderingInfo> =
                    if record_batches.num_delete_rows() == 0 {
                        HashMap::new()
                    } else {
                        let delete_batch = record_batches.concat_delete_batches_transformed(
                            self.hudi_configs.clone(),
                            &data_batch.schema(),
                        )?;
                        let mut delete_orderings: HashMap<OwnedRow, MaxOrderingInfo> =
                            HashMap::with_capacity(delete_batch.num_rows());
                        process_batch_for_max_orderings(
                            &delete_batch,
                            &mut delete_orderings,
                            &key_converter,
                            &event_time_converter,
                            &commit_time_converter,
                            self.hudi_configs.clone(),
                        )?;
                        delete_orderings
                    };

                // Build a mask for records that should be kept
                let mut keep_mask_builder = BooleanArray::builder(num_records);

                let record_keys = extract_record_keys(&key_converter, &data_batch)?;
                let event_times = extract_event_time_ordering_values(
                    &event_time_converter,
                    &data_batch,
                    &ordering_fields,
                )?;
                let commit_times =
                    extract_commit_time_ordering_values(&commit_time_converter, &data_batch)?;

                let mut last_key: Option<Row> = None;
                let mut kept_for_key = false;
                for i in 0..num_records {
                    // Iterator over sorted indices to process records in desc order
                    let idx = desc_indices.value(i) as usize;
                    let curr_key = record_keys.row(idx);
                    let curr_event_time = event_times.row(idx);
                    let curr_commit_time = commit_times.row(idx);

                    if last_key != Some(curr_key) {
                        last_key = Some(curr_key);
                        kept_for_key = false;
                    }
                    // Keep the highest-ordered version the delete does NOT beat.
                    // A delete may beat the newest version (e.g. ordering-0
                    // deletes fall back to commit-time) while a later re-insert
                    // with a lower event time survives — Java's sequential
                    // merge revives the key in that case.
                    let should_keep = !kept_for_key
                        && match delete_orderings.get(&curr_key.owned()) {
                            Some(delete_max_ordering) => !delete_max_ordering
                                .is_greater_than(curr_event_time, curr_commit_time),
                            None => true,
                        };
                    if should_keep {
                        kept_for_key = true;
                    }
                    keep_mask_builder.append_value(should_keep);
                }

                // Filter the sorted indices based on the keep mask
                // then take the records
                let keep_mask = keep_mask_builder.finish();
                let keep_indices = arrow::compute::filter(&desc_indices, &keep_mask)?;
                Ok(take_record_batch(&data_batch, &keep_indices)?)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int32Array, StringArray};
    use arrow_schema::{DataType, Field, Schema, SchemaRef};

    fn create_configs(
        strategy: &str,
        populates_meta_fields: bool,
        precombine: Option<&str>,
    ) -> HudiConfigs {
        if let Some(precombine) = precombine {
            HudiConfigs::new([
                (RecordMergeStrategy, strategy.to_string()),
                (PopulatesMetaFields, populates_meta_fields.to_string()),
                (OrderingFields, precombine.to_string()),
            ])
        } else {
            HudiConfigs::new([
                (RecordMergeStrategy, strategy.to_string()),
                (PopulatesMetaFields, populates_meta_fields.to_string()),
            ])
        }
    }

    #[test]
    fn test_validate_configs() {
        // Valid config with precombine field and meta fields
        let configs = create_configs("OVERWRITE_WITH_LATEST", true, Some("ts"));
        assert!(RecordMerger::validate_configs(&configs).is_ok());

        // Valid append only config without meta fields
        let configs = create_configs("APPEND_ONLY", false, None);
        assert!(RecordMerger::validate_configs(&configs).is_ok());

        // Valid: overwrite without an ordering/precombine field — absent
        // means COMMIT_TIME_ORDERING, like the Java writer at tv9.
        let configs = create_configs("OVERWRITE_WITH_LATEST", true, None);
        assert!(RecordMerger::validate_configs(&configs).is_ok());

        // Invalid: No meta fields with overwrite strategy
        let configs = create_configs("OVERWRITE_WITH_LATEST", false, Some("ts"));
        assert!(RecordMerger::validate_configs(&configs).is_err());
    }

    fn create_schema(fields: Vec<(&str, DataType, bool)>) -> SchemaRef {
        let fields: Vec<Field> = fields
            .into_iter()
            .map(|(name, dtype, nullable)| Field::new(name, dtype, nullable))
            .collect();
        let schema = Schema::new(fields);
        SchemaRef::from(schema)
    }

    fn create_test_schema(ts_nullable: bool) -> SchemaRef {
        create_schema(vec![
            (MetaField::CommitTime.as_ref(), DataType::Utf8, false),
            (MetaField::CommitSeqno.as_ref(), DataType::Utf8, false),
            (MetaField::RecordKey.as_ref(), DataType::Utf8, false),
            ("ts", DataType::Int32, ts_nullable),
            ("value", DataType::Int32, false),
        ])
    }

    fn get_sorted_rows(batch: &RecordBatch) -> Vec<(String, String, String, i32, i32)> {
        let commit_time = batch
            .get_string_array(MetaField::CommitTime.as_ref())
            .unwrap();
        let seqno = batch
            .get_string_array(MetaField::CommitSeqno.as_ref())
            .unwrap();
        let keys = batch
            .get_string_array(MetaField::RecordKey.as_ref())
            .unwrap();
        let timestamps = batch.get_array("ts").unwrap();
        let timestamps = timestamps
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .clone();
        let values = batch.get_array("value").unwrap();
        let values = values
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .clone();

        let mut result: Vec<(String, String, String, i32, i32)> = commit_time
            .iter()
            .zip(seqno.iter())
            .zip(keys.iter())
            .zip(timestamps.iter())
            .zip(values.iter())
            .map(|((((c, s), k), t), v)| {
                (
                    c.unwrap().to_string(),
                    s.unwrap().to_string(),
                    k.unwrap().to_string(),
                    t.unwrap(),
                    v.unwrap(),
                )
            })
            .collect();
        result.sort_unstable_by_key(|(c, s, k, ts, _)| (k.clone(), *ts, c.clone(), s.clone()));
        result
    }

    #[test]
    fn test_merge_records_empty() {
        let schema = create_test_schema(false);

        let configs = create_configs("OVERWRITE_WITH_LATEST", true, Some("ts"));
        let merger = RecordMerger::new(schema.clone(), Arc::new(configs));

        // Test empty input
        let empty_result = merger.merge_record_batches(RecordBatches::new()).unwrap();
        assert_eq!(empty_result.num_rows(), 0);

        // Test single empty batch
        let empty_batch = RecordBatch::new_empty(schema.clone());
        let empty_batches = RecordBatches::new_with_data_batches([empty_batch]);
        let single_empty_result = merger.merge_record_batches(empty_batches).unwrap();
        assert_eq!(single_empty_result.num_rows(), 0);
    }

    #[test]
    fn test_merge_records_append_only() {
        let schema = create_test_schema(false);

        // First batch
        let batch1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["c1", "c1"])),
                Arc::new(StringArray::from(vec!["s1", "s1"])),
                Arc::new(StringArray::from(vec!["k1", "k2"])),
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![10, 20])),
            ],
        )
        .unwrap();

        // Second batch
        let batch2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["c2", "c2"])),
                Arc::new(StringArray::from(vec!["s2", "s2"])),
                Arc::new(StringArray::from(vec!["k1", "k3"])),
                Arc::new(Int32Array::from(vec![3, 4])),
                Arc::new(Int32Array::from(vec![30, 40])),
            ],
        )
        .unwrap();

        let configs = create_configs("APPEND_ONLY", false, None);
        let merger = RecordMerger::new(schema.clone(), Arc::new(configs));
        let merged = merger
            .merge_record_batches(RecordBatches::new_with_data_batches([batch1, batch2]))
            .unwrap();

        // Should contain all records in order without deduplication
        assert_eq!(merged.num_rows(), 4);

        let result = get_sorted_rows(&merged);
        assert_eq!(
            result,
            vec![
                ("c1".to_string(), "s1".to_string(), "k1".to_string(), 1, 10),
                ("c2".to_string(), "s2".to_string(), "k1".to_string(), 3, 30),
                ("c1".to_string(), "s1".to_string(), "k2".to_string(), 2, 20),
                ("c2".to_string(), "s2".to_string(), "k3".to_string(), 4, 40),
            ]
        );
    }

    #[test]
    fn test_merge_records_nulls() {
        let schema = create_test_schema(true);

        // First batch with some null timestamps
        let batch1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["c1", "c1", "c1"])),
                Arc::new(StringArray::from(vec!["s1", "s1", "s1"])),
                Arc::new(StringArray::from(vec!["k1", "k2", "k3"])),
                Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])),
                Arc::new(Int32Array::from(vec![10, 20, 30])),
            ],
        )
        .unwrap();

        // Second batch with updates and nulls
        let batch2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["c2", "c2"])),
                Arc::new(StringArray::from(vec!["s2", "s2"])),
                Arc::new(StringArray::from(vec!["k1", "k2"])),
                Arc::new(Int32Array::from(vec![None, Some(5)])),
                Arc::new(Int32Array::from(vec![40, 50])),
            ],
        )
        .unwrap();

        let configs = create_configs("OVERWRITE_WITH_LATEST", true, Some("ts"));
        let merger = RecordMerger::new(schema.clone(), Arc::new(configs));
        let batches = RecordBatches::new_with_data_batches([batch1, batch2]);
        let merged = merger.merge_record_batches(batches).unwrap();

        assert_eq!(merged.num_rows(), 3);

        let result = get_sorted_rows(&merged);
        assert_eq!(
            result,
            vec![
                ("c1".to_string(), "s1".to_string(), "k1".to_string(), 1, 10), // Keep original since ts is null in 2nd batch
                ("c2".to_string(), "s2".to_string(), "k2".to_string(), 5, 50), // Take second value due to higher ts
                ("c1".to_string(), "s1".to_string(), "k3".to_string(), 3, 30), // Unchanged
            ]
        );
    }

    #[test]
    fn test_merge_records_overwrite_with_latest() {
        let schema = create_test_schema(false);

        // First batch
        let batch1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["c1", "c1", "c1"])),
                Arc::new(StringArray::from(vec!["s1", "s1", "s1"])),
                Arc::new(StringArray::from(vec!["k1", "k2", "k3"])),
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(Int32Array::from(vec![10, 20, 30])),
            ],
        )
        .unwrap();

        // Second batch with updates
        let batch2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["c2", "c2", "c2"])),
                Arc::new(StringArray::from(vec!["s2", "s2", "s2"])),
                Arc::new(StringArray::from(vec!["k1", "k2", "k3"])),
                Arc::new(Int32Array::from(vec![4, 1, 3])),
                Arc::new(Int32Array::from(vec![40, 50, 60])),
            ],
        )
        .unwrap();

        let configs = create_configs("OVERWRITE_WITH_LATEST", true, Some("ts"));
        let merger = RecordMerger::new(schema.clone(), Arc::new(configs));
        let batches = RecordBatches::new_with_data_batches([batch1, batch2]);
        let merged = merger.merge_record_batches(batches).unwrap();

        assert_eq!(merged.num_rows(), 3);

        let result = get_sorted_rows(&merged);
        assert_eq!(
            result,
            vec![
                ("c2".to_string(), "s2".to_string(), "k1".to_string(), 4, 40), // Latest value due to ts=4
                ("c1".to_string(), "s1".to_string(), "k2".to_string(), 2, 20), // Original value since ts=1 < ts=2
                ("c2".to_string(), "s2".to_string(), "k3".to_string(), 3, 60), // Latest value due to equal ts and seqno=s2
            ]
        );
    }

    /// Records what the append-only strategy does with a delete block.
    ///
    /// It concatenates the data batches and returns, so the delete batches are
    /// never consulted: a deleted record is still present in the output. This
    /// test exists to pin that, because it is reachable — the table config
    /// derives `append_only` whenever meta fields are disabled or no ordering
    /// field is set, including on merge-on-read tables whose log files carry
    /// delete blocks.
    #[test]
    fn test_append_only_does_not_apply_deletes() {
        let schema = create_test_schema(false);

        let data = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["c1", "c1"])),
                Arc::new(StringArray::from(vec!["s1", "s1"])),
                Arc::new(StringArray::from(vec!["k1", "k2"])),
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![10, 20])),
            ],
        )
        .unwrap();

        // A delete of k1 at a later ordering value than the row above.
        let delete = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["c2"])),
                Arc::new(StringArray::from(vec!["s2"])),
                Arc::new(StringArray::from(vec!["k1"])),
                Arc::new(Int32Array::from(vec![9])),
                Arc::new(Int32Array::from(vec![90])),
            ],
        )
        .unwrap();

        let mut batches = RecordBatches::new_with_data_batches([data]);
        batches.push_delete_batch(delete, "20240101000000000".to_string());

        let configs = create_configs("APPEND_ONLY", false, None);
        let merger = RecordMerger::new(schema.clone(), Arc::new(configs));
        let merged = merger.merge_record_batches(batches).unwrap();

        let keys: Vec<String> = get_sorted_rows(&merged).into_iter().map(|r| r.2).collect();
        assert_eq!(
            keys,
            vec!["k1".to_string(), "k2".to_string()],
            "k1 was deleted, yet it is still in the output"
        );
    }

    fn create_multi_ordering_schema() -> SchemaRef {
        create_schema(vec![
            (MetaField::CommitTime.as_ref(), DataType::Utf8, false),
            (MetaField::CommitSeqno.as_ref(), DataType::Utf8, false),
            (MetaField::RecordKey.as_ref(), DataType::Utf8, false),
            ("ts", DataType::Int32, false),
            ("seq", DataType::Utf8, false),
            ("value", DataType::Int32, false),
        ])
    }

    /// (key, ts, seq, value), all committed at `commit`.
    fn multi_ordering_batch(commit: &str, rows: &[(&str, i32, &str, i32)]) -> RecordBatch {
        let n = rows.len();
        RecordBatch::try_new(
            create_multi_ordering_schema(),
            vec![
                Arc::new(StringArray::from(vec![commit; n])),
                Arc::new(StringArray::from(
                    (0..n).map(|i| format!("{commit}_{i}")).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(Int32Array::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
                Arc::new(Int32Array::from(
                    rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    }

    fn merged_key_values(batch: &RecordBatch) -> Vec<(String, i32)> {
        let keys = batch
            .column_by_name(MetaField::RecordKey.as_ref())
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let values = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let mut out: Vec<_> = (0..batch.num_rows())
            .map(|i| (keys.value(i).to_string(), values.value(i)))
            .collect();
        out.sort();
        out
    }

    fn multi_ordering_merger(fields: &str) -> RecordMerger {
        let configs = create_configs("OVERWRITE_WITH_LATEST", true, Some(fields));
        RecordMerger::new(create_multi_ordering_schema(), Arc::new(configs))
    }

    #[test]
    fn test_merge_records_multiple_ordering_fields() {
        // k1: ts ties at 5, so `seq` decides ("b" > "a"), even though the row
        //     with the larger `seq` has the lower `value`.
        // k2: the larger `ts` wins regardless of `seq`.
        let batch = multi_ordering_batch(
            "c1",
            &[
                ("k1", 5, "a", 10),
                ("k1", 5, "b", 20),
                ("k2", 6, "a", 30),
                ("k2", 5, "z", 40),
            ],
        );
        let merged = multi_ordering_merger("ts,seq")
            .merge_record_batches(RecordBatches::new_with_data_batches([batch]))
            .unwrap();
        assert_eq!(
            merged_key_values(&merged),
            vec![("k1".to_string(), 20), ("k2".to_string(), 30)]
        );
    }

    #[test]
    fn test_merge_records_full_ordering_tie_falls_back_to_commit() {
        let batches = RecordBatches::new_with_data_batches([
            multi_ordering_batch("c1", &[("k1", 5, "a", 10)]),
            multi_ordering_batch("c2", &[("k1", 5, "a", 20)]),
        ]);

        let merged = multi_ordering_merger("ts,seq")
            .merge_record_batches(batches)
            .unwrap();
        assert_eq!(merged_key_values(&merged), vec![("k1".to_string(), 20)]);
    }

    #[test]
    fn test_merge_records_later_ordering_field_breaks_tie_across_commits() {
        let batches = RecordBatches::new_with_data_batches([
            multi_ordering_batch("c1", &[("k1", 5, "b", 10)]),
            multi_ordering_batch("c2", &[("k1", 5, "a", 20)]),
        ]);

        let merged = multi_ordering_merger("ts,seq")
            .merge_record_batches(batches)
            .unwrap();
        assert_eq!(merged_key_values(&merged), vec![("k1".to_string(), 10)]);
    }

    #[test]
    fn test_merge_records_single_field_ignores_later_fields() {
        let rows = [("k1", 5, "b", 10), ("k1", 5, "a", 20)];
        let merge = |fields| {
            let batches = RecordBatches::new_with_data_batches([multi_ordering_batch("c1", &rows)]);
            let merged = multi_ordering_merger(fields)
                .merge_record_batches(batches)
                .unwrap();
            merged_key_values(&merged)
        };
        // The tie on `ts` falls to the sequence number: last written wins.
        assert_eq!(merge("ts"), vec![("k1".to_string(), 20)]);
        // With `seq` configured, "b" beats "a" regardless of write order.
        assert_eq!(merge("ts,seq"), vec![("k1".to_string(), 10)]);
    }

    #[test]
    fn test_merge_records_null_in_later_ordering_field_sorts_lowest() {
        let schema = create_schema(vec![
            (MetaField::CommitTime.as_ref(), DataType::Utf8, false),
            (MetaField::CommitSeqno.as_ref(), DataType::Utf8, false),
            (MetaField::RecordKey.as_ref(), DataType::Utf8, false),
            ("ts", DataType::Int32, false),
            ("seq", DataType::Utf8, true),
            ("value", DataType::Int32, false),
        ]);
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["c1", "c1"])),
                Arc::new(StringArray::from(vec!["c1_0", "c1_1"])),
                Arc::new(StringArray::from(vec!["k1", "k1"])),
                Arc::new(Int32Array::from(vec![5, 5])),
                Arc::new(StringArray::from(vec![Some("a"), None])),
                Arc::new(Int32Array::from(vec![10, 20])),
            ],
        )
        .unwrap();
        let configs = create_configs("OVERWRITE_WITH_LATEST", true, Some("ts,seq"));
        let merged = RecordMerger::new(schema, Arc::new(configs))
            .merge_record_batches(RecordBatches::new_with_data_batches([batch]))
            .unwrap();
        assert_eq!(merged_key_values(&merged), vec![("k1".to_string(), 10)]);
    }

    /// A scalar `orderingVal` cannot be compared with a composite one, so the
    /// delete applies by commit time, as in file group reader version 2.
    #[test]
    fn test_multiple_ordering_fields_scalar_delete_applies_by_commit_time() {
        let data = multi_ordering_batch("c1", &[("k1", 7, "a", 10), ("k2", 7, "a", 20)]);
        let mut batches = RecordBatches::new_with_data_batches([data]);
        let delete = |key: &str| {
            let schema = create_schema(vec![
                ("recordKey", DataType::Utf8, false),
                ("partitionPath", DataType::Utf8, true),
                ("orderingVal", DataType::Int32, true),
            ]);
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec![key])),
                    Arc::new(StringArray::from(vec![""])),
                    Arc::new(Int32Array::from(vec![6])),
                ],
            )
            .unwrap()
        };
        batches.push_delete_batch(delete("k1"), "c2".to_string());
        batches.push_delete_batch(delete("k2"), "c0".to_string());

        let merged = multi_ordering_merger("ts,seq")
            .merge_record_batches(batches)
            .unwrap();
        assert_eq!(merged_key_values(&merged), vec![("k2".to_string(), 20)]);
    }
}
