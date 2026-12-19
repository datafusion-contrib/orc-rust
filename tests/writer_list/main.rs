// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! LIST columns written by `ArrowWriter` read back as written: list<int64>,
//! list<string>, list<double>, empty lists, null lists, null items, sliced
//! and multi-batch input, several stripes, nested lists and columns after a
//! list column.

use std::sync::Arc;

use arrow::{
    array::{
        Array, ArrayRef, Float64Array, Int32Array, Int64Array, LargeListArray, ListArray,
        RecordBatch, StringArray, TimestampNanosecondArray,
    },
    buffer::{NullBuffer, OffsetBuffer},
    compute::concat_batches,
    datatypes::{DataType, Field, Float64Type, Int32Type, Int64Type, Schema, TimeUnit},
    record_batch::RecordBatchReader,
};
use bytes::Bytes;
use orc_rust::{ArrowReaderBuilder, ArrowWriterBuilder};

fn write(batches: &[RecordBatch], batch_size: usize, stripe_byte_size: usize) -> Bytes {
    let mut file = vec![];
    let mut writer = ArrowWriterBuilder::new(&mut file, batches[0].schema())
        .with_batch_size(batch_size)
        .with_stripe_byte_size(stripe_byte_size)
        .try_build()
        .unwrap();
    for batch in batches {
        writer.write(batch).unwrap();
    }
    writer.close().unwrap();
    Bytes::from(file)
}

fn read(file: Bytes) -> RecordBatch {
    let reader = ArrowReaderBuilder::try_new(file).unwrap().build();
    let schema = reader.schema();
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    concat_batches(&schema, &batches).unwrap()
}

/// Write `columns` as one batch and check every column reads back equal.
fn round_trip(columns: Vec<(&str, ArrayRef)>) {
    let batch = batch(columns);
    let back = read(write(std::slice::from_ref(&batch), 1024, 64 * 1024 * 1024));
    assert_same(&back, &batch);
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    let fields = columns
        .iter()
        .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
        .collect::<Vec<_>>();
    let arrays = columns.into_iter().map(|(_, array)| array).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

fn assert_same(back: &RecordBatch, expected: &RecordBatch) {
    assert_eq!(back.num_rows(), expected.num_rows());
    assert_eq!(back.num_columns(), expected.num_columns());
    for (index, field) in expected.schema().fields().iter().enumerate() {
        assert_eq!(
            back.schema().field(index).name(),
            field.name(),
            "column {index}"
        );
        assert_eq!(
            back.column(index).as_ref(),
            expected.column(index).as_ref(),
            "column {}",
            field.name()
        );
    }
}

fn int64_lists(lists: Vec<Option<Vec<Option<i64>>>>) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(lists))
}

fn string_lists(lists: Vec<Option<Vec<Option<&str>>>>) -> ArrayRef {
    let mut offsets = vec![0i32];
    let mut items: Vec<Option<&str>> = vec![];
    let mut valid = vec![];
    for list in lists {
        valid.push(list.is_some());
        items.extend(list.unwrap_or_default());
        offsets.push(items.len() as i32);
    }
    Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(DataType::Utf8, true)),
        OffsetBuffer::new(offsets.into()),
        Arc::new(StringArray::from(items)),
        Some(NullBuffer::from(valid)),
    ))
}

#[test]
fn list_of_int64_round_trips() {
    round_trip(vec![(
        "ids",
        int64_lists(vec![
            Some(vec![Some(1), Some(2), Some(3)]),
            Some(vec![]),
            None,
            Some(vec![Some(-7), None, Some(i64::MAX), Some(i64::MIN)]),
            Some(vec![None]),
            None,
            Some(vec![Some(0)]),
        ]),
    )]);
}

#[test]
fn list_of_string_round_trips() {
    round_trip(vec![(
        "names",
        string_lists(vec![
            Some(vec![Some("a"), Some("bb"), Some("")]),
            None,
            Some(vec![]),
            Some(vec![None, Some("Göteborg"), None]),
            Some(vec![Some("x")]),
        ]),
    )]);
}

#[test]
fn list_of_double_round_trips() {
    round_trip(vec![(
        "scores",
        Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(vec![
            Some(vec![Some(0.5), Some(-1.25), Some(f64::MAX)]),
            Some(vec![None, Some(f64::MIN_POSITIVE)]),
            None,
            Some(vec![]),
        ])) as ArrayRef,
    )]);
}

#[test]
fn a_column_of_only_empty_lists_round_trips() {
    round_trip(vec![("empty", int64_lists(vec![Some(vec![]); 5]))]);
}

#[test]
fn a_column_of_only_null_lists_round_trips() {
    round_trip(vec![("nulls", int64_lists(vec![None; 4]))]);
}

#[test]
fn lists_without_any_null_round_trip() {
    round_trip(vec![(
        "dense",
        Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
            (0..100).map(|i| Some((0..i % 5).map(move |j| Some(i * 10 + j)))),
        )) as ArrayRef,
    )]);
}

#[test]
fn the_items_under_a_null_list_are_not_written() {
    // Arrow lets a null list span items: list 1 is null but holds 3 items
    let list = ListArray::new(
        Arc::new(Field::new_list_field(DataType::Int64, true)),
        OffsetBuffer::new(vec![0, 2, 5, 6].into()),
        Arc::new(Int64Array::from(vec![1, 2, 99, 99, 99, 3])),
        Some(NullBuffer::from(vec![true, false, true])),
    );
    let file = write(&[batch(vec![("ids", Arc::new(list))])], 1024, 1 << 26);
    let back = read(file);
    let expected = int64_lists(vec![
        Some(vec![Some(1), Some(2)]),
        None,
        Some(vec![Some(3)]),
    ]);
    assert_eq!(back.column(0).as_ref(), expected.as_ref());
}

#[test]
fn a_sliced_list_array_writes_only_its_slice() {
    let lists = int64_lists(vec![
        Some(vec![Some(1)]),
        Some(vec![Some(2), Some(3)]),
        None,
        Some(vec![Some(4), None]),
        Some(vec![Some(5)]),
    ]);
    let sliced = lists.slice(1, 3);
    let back = read(write(&[batch(vec![("ids", sliced)])], 1024, 1 << 26));
    let expected = int64_lists(vec![
        Some(vec![Some(2), Some(3)]),
        None,
        Some(vec![Some(4), None]),
    ]);
    assert_eq!(back.column(0).as_ref(), expected.as_ref());
}

#[test]
fn null_lists_that_first_appear_in_a_later_batch_and_stripe_round_trip() {
    // The first batches have no null list (no Present stream yet), later ones
    // do; small batches and stripes put them in several stripes.
    let all = (0..300i64)
        .map(|i| {
            if i >= 150 && i % 7 == 0 {
                None
            } else {
                Some(
                    (0..i % 4)
                        .map(|j| if j == 2 { None } else { Some(i + j) })
                        .collect(),
                )
            }
        })
        .collect::<Vec<Option<Vec<Option<i64>>>>>();
    let batches = all
        .chunks(50)
        .map(|chunk| batch(vec![("ids", int64_lists(chunk.to_vec()))]))
        .collect::<Vec<_>>();
    let back = read(write(&batches, 20, 256));
    let expected = batch(vec![("ids", int64_lists(all))]);
    assert_same(&back, &expected);
}

#[test]
fn columns_before_and_after_list_columns_keep_their_values() {
    round_trip(vec![
        ("id", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
        (
            "tags",
            string_lists(vec![
                Some(vec![Some("a")]),
                None,
                Some(vec![Some("b"), Some("c")]),
            ]),
        ),
        (
            "name",
            Arc::new(StringArray::from(vec![Some("x"), None, Some("z")])) as ArrayRef,
        ),
        (
            "scores",
            int64_lists(vec![Some(vec![]), Some(vec![Some(7), None]), None]),
        ),
        (
            "last",
            Arc::new(Int32Array::from(vec![10, 20, 30])) as ArrayRef,
        ),
    ]);
}

#[test]
fn a_list_of_lists_round_trips() {
    let inner = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
        Some(vec![Some(1), Some(2)]),
        Some(vec![]),
        None,
        Some(vec![Some(3), None]),
        Some(vec![Some(4)]),
    ]);
    let outer = ListArray::new(
        Arc::new(Field::new_list_field(inner.data_type().clone(), true)),
        OffsetBuffer::new(vec![0, 2, 2, 2, 5].into()),
        Arc::new(inner),
        Some(NullBuffer::from(vec![true, true, false, true])),
    );
    round_trip(vec![("nested", Arc::new(outer))]);
}

#[test]
fn a_large_list_reads_back_as_a_list_with_the_same_values() {
    let large = LargeListArray::from_iter_primitive::<Int64Type, _, _>(vec![
        Some(vec![Some(1), None]),
        None,
        Some(vec![]),
        Some(vec![Some(2)]),
    ]);
    let back = read(write(
        &[batch(vec![("ids", Arc::new(large))])],
        1024,
        1 << 26,
    ));
    let expected = int64_lists(vec![
        Some(vec![Some(1), None]),
        None,
        Some(vec![]),
        Some(vec![Some(2)]),
    ]);
    assert_eq!(back.column(0).as_ref(), expected.as_ref());
}

#[test]
fn a_list_of_timestamps_without_timezone_round_trips() {
    let items = TimestampNanosecondArray::from(vec![
        Some(0),
        Some(-1_000_000_001),
        None,
        Some(1_700_000_000_123_456_789),
    ]);
    let list = ListArray::new(
        Arc::new(Field::new_list_field(
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        )),
        OffsetBuffer::new(vec![0, 2, 2, 4].into()),
        Arc::new(items),
        Some(NullBuffer::from(vec![true, false, true])),
    );
    round_trip(vec![("times", Arc::new(list))]);
}

#[test]
fn a_list_of_double_items_holds_its_values_in_order() {
    let back = read(write(
        &[batch(vec![(
            "scores",
            Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(vec![
                Some(vec![Some(1.0), Some(2.0)]),
                Some(vec![Some(3.0)]),
            ])) as ArrayRef,
        )])],
        1024,
        1 << 26,
    ));
    let list = back.column(0).as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value_offsets(), &[0, 2, 3]);
    let items = list
        .values()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(items.values().as_ref(), &[1.0, 2.0, 3.0]);
}
