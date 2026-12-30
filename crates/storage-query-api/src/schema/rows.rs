// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Support for generated rows and their Arrow representations.

use std::any::Any;
use std::fmt;

use datafusion::arrow::array::{
    ArrayBuilder, ArrayRef, BooleanBuilder, GenericByteBuilder, GenericStringBuilder,
    LargeStringBuilder, ListBuilder, OffsetSizeTrait, PrimitiveBuilder, StringBuilder,
};
use datafusion::arrow::datatypes::{ArrowPrimitiveType, ByteArrayType, DataType};

use restate_storage_api::vqueue_table::{Stage, Status};
use restate_types::blob::BlobId;
use restate_types::identifiers::{BaseEntryId, CanonicalEntryId, InvocationId};
use restate_types::time::MillisSinceEpoch;
use restate_types::vqueues::{DeploymentAssignment, EffectiveStatus, EntryKind, VQueueId};
use restate_util_string::ReString;

/// Documentation for an exposed column, generated with its representation.
#[derive(Debug, Copy, Clone)]
pub struct TableColumn {
    pub name: &'static str,
    pub column_type: &'static str,
    pub description: &'static str,
}

/// Builds a string column of the type the reader asks for, `Utf8` or
/// `LargeUtf8`. V2 declares bounded metadata as `Utf8`, but V1's statistics
/// tables read those same columns as `LargeUtf8`. The builder is chosen
/// once per batch and writes the requested type directly, so no finished batch
/// needs a cast.
#[doc(hidden)]
pub enum ProjectedStringBuilder {
    Utf8(StringBuilder),
    LargeUtf8(LargeStringBuilder),
}

impl ProjectedStringBuilder {
    pub fn new(data_type: &DataType) -> Self {
        match data_type {
            DataType::LargeUtf8 => Self::LargeUtf8(LargeStringBuilder::new()),
            // `Utf8`, and any other type a remote reader's projection names: the
            // batch then fails to build with a type error instead of a panic.
            _ => Self::Utf8(StringBuilder::new()),
        }
    }

    pub fn append_native(&mut self, value: &impl ArrowStringValue) {
        match self {
            Self::Utf8(builder) => value.append_to(builder),
            Self::LargeUtf8(builder) => value.append_to(builder),
        }
    }

    pub fn append_value(&mut self, value: impl AsRef<str>) {
        match self {
            Self::Utf8(builder) => builder.append_value(value),
            Self::LargeUtf8(builder) => builder.append_value(value),
        }
    }

    pub fn append_null(&mut self) {
        match self {
            Self::Utf8(builder) => builder.append_null(),
            Self::LargeUtf8(builder) => builder.append_null(),
        }
    }
}

impl fmt::Write for ProjectedStringBuilder {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        match self {
            Self::Utf8(builder) => builder.write_str(value),
            Self::LargeUtf8(builder) => builder.write_str(value),
        }
    }
}

impl ArrayBuilder for ProjectedStringBuilder {
    fn len(&self) -> usize {
        match self {
            Self::Utf8(builder) => builder.len(),
            Self::LargeUtf8(builder) => builder.len(),
        }
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Utf8(builder) => ArrayBuilder::finish(builder),
            Self::LargeUtf8(builder) => ArrayBuilder::finish(builder),
        }
    }

    fn finish_cloned(&self) -> ArrayRef {
        match self {
            Self::Utf8(builder) => ArrayBuilder::finish_cloned(builder),
            Self::LargeUtf8(builder) => ArrayBuilder::finish_cloned(builder),
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn into_box_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl BuilderCapacity for ProjectedStringBuilder {
    type Capacity = (usize, usize);

    fn capacity_for_next_batch(&self) -> Self::Capacity {
        match self {
            Self::Utf8(builder) => builder.capacity_for_next_batch(),
            Self::LargeUtf8(builder) => builder.capacity_for_next_batch(),
        }
    }

    fn with_capacity((rows, bytes): Self::Capacity, data_type: &DataType) -> Self {
        match data_type {
            DataType::LargeUtf8 => Self::LargeUtf8(LargeStringBuilder::with_capacity(rows, bytes)),
            // As in `new`: any other type builds `Utf8` and fails the batch.
            _ => Self::Utf8(StringBuilder::with_capacity(rows, bytes)),
        }
    }
}

#[doc(hidden)]
pub trait StringValue {
    fn string_value(&self) -> Option<&str>;
}

impl StringValue for ReString {
    fn string_value(&self) -> Option<&str> {
        Some(self.as_str())
    }
}

impl StringValue for String {
    fn string_value(&self) -> Option<&str> {
        Some(self.as_str())
    }
}

impl StringValue for EntryKind {
    /// NULL for the `Unknown` sentinel, which is no value.
    fn string_value(&self) -> Option<&str> {
        self.name()
    }
}

impl StringValue for Stage {
    /// NULL for the `Unknown` sentinel, which is no value.
    fn string_value(&self) -> Option<&str> {
        self.name()
    }
}

impl StringValue for Status {
    /// NULL for the `Unknown` sentinel, which is no value.
    fn string_value(&self) -> Option<&str> {
        self.name()
    }
}

impl StringValue for EffectiveStatus {
    /// NULL for the `Unknown` sentinel, which is no value.
    fn string_value(&self) -> Option<&str> {
        self.name()
    }
}

impl StringValue for DeploymentAssignment {
    fn string_value(&self) -> Option<&str> {
        Some(self.as_str())
    }
}

impl<V: StringValue> StringValue for Option<V> {
    fn string_value(&self) -> Option<&str> {
        self.as_ref().and_then(StringValue::string_value)
    }
}

/// Materializes native strings and formatted identities directly into Arrow buffers.
#[doc(hidden)]
pub trait ArrowStringValue {
    fn append_to<O: OffsetSizeTrait>(&self, builder: &mut GenericStringBuilder<O>);
}

impl<V: StringValue> ArrowStringValue for V {
    fn append_to<O: OffsetSizeTrait>(&self, builder: &mut GenericStringBuilder<O>) {
        builder.append_option(self.string_value());
    }
}

impl ArrowStringValue for BaseEntryId {
    fn append_to<O: OffsetSizeTrait>(&self, builder: &mut GenericStringBuilder<O>) {
        use std::fmt::Write as _;

        write!(builder, "{self}").expect("formatting into Arrow is infallible");
        builder.append_value("");
    }
}

impl ArrowStringValue for BlobId {
    fn append_to<O: OffsetSizeTrait>(&self, builder: &mut GenericStringBuilder<O>) {
        use std::fmt::Write as _;

        write!(builder, "{self}").expect("formatting into Arrow is infallible");
        builder.append_value("");
    }
}

impl ArrowStringValue for Option<BlobId> {
    fn append_to<O: OffsetSizeTrait>(&self, builder: &mut GenericStringBuilder<O>) {
        match self {
            Some(value) => value.append_to(builder),
            None => builder.append_null(),
        }
    }
}

impl ArrowStringValue for InvocationId {
    fn append_to<O: OffsetSizeTrait>(&self, builder: &mut GenericStringBuilder<O>) {
        use std::fmt::Write as _;

        write!(builder, "{self}").expect("formatting into Arrow is infallible");
        builder.append_value("");
    }
}

impl ArrowStringValue for Option<BaseEntryId> {
    fn append_to<O: OffsetSizeTrait>(&self, builder: &mut GenericStringBuilder<O>) {
        match self {
            Some(value) => value.append_to(builder),
            None => builder.append_null(),
        }
    }
}

impl ArrowStringValue for CanonicalEntryId {
    fn append_to<O: OffsetSizeTrait>(&self, builder: &mut GenericStringBuilder<O>) {
        use std::fmt::Write as _;

        write!(builder, "{self}").expect("formatting into Arrow is infallible");
        builder.append_value("");
    }
}

impl ArrowStringValue for VQueueId {
    fn append_to<O: OffsetSizeTrait>(&self, builder: &mut GenericStringBuilder<O>) {
        use std::fmt::Write as _;

        write!(builder, "{self}").expect("formatting into Arrow is infallible");
        builder.append_value("");
    }
}

/// Borrows binary data or list elements, preserving NULL versus empty values.
#[doc(hidden)]
pub trait SliceValue {
    type Item;

    fn slice_value(&self) -> Option<&[Self::Item]>;
}

impl<V> SliceValue for Vec<V> {
    type Item = V;

    fn slice_value(&self) -> Option<&[V]> {
        Some(self)
    }
}

impl<V> SliceValue for [V] {
    type Item = V;

    fn slice_value(&self) -> Option<&[V]> {
        Some(self)
    }
}

impl<V: SliceValue + ?Sized> SliceValue for &V {
    type Item = V::Item;

    fn slice_value(&self) -> Option<&[Self::Item]> {
        (*self).slice_value()
    }
}

impl<V: SliceValue> SliceValue for Option<V> {
    type Item = V::Item;

    fn slice_value(&self) -> Option<&[Self::Item]> {
        self.as_ref().and_then(SliceValue::slice_value)
    }
}

#[doc(hidden)]
pub trait PrimitiveValue<V> {
    fn primitive_value(&self) -> Option<V>;
}

impl<V: Copy> PrimitiveValue<V> for V {
    fn primitive_value(&self) -> Option<V> {
        Some(*self)
    }
}

impl<V: Copy> PrimitiveValue<V> for Option<V> {
    fn primitive_value(&self) -> Option<V> {
        *self
    }
}

impl PrimitiveValue<f64> for crate::selection::OrderedF64 {
    fn primitive_value(&self) -> Option<f64> {
        Some(self.0)
    }
}

impl PrimitiveValue<f64> for Option<crate::selection::OrderedF64> {
    fn primitive_value(&self) -> Option<f64> {
        self.as_ref().and_then(PrimitiveValue::primitive_value)
    }
}

impl PrimitiveValue<i64> for MillisSinceEpoch {
    fn primitive_value(&self) -> Option<i64> {
        Some(self.as_u64() as i64)
    }
}

impl PrimitiveValue<i64> for Option<MillisSinceEpoch> {
    fn primitive_value(&self) -> Option<i64> {
        self.as_ref().and_then(PrimitiveValue::primitive_value)
    }
}

/// Size the next batch from the previous one, including variable-width children.
/// Rebuilding must preserve Arrow metadata, notably the timestamp timezone.
#[doc(hidden)]
pub trait BuilderCapacity: ArrayBuilder {
    type Capacity;

    fn capacity_for_next_batch(&self) -> Self::Capacity;
    fn with_capacity(capacity: Self::Capacity, data_type: &DataType) -> Self;

    fn finish_and_new(&mut self) -> ArrayRef
    where
        Self: Sized,
    {
        let capacity = self.capacity_for_next_batch();
        let array = self.finish();
        *self = Self::with_capacity(capacity, array.data_type());
        array
    }
}

impl<T: ByteArrayType> BuilderCapacity for GenericByteBuilder<T> {
    type Capacity = (usize, usize);

    fn capacity_for_next_batch(&self) -> Self::Capacity {
        (self.len(), self.values_slice().len())
    }

    fn with_capacity((rows, bytes): Self::Capacity, _: &DataType) -> Self {
        Self::with_capacity(rows, bytes)
    }
}

impl<T: ArrowPrimitiveType> BuilderCapacity for PrimitiveBuilder<T> {
    type Capacity = usize;

    fn capacity_for_next_batch(&self) -> Self::Capacity {
        self.len()
    }

    fn with_capacity(rows: usize, data_type: &DataType) -> Self {
        Self::with_capacity(rows).with_data_type(data_type.clone())
    }
}

impl BuilderCapacity for BooleanBuilder {
    type Capacity = usize;

    fn capacity_for_next_batch(&self) -> Self::Capacity {
        self.len()
    }

    fn with_capacity(rows: usize, _: &DataType) -> Self {
        Self::with_capacity(rows)
    }
}

impl<T: BuilderCapacity> BuilderCapacity for ListBuilder<T> {
    type Capacity = (usize, T::Capacity);

    fn capacity_for_next_batch(&self) -> Self::Capacity {
        (self.len(), self.values_ref().capacity_for_next_batch())
    }

    fn with_capacity((rows, items): Self::Capacity, data_type: &DataType) -> Self {
        let DataType::List(field) = data_type else {
            unreachable!("ListBuilder produces a List array")
        };
        Self::with_capacity(T::with_capacity(items, field.data_type()), rows)
            .with_field(field.clone())
    }
}
