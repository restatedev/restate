// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/// Declares a secondary index: its definition in the registry, its key's fields
/// in byte order with what each does for a read, what each key stores besides
/// itself, the order a merging read delivers, and the views it serves.
///
/// ```ignore
/// define_secondary_index!(
///     /// Entries in a known stage by stage and status, creation hour and
///     /// service, newest created first.
///     EntryByStatusCreated,
///     definition: "entry_by_status_created/1", // registered under this name
///     introduced: (1, 8, 2),                    // the Restate version that added it
///     family: ENTRY_INDEXES, apply: apply_entry_by_status_created,
///     // The key, in byte order after `xI | partition | index ID`:
///     key: EntryByStatusCreatedKey {
///         lane   stage:               asc  StageRankCodec,
///         lane   status:              asc  StatusCodec,
///         bucket created_hour:        desc ReverseRoughTimestampCodec = hour(created_at),
///         run    target_service_name: asc  ServiceNameCodec => str,
///                created_at:          desc ReverseUniqueTimestampCodec,
///         ref    canonical_id:             CanonicalEntryIdCodec,
///     },
///     value: EntryTargetValue { handler: Option<&str>, scope: Option<&str> },
///     lanes: KEYED_LANES,        // the stages and statuses it keys, in key order
///     delivers: created_at desc, // after merging lanes, buckets and runs
///     serves: [InvocationsByStatus, EntriesByStatusCreated],
/// );
/// ```
///
/// # The key
///
/// A key on disk is the index header, `xI | pad | partition | index ID`,
/// followed by the fields in this order (see the `index` module). Each line
/// gives a field's role, its name, its direction and its codec; the build checks
/// each direction against its codec's
/// ([`OrderedFieldCodec::DESCENDING`](crate::keys::OrderedFieldCodec::DESCENDING)):
///
/// | Role | What it does for a read |
/// |---|---|
/// | `lane` | a leading field with few values: a read opens one lane per value it needs and merges the lanes ([`crate::status_lanes`]) |
/// | `bucket` | derived from another field of the key, its source, `= hour(created_at)`: a read takes the buckets that can hold the source's values and merges the runs inside each ([`crate::ordered_runs`]); `hour` is the [`TimeBucket`](crate::index::TimeBucket) `HOUR`. The build checks that the source stores a time ([`bucket_source`](crate::index::bucket_source)) and that each view buckets the source's column |
/// | `run` | splits a bucket into runs, merged by the fields after it |
/// | none | an ordinary field |
/// | `ref` | the last field: the entry's identity, the index's `PrimaryKey`, which each view names as its reference; a read checks that it belongs to the partition it runs on |
///
/// `=> str` lets the encoder borrow a `&str`, as in `define_ordered_key!`.
///
/// # The rest
///
/// - `family:` and `apply:` register the definition: they generate its
///   [`IndexDefinition`](crate::registry::IndexDefinition) static, named after
///   the index (`ENTRY_BY_STATUS_CREATED`), with `apply` maintaining it on
///   writes, and the build checks that the family lists it. Leave them out for
///   an index the registry doesn't know, such as a test's.
/// - `value:` names what each key stores besides itself, an
///   [`IndexValue`](crate::index::IndexValue), with the fields of its borrowed
///   form (`EntryTargetValueRef`) typed: a field missing, extra, of another
///   type or optionality fails the build. Without it the index holds keys only.
/// - `lanes:` lists the lanes the key holds, in key order: its membership.
/// - `delivers:` names the order a read returns after merging lanes, buckets
///   and runs, `field asc|desc`, or `none`. It differs from the key order:
///   `hour ↓ │ service │ created_at ↓` sorts by hour, then service, and
///   delivers `created_at desc`.
/// - `serves:` lists the views of the index, each a table's reading of it
///   declared with `define_schema!`, optionally with the first release that
///   reads it, `View @ (1, 9, 0)`, when later than `introduced:`. For each, the
///   declaration generates its [`ViewBinding`](crate::index::ViewBinding),
///   checked against the view when the crate builds
///   ([`check_view`](crate::index::check_view)), and the key's selection for
///   it: [`PrepareKeySelection`](crate::keys::selection::PrepareKeySelection),
///   or, with lanes, [`PrepareLaneSelection`](crate::index::PrepareLaneSelection),
///   which reads the lanes the view's lane rule keeps. A selection restricts
///   each field through the column the view shows in it, with the field's
///   codec, so a codec of another type than its column's fails the build.
///
/// The declaration also generates, through `define_ordered_key!`, the key,
/// its borrowing `…KeyRef` and `…KeyView`, the prefix builder and the
/// field-by-field decoder; the physical table over that key, with
/// `PhysicalTable` and the snapshot reads every physical table gets; and
/// `SecondaryIndex` for the index and `SecondaryIndexKey` for its complete
/// keys (a prefix is not a key).
macro_rules! define_secondary_index {
    (
        $(#[$meta:meta])*
        $index:ident,
        definition: $definition:literal,
        introduced: ($major:literal, $minor:literal, $patch:literal),
        $(family: $family:ident, apply: $apply:path,)?
        key: $key:ident { $($fields:tt)* }
        $(, value: $value:ident $({ $($value_field:ident: $value_type:ty),* $(,)? })?)?
        $(, lanes: $lanes:ident)?
        $(, delivers: $delivers:ident $($direction:ident)?)?
        $(, serves: [$($view:ident $(@ ($view_major:literal, $view_minor:literal, $view_patch:literal))?),* $(,)?])?
        $(,)?
    ) => {
        crate::index::macros::define_secondary_index!(@key
            {
                [$(#[$meta])*] $index $definition [$major $minor $patch] $key
                [$($family $apply)?]
                [$($value $([$($value_field: $value_type),*])?)?]
                [$($($($value_field)*)?)?]
                [$($lanes)?]
                [$($delivers $($direction)?)?]
                [$($($view [$($view_major $view_minor $view_patch)?])*)?]
            }
            [] [] [] [] [] [];
            $($fields)*
        );
    };

    // The key's fields, one at a time, accumulating
    // `[ordered key fields] [roles] [fields' preparers] [lanes] [directions] [bucket sources]`.
    (@key $context:tt [$($ordered:tt)*] [$($roles:tt)*] [$($fields:tt)*] [$($lanes:tt)*] [$($directions:tt)*] [$($sources:tt)*];
        lane $field:ident: $direction:ident $codec:ty, $($rest:tt)*
    ) => {
        crate::index::macros::define_secondary_index!(@key $context
            [$($ordered)* $field: $codec,]
            [$($roles)* (stringify!($field), crate::index::Role::Lane(
                crate::index::macros::define_secondary_index!(@direction $direction)
            ))]
            [$($fields)* (column $codec)]
            [$($lanes)* ($field $codec)]
            [$($directions)* ($field $direction $codec)]
            [$($sources)*];
            $($rest)*
        );
    };
    (@key $context:tt [$($ordered:tt)*] [$($roles:tt)*] [$($fields:tt)*] [$($lanes:tt)*] [$($directions:tt)*] [$($sources:tt)*];
        bucket $field:ident: $direction:ident $codec:ty = $bucket:ident($source:ident), $($rest:tt)*
    ) => {
        crate::index::macros::define_secondary_index!(@key $context
            [$($ordered)* $field: $codec,]
            [$($roles)* (stringify!($field), crate::index::Role::Bucket(
                crate::index::macros::define_secondary_index!(@direction $direction),
                paste::paste!([<$bucket:upper>]),
                stringify!($source),
            ))]
            [$($fields)* (bucket $bucket $codec)]
            [$($lanes)*]
            [$($directions)* ($field $direction $codec)]
            [$($sources)* $source];
            $($rest)*
        );
    };
    (@key $context:tt [$($ordered:tt)*] [$($roles:tt)*] [$($fields:tt)*] [$($lanes:tt)*] [$($directions:tt)*] [$($sources:tt)*];
        run $field:ident: $direction:ident $codec:ty $(=> $borrowed:ty)?, $($rest:tt)*
    ) => {
        crate::index::macros::define_secondary_index!(@key $context
            [$($ordered)* $field: $codec $(=> $borrowed)?,]
            [$($roles)* (stringify!($field), crate::index::Role::Run(
                crate::index::macros::define_secondary_index!(@direction $direction)
            ))]
            [$($fields)* (column $codec)]
            [$($lanes)*]
            [$($directions)* ($field $direction $codec)]
            [$($sources)*];
            $($rest)*
        );
    };
    (@key $context:tt [$($ordered:tt)*] [$($roles:tt)*] [$($fields:tt)*] [$($lanes:tt)*] [$($directions:tt)*] [$($sources:tt)*];
        ref $field:ident: $codec:ty $(,)?
    ) => {
        crate::index::macros::define_secondary_index!(@emit $context
            [$($ordered)*]
            [$($roles)* (stringify!($field), crate::index::Role::Ref)]
            [$($fields)* (column $codec)]
            [$($lanes)*]
            [$($directions)*]
            [$($sources)*]
            ($field $codec)
        );
    };
    (@key $context:tt $ordered:tt $roles:tt $fields:tt $lanes:tt $directions:tt $sources:tt;
        ref $field:ident: $codec:ty, $($rest:tt)+
    ) => {
        compile_error!("the reference, `ref`, is the key's last field");
    };
    (@key $context:tt [$($ordered:tt)*] [$($roles:tt)*] [$($fields:tt)*] [$($lanes:tt)*] [$($directions:tt)*] [$($sources:tt)*];
        $field:ident: $direction:ident $codec:ty $(=> $borrowed:ty)?, $($rest:tt)*
    ) => {
        crate::index::macros::define_secondary_index!(@key $context
            [$($ordered)* $field: $codec $(=> $borrowed)?,]
            [$($roles)* (stringify!($field), crate::index::Role::Plain(
                crate::index::macros::define_secondary_index!(@direction $direction)
            ))]
            [$($fields)* (column $codec)]
            [$($lanes)*]
            [$($directions)* ($field $direction $codec)]
            [$($sources)*];
            $($rest)*
        );
    };
    (@key $context:tt $ordered:tt $roles:tt $fields:tt $lanes:tt $directions:tt $sources:tt;) => {
        compile_error!("the key's last field is its reference: `ref field: Codec`");
    };

    (@emit
        {
            [$(#[$meta:meta])*] $index:ident $definition:literal [$major:literal $minor:literal $patch:literal] $key:ident
            [$($family:ident $apply:path)?]
            [$($value:ident $([$($value_field:ident: $value_type:ty),*])?)?]
            $value_names:tt
            $lanes_const:tt
            $delivers:tt
            [$($view:ident [$($view_major:literal $view_minor:literal $view_patch:literal)?])*]
        }
        [$($field:ident: $codec:ty $(=> $borrowed:ty)?,)*]
        $roles:tt
        $fields:tt
        $lanes:tt
        [$(($directed:ident $direction:ident $directed_codec:ty))*]
        [$($source:ident)*]
        ($primary_key:ident $primary_type:ty)
    ) => {
        $(#[$meta])*
        pub enum $index {}

        crate::index::macros::define_secondary_index!(
            @identity $index, $primary_type, $definition, ($major, $minor, $patch), [$($value)?]
        );
        crate::index::macros::define_secondary_index!(
            @storage $index, $key; [$($field: $codec $(=> $borrowed)?,)*]; $primary_key: $primary_type
        );

        // Each field sorts as its codec does, and a bucket is derived from a
        // field of the key that stores a time its bucket takes. `check_view`
        // checks that each view buckets the same column.
        const _: () = {
            $(assert!(
                <$directed_codec as crate::keys::OrderedFieldCodec>::DESCENDING
                    == crate::index::macros::define_secondary_index!(@direction $direction).is_descending(),
                concat!("define_secondary_index: `", stringify!($directed), "` sorts as its codec does"),
            );)*
            $(paste::paste! {
                crate::index::bucket_source::<<$key as [<$key FieldCodecs>]>::[<$source:camel>]>();
            })*
        };

        $(
            paste::paste! {
                #[doc = concat!("The registry's definition of `", $definition, "`.")]
                pub(crate) static [<$index:snake:upper>]: crate::registry::IndexDefinition =
                    crate::registry::IndexDefinition {
                        name: $definition,
                        introduced: <$index as crate::index::RegisteredIndex>::INTRODUCED,
                        kind: crate::registry::IndexKind::Secondary,
                        apply: $apply,
                        can_fill: true,
                    };
            }
            const _: () = assert!(
                $family.lists($definition),
                concat!("define_secondary_index: `", stringify!($family), "` lists ", $definition),
            );
        )?

        // The value's fields, typed, are its borrowed form's.
        $($(paste::paste! {
            const _: for<'a> fn([<$value Ref>]<'a>) -> <$value as crate::index::IndexValue>::Ref<'a> =
                |value| value;
            const _: fn([<$value Ref>]<'_>) -> ($($value_type,)*) = |value| {
                let [<$value Ref>] { $($value_field),* } = value;
                ($($value_field,)*)
            };
        })?)?

        $(
            crate::index::macros::define_secondary_index!(@view
                $view [$($view_major $view_minor $view_patch)?] $index $key $definition
                $roles $value_names $delivers $fields $lanes $lanes_const
            );
        )*
    };

    // One view the index serves: its binding and the key's selection for it.
    (@view $view:ident [$($view_version:tt)*] $index:ident $key:ident $definition:literal
        [$($role:tt)*] [$($value_field:ident)*] $delivers:tt $fields:tt $lanes:tt $lanes_const:tt
    ) => {
        impl crate::index::ViewBinding for $view {
            type Key = $key;
            const DEFINITION: &'static str = $definition;
            const INTRODUCED: restate_types::SemanticRestateVersion =
                crate::index::macros::define_secondary_index!(@introduced $index [$($view_version)*]);
            const GATED: bool = true;
            const ROLES: &'static [(&'static str, crate::index::Role)] = &[$($role,)*];
            const VALUE: &'static [&'static str] = &[$(stringify!($value_field)),*];
            const DELIVERS: Option<(&'static str, restate_storage_query_api::schema::index::Direction)> =
                crate::index::macros::define_secondary_index!(@delivers $delivers);
            crate::index::macros::define_secondary_index!(@lanes $view $key $lanes_const);
        }
        const _: () = crate::index::check_view::<$view>();

        crate::index::macros::define_secondary_index!(@select $view $key $fields $lanes $lanes_const);
    };

    // A key with lanes states what each lane shows, as its view says, and how
    // many a read opens, by the view's lane rule.
    (@lanes $view:ident $key:ident []) => {};
    (@lanes $view:ident $key:ident [$lanes:ident]) => {
        const LANE_COLUMNS: &'static [restate_storage_query_api::schema::index::LaneColumn<
            restate_storage_query_api::schema::index::PrimaryColumnOf<Self>,
        >] = <$view as restate_storage_query_api::schema::index::LaneView>::LANE_COLUMNS;

        fn lanes(
            alternatives: &[restate_storage_query_api::selection::Selection<Self>],
        ) -> Option<crate::index::Lanes> {
            Some(crate::index::Lanes::new(
                <$key as crate::index::PrepareLaneSelection<$view>>::LANES.len(),
                <$key as crate::index::PrepareLaneSelection<$view>>::candidate_lanes(alternatives)
                    .map(|(stage, _)| stage),
            ))
        }
    };

    // A key without lanes binds a view's columns to its fields.
    (@select $view:ident $key:ident [$($field:tt)*] [] []) => {
        impl crate::keys::selection::PrepareKeySelection<$view> for $key {
            fn prepare_candidates(
                selection: &restate_storage_query_api::selection::Selection<$view>,
            ) -> crate::Result<crate::keys::selection::KeySelection<Self>> {
                // The key's fields, in byte order, each as its codec or bucket.
                let fields = ($(crate::index::macros::define_secondary_index!(@field $field),)*);
                crate::keys::selection::KeySelection::for_key_fields_with(
                    selection,
                    |clause, literals| $view::prepare_key_clause(clause, literals, fields),
                    |tag, literals| $view::prepare_key_bucket(selection, tag, literals, fields),
                )
            }
        }
    };
    // A key that leads with a stage and a status lane also pins them to a lane's.
    (@select $view:ident $key:ident [$($field:tt)*]
        [($stage:ident $stage_codec:ty) ($status:ident $status_codec:ty)] [$lanes:ident]
    ) => {
        impl crate::index::PrepareLaneSelection<$view> for $key {
            const LANES: &'static [restate_storage_query_api::schema::index::lane::Lane] = &$lanes;

            fn prepare_lane_candidates(
                selection: &restate_storage_query_api::selection::Selection<$view>,
                stages: &[restate_storage_api::vqueue_table::Stage],
                statuses: &[restate_storage_api::vqueue_table::Status],
            ) -> crate::Result<crate::keys::selection::KeySelection<Self>> {
                // The key's fields, in byte order, each as its codec or bucket.
                let fields = ($(crate::index::macros::define_secondary_index!(@field $field),)*);
                crate::keys::selection::KeySelection::for_key_fields_with(
                    selection,
                    |clause, literals| $view::prepare_key_clause(clause, literals, fields),
                    |tag, literals| {
                        if tag == stringify!($stage) {
                            return crate::index::binding::pin_lane::<$stage_codec>(stages, literals);
                        }
                        if tag == stringify!($status) {
                            return crate::index::binding::pin_lane::<$status_codec>(statuses, literals);
                        }
                        $view::prepare_key_bucket(selection, tag, literals, fields)
                    },
                )
            }
        }
    };
    (@select $view:ident $key:ident $fields:tt $lanes:tt $lanes_const:tt) => {
        compile_error!("a key with lanes leads with a stage and a status lane and lists them in `lanes:`");
    };

    // A field's preparer, which a selection passes to the view's hooks.
    (@field (column $codec:ty)) => { crate::index::binding::ColumnField::<$codec>::NEW };
    (@field (bucket $bucket:ident $codec:ty)) => {
        crate::index::binding::BucketField::<$codec>::new(paste::paste!([<$bucket:upper>]))
    };
    (@direction asc) => { restate_storage_query_api::schema::index::Direction::Asc };
    (@direction desc) => { restate_storage_query_api::schema::index::Direction::Desc };
    (@delivers []) => { None };
    (@delivers [none]) => { None };
    (@delivers [$field:ident $direction:ident]) => {
        Some((stringify!($field), crate::index::macros::define_secondary_index!(@direction $direction)))
    };
    (@introduced $index:ident []) => { <$index as crate::index::RegisteredIndex>::INTRODUCED };
    (@introduced $index:ident [$major:literal $minor:literal $patch:literal]) => {
        restate_types::SemanticRestateVersion::new($major, $minor, $patch)
    };

    (@value) => { () };
    (@value $value:ty) => { $value };

    (@identity $index:ident, $primary_type:ty, $definition:literal, ($major:literal, $minor:literal, $patch:literal), [$($value:ty)?]) => {
        impl crate::index::SecondaryIndex for $index {
            type PrimaryKey = <$primary_type as crate::keys::FieldCodec>::Value;
            type Scope = crate::keys::header::IndexScope;
            type Value = crate::index::macros::define_secondary_index!(@value $($value)?);

            fn scope(
                metadata: &crate::table::ReadMetadata<'_>,
            ) -> crate::Result<crate::keys::header::IndexScope> {
                Ok(crate::keys::header::IndexScope {
                    partition: metadata.partition.partition_id,
                    index: metadata.complete_index(
                        $definition,
                        crate::registry::IndexKind::Secondary,
                    )?,
                })
            }

            fn prefix(scope: crate::keys::header::IndexScope) -> crate::keys::IndexKeyPrefix {
                crate::keys::IndexKeyPrefix::new(scope.partition, scope.index)
            }
        }

        impl crate::index::RegisteredIndex for $index {
            const DEFINITION: &'static str = $definition;
            const INTRODUCED: restate_types::SemanticRestateVersion =
                restate_types::SemanticRestateVersion::new($major, $minor, $patch);
        }
    };

    (@storage $index:ident, $key:ident;
        [$($field:ident: $codec:ty $(=> $borrowed:ty)?,)*];
        $primary_key:ident: $primary_type:ty
    ) => {
        crate::keys::macros::define_ordered_key!(
            $key,
            key_kind: crate::keys::KeyKind::SecondaryIndex,
            context: <$index as crate::index::SecondaryIndex>::Scope,
            start: |scope: &<$index as crate::index::SecondaryIndex>::Scope, buffer: &mut _| {
                let prefix = <$index as crate::index::SecondaryIndex>::prefix(*scope);
                bytes::BufMut::put_slice(buffer, zerocopy::IntoBytes::as_bytes(&prefix));
            },
            fields {
                $($field: $codec $(=> $borrowed)?,)*
                $primary_key: $primary_type,
            }
        );

        impl crate::keys::header::KeySchema for $key {
            type Header = crate::keys::IndexKeyHeader<$index>;
        }

        impl restate_storage_query_api::Table for $index {
            type Record<'a> = (crate::keys::KeyDecoder<'a, $key>, &'a [u8]);
            type Scan = crate::keys::selection::KeySelection<$key>;
        }

        impl crate::index::SecondaryIndexKey for $key {
            type Index = $index;

            fn primary_key(&self) -> &<$index as crate::index::SecondaryIndex>::PrimaryKey {
                &self.$primary_key
            }
        }

        impl crate::table::PhysicalTable for $index {
            type Key = $key;

            fn owns_record(
                key: crate::keys::KeyDecoder<'_, $key>,
                metadata: &crate::table::ReadMetadata<'_>,
            ) -> crate::Result<bool> {
                use std::ops::RangeBounds as _;

                // Index-header ownership alone does not exclude foreign
                // primary keys retained by a partition split.
                let view = key.take_all()?;
                let id = view.$primary_key.decode()?;
                Ok(metadata.partition.key_range.contains(&id.partition_key()))
            }
        }

        paste::paste! {
            impl crate::index::SecondaryIndexKey for [<$key Ref>]<'_> {
                type Index = $index;

                fn primary_key(&self) -> &<$index as crate::index::SecondaryIndex>::PrimaryKey {
                    &self.$primary_key
                }
            }
        }
    };
}

#[allow(unused_imports)] // See above.
pub(crate) use define_secondary_index;
