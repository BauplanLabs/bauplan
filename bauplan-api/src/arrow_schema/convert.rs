//! The conversions between the json shape and the schemas of `arrow-schema`.

use std::sync::Arc;

use arrow_schema::{
    ArrowError, DataType, Field, FieldRef, Fields, IntervalUnit, Schema, TimeUnit, UnionFields,
    UnionMode,
};

use super::{
    ArrowField, ArrowIntervalUnit, ArrowSchema, ArrowTimeUnit, ArrowType, ArrowUnionField,
    ArrowUnionMode,
};

impl From<&Schema> for ArrowSchema {
    fn from(schema: &Schema) -> Self {
        Self {
            fields: schema.fields().iter().map(|f| f.as_ref().into()).collect(),
            metadata: schema.metadata().clone().into(),
        }
    }
}

impl TryFrom<ArrowSchema> for Schema {
    type Error = ArrowError;

    fn try_from(schema: ArrowSchema) -> Result<Self, ArrowError> {
        let fields = to_fields(schema.fields)?;
        Ok(Self::new(fields).with_metadata(schema.metadata))
    }
}

impl From<&Field> for ArrowField {
    fn from(field: &Field) -> Self {
        Self {
            name: field.name().clone(),
            data_type: field.data_type().into(),
            nullable: field.is_nullable(),
            dictionary_ordered: field.dict_is_ordered().unwrap_or(false),
            metadata: field.metadata().clone().into(),
        }
    }
}

impl TryFrom<ArrowField> for Field {
    type Error = ArrowError;

    fn try_from(field: ArrowField) -> Result<Self, ArrowError> {
        let data_type = field.data_type.try_into()?;
        Ok(Self::new(field.name, data_type, field.nullable)
            .with_dict_is_ordered(field.dictionary_ordered)
            .with_metadata(field.metadata))
    }
}

impl From<&DataType> for ArrowType {
    fn from(data_type: &DataType) -> Self {
        match data_type {
            DataType::Null => Self::Null,
            DataType::Boolean => Self::Boolean,
            DataType::Int8 => Self::Int8,
            DataType::Int16 => Self::Int16,
            DataType::Int32 => Self::Int32,
            DataType::Int64 => Self::Int64,
            DataType::UInt8 => Self::UInt8,
            DataType::UInt16 => Self::UInt16,
            DataType::UInt32 => Self::UInt32,
            DataType::UInt64 => Self::UInt64,
            DataType::Float16 => Self::Float16,
            DataType::Float32 => Self::Float32,
            DataType::Float64 => Self::Float64,
            DataType::Timestamp(unit, tz) => Self::Timestamp {
                unit: (*unit).into(),
                tz: tz.as_ref().map(|tz| tz.to_string()),
            },
            DataType::Date32 => Self::Date32,
            DataType::Date64 => Self::Date64,
            DataType::Time32(unit) => Self::Time32((*unit).into()),
            DataType::Time64(unit) => Self::Time64((*unit).into()),
            DataType::Duration(unit) => Self::Duration((*unit).into()),
            DataType::Interval(unit) => Self::Interval((*unit).into()),
            DataType::Binary => Self::Binary,
            DataType::FixedSizeBinary(size) => Self::FixedSizeBinary(*size),
            DataType::LargeBinary => Self::LargeBinary,
            DataType::BinaryView => Self::BinaryView,
            DataType::Utf8 => Self::Utf8,
            DataType::LargeUtf8 => Self::LargeUtf8,
            DataType::Utf8View => Self::Utf8View,
            DataType::List(field) => Self::List(to_json_field_ref(field)),
            DataType::ListView(field) => Self::ListView(to_json_field_ref(field)),
            DataType::FixedSizeList(field, size) => Self::FixedSizeList {
                field: to_json_field_ref(field),
                size: *size,
            },
            DataType::LargeList(field) => Self::LargeList(to_json_field_ref(field)),
            DataType::LargeListView(field) => Self::LargeListView(to_json_field_ref(field)),
            DataType::Struct(fields) => {
                Self::Struct(fields.iter().map(|f| f.as_ref().into()).collect())
            }
            DataType::Union(fields, mode) => Self::Union {
                mode: (*mode).into(),
                fields: fields
                    .iter()
                    .map(|(id, field)| ArrowUnionField {
                        id,
                        field: field.as_ref().into(),
                    })
                    .collect(),
            },
            DataType::Dictionary(key, value) => Self::Dictionary {
                key: Box::new(key.as_ref().into()),
                value: Box::new(value.as_ref().into()),
            },
            DataType::Decimal32(precision, scale) => Self::Decimal32 {
                precision: *precision,
                scale: *scale,
            },
            DataType::Decimal64(precision, scale) => Self::Decimal64 {
                precision: *precision,
                scale: *scale,
            },
            DataType::Decimal128(precision, scale) => Self::Decimal128 {
                precision: *precision,
                scale: *scale,
            },
            DataType::Decimal256(precision, scale) => Self::Decimal256 {
                precision: *precision,
                scale: *scale,
            },
            DataType::Map(entries, keys_sorted) => Self::Map {
                entries: to_json_field_ref(entries),
                keys_sorted: *keys_sorted,
            },
            DataType::RunEndEncoded(run_ends, values) => Self::RunEndEncoded {
                run_ends: to_json_field_ref(run_ends),
                values: to_json_field_ref(values),
            },
        }
    }
}

impl TryFrom<ArrowType> for DataType {
    type Error = ArrowError;

    fn try_from(arrow_type: ArrowType) -> Result<Self, ArrowError> {
        Ok(match arrow_type {
            ArrowType::Null => Self::Null,
            ArrowType::Boolean => Self::Boolean,
            ArrowType::Int8 => Self::Int8,
            ArrowType::Int16 => Self::Int16,
            ArrowType::Int32 => Self::Int32,
            ArrowType::Int64 => Self::Int64,
            ArrowType::UInt8 => Self::UInt8,
            ArrowType::UInt16 => Self::UInt16,
            ArrowType::UInt32 => Self::UInt32,
            ArrowType::UInt64 => Self::UInt64,
            ArrowType::Float16 => Self::Float16,
            ArrowType::Float32 => Self::Float32,
            ArrowType::Float64 => Self::Float64,
            ArrowType::Timestamp { unit, tz } => Self::Timestamp(unit.into(), tz.map(Arc::from)),
            ArrowType::Date32 => Self::Date32,
            ArrowType::Date64 => Self::Date64,
            ArrowType::Time32(unit) => Self::Time32(unit.into()),
            ArrowType::Time64(unit) => Self::Time64(unit.into()),
            ArrowType::Duration(unit) => Self::Duration(unit.into()),
            ArrowType::Interval(unit) => Self::Interval(unit.into()),
            ArrowType::Binary => Self::Binary,
            ArrowType::FixedSizeBinary(size) => Self::FixedSizeBinary(size),
            ArrowType::LargeBinary => Self::LargeBinary,
            ArrowType::BinaryView => Self::BinaryView,
            ArrowType::Utf8 => Self::Utf8,
            ArrowType::LargeUtf8 => Self::LargeUtf8,
            ArrowType::Utf8View => Self::Utf8View,
            ArrowType::List(field) => Self::List(to_field_ref(*field)?),
            ArrowType::ListView(field) => Self::ListView(to_field_ref(*field)?),
            ArrowType::FixedSizeList { field, size } => {
                Self::FixedSizeList(to_field_ref(*field)?, size)
            }
            ArrowType::LargeList(field) => Self::LargeList(to_field_ref(*field)?),
            ArrowType::LargeListView(field) => Self::LargeListView(to_field_ref(*field)?),
            ArrowType::Struct(fields) => Self::Struct(to_fields(fields)?),
            ArrowType::Union { mode, fields } => {
                let ids: Vec<i8> = fields.iter().map(|f| f.id).collect();
                let fields = fields
                    .into_iter()
                    .map(|f| Field::try_from(f.field))
                    .collect::<Result<Vec<_>, _>>()?;
                Self::Union(UnionFields::try_new(ids, fields)?, mode.into())
            }
            ArrowType::Dictionary { key, value } => {
                Self::Dictionary(Box::new((*key).try_into()?), Box::new((*value).try_into()?))
            }
            ArrowType::Decimal32 { precision, scale } => Self::Decimal32(precision, scale),
            ArrowType::Decimal64 { precision, scale } => Self::Decimal64(precision, scale),
            ArrowType::Decimal128 { precision, scale } => Self::Decimal128(precision, scale),
            ArrowType::Decimal256 { precision, scale } => Self::Decimal256(precision, scale),
            ArrowType::Map {
                entries,
                keys_sorted,
            } => Self::Map(to_field_ref(*entries)?, keys_sorted),
            ArrowType::RunEndEncoded { run_ends, values } => {
                Self::RunEndEncoded(to_field_ref(*run_ends)?, to_field_ref(*values)?)
            }
            ArrowType::Unknown(value) => {
                return Err(ArrowError::SchemaError(format!("unknown type {value}")));
            }
        })
    }
}

impl From<TimeUnit> for ArrowTimeUnit {
    fn from(unit: TimeUnit) -> Self {
        match unit {
            TimeUnit::Second => Self::Second,
            TimeUnit::Millisecond => Self::Millisecond,
            TimeUnit::Microsecond => Self::Microsecond,
            TimeUnit::Nanosecond => Self::Nanosecond,
        }
    }
}

impl From<ArrowTimeUnit> for TimeUnit {
    fn from(unit: ArrowTimeUnit) -> Self {
        match unit {
            ArrowTimeUnit::Second => Self::Second,
            ArrowTimeUnit::Millisecond => Self::Millisecond,
            ArrowTimeUnit::Microsecond => Self::Microsecond,
            ArrowTimeUnit::Nanosecond => Self::Nanosecond,
        }
    }
}

impl From<IntervalUnit> for ArrowIntervalUnit {
    fn from(unit: IntervalUnit) -> Self {
        match unit {
            IntervalUnit::YearMonth => Self::YearMonth,
            IntervalUnit::DayTime => Self::DayTime,
            IntervalUnit::MonthDayNano => Self::MonthDayNano,
        }
    }
}

impl From<ArrowIntervalUnit> for IntervalUnit {
    fn from(unit: ArrowIntervalUnit) -> Self {
        match unit {
            ArrowIntervalUnit::YearMonth => Self::YearMonth,
            ArrowIntervalUnit::DayTime => Self::DayTime,
            ArrowIntervalUnit::MonthDayNano => Self::MonthDayNano,
        }
    }
}

impl From<UnionMode> for ArrowUnionMode {
    fn from(mode: UnionMode) -> Self {
        match mode {
            UnionMode::Sparse => Self::Sparse,
            UnionMode::Dense => Self::Dense,
        }
    }
}

impl From<ArrowUnionMode> for UnionMode {
    fn from(mode: ArrowUnionMode) -> Self {
        match mode {
            ArrowUnionMode::Sparse => Self::Sparse,
            ArrowUnionMode::Dense => Self::Dense,
        }
    }
}

fn to_json_field_ref(field: &FieldRef) -> Box<ArrowField> {
    Box::new(field.as_ref().into())
}

fn to_field_ref(field: ArrowField) -> Result<FieldRef, ArrowError> {
    Ok(Arc::new(field.try_into()?))
}

fn to_fields(fields: Vec<ArrowField>) -> Result<Fields, ArrowError> {
    fields.into_iter().map(Field::try_from).collect()
}

#[cfg(test)]
mod test {
    use serde_json::json;

    use super::*;

    /// A schema with every arrow type in it, nested where it makes sense.
    fn every_type() -> Schema {
        let item = Arc::new(Field::new("item", DataType::Int32, true));
        let entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Float64, true),
            ])),
            false,
        ));

        let flat = [
            DataType::Null,
            DataType::Boolean,
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Float16,
            DataType::Float32,
            DataType::Float64,
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            DataType::Date32,
            DataType::Date64,
            DataType::Time32(TimeUnit::Second),
            DataType::Time64(TimeUnit::Nanosecond),
            DataType::Duration(TimeUnit::Millisecond),
            DataType::Interval(IntervalUnit::YearMonth),
            DataType::Interval(IntervalUnit::DayTime),
            DataType::Interval(IntervalUnit::MonthDayNano),
            DataType::Binary,
            DataType::FixedSizeBinary(16),
            DataType::LargeBinary,
            DataType::BinaryView,
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Utf8View,
            DataType::List(item.clone()),
            DataType::ListView(item.clone()),
            DataType::FixedSizeList(item.clone(), 3),
            DataType::LargeList(item.clone()),
            DataType::LargeListView(item.clone()),
            DataType::Struct(Fields::from(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::List(item.clone()), true),
            ])),
            DataType::Union(
                UnionFields::try_new(
                    [0, 7],
                    [
                        Field::new("i", DataType::Int32, true),
                        Field::new("s", DataType::Utf8, true),
                    ],
                )
                .unwrap(),
                UnionMode::Dense,
            ),
            DataType::Union(
                UnionFields::try_new([1], [Field::new("f", DataType::Float32, true)]).unwrap(),
                UnionMode::Sparse,
            ),
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
            DataType::Decimal32(9, 2),
            DataType::Decimal64(18, 4),
            DataType::Decimal128(38, 10),
            DataType::Decimal256(76, 0),
            DataType::Map(entries, true),
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, false)),
                item,
            ),
        ];

        let mut fields: Vec<Field> = flat
            .into_iter()
            .enumerate()
            .map(|(i, data_type)| Field::new(format!("f{i}"), data_type, true))
            .collect();

        fields.push(
            Field::new(
                "ordered",
                DataType::Dictionary(Box::new(DataType::Int16), Box::new(DataType::Utf8)),
                false,
            )
            .with_dict_is_ordered(true),
        );
        fields.push(
            Field::new("uuid", DataType::FixedSizeBinary(16), false)
                .with_metadata([("ARROW:extension:name", "arrow.uuid")]),
        );

        Schema::new(fields).with_metadata([("origin", "test")])
    }

    #[test]
    fn round_trip() {
        let schema = every_type();

        let json = serde_json::to_string(&ArrowSchema::from(&schema)).unwrap();
        let back: ArrowSchema = serde_json::from_str(&json).unwrap();

        assert_eq!(Schema::try_from(back).unwrap(), schema);
    }

    #[test]
    fn json_shape() {
        for (data_type, expected) in [
            (DataType::Int64, json!("int64")),
            (DataType::UInt8, json!("uint8")),
            (DataType::Utf8View, json!("utf8_view")),
            (
                DataType::Timestamp(TimeUnit::Microsecond, None),
                json!({"timestamp": {"unit": "us"}}),
            ),
            (
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                json!({"timestamp": {"unit": "ns", "tz": "UTC"}}),
            ),
            (
                DataType::Time64(TimeUnit::Microsecond),
                json!({"time64": "us"}),
            ),
            (
                DataType::Interval(IntervalUnit::MonthDayNano),
                json!({"interval": "month_day_nano"}),
            ),
            (
                DataType::Decimal128(10, 2),
                json!({"decimal128": {"precision": 10, "scale": 2}}),
            ),
            (
                DataType::FixedSizeBinary(16),
                json!({"fixed_size_binary": 16}),
            ),
            (
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                json!({"list": {"name": "item", "type": "utf8", "nullable": true}}),
            ),
            (
                DataType::Struct(Fields::from(vec![Field::new(
                    "a",
                    DataType::Boolean,
                    false,
                )])),
                json!({"struct": [{"name": "a", "type": "boolean", "nullable": false}]}),
            ),
            (
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                json!({"dictionary": {"key": "int32", "value": "utf8"}}),
            ),
            (
                DataType::Union(
                    UnionFields::try_new([3], [Field::new("i", DataType::Int32, true)]).unwrap(),
                    UnionMode::Dense,
                ),
                json!({"union": {
                    "mode": "dense",
                    "fields": [{"id": 3, "field": {"name": "i", "type": "int32", "nullable": true}}],
                }}),
            ),
        ] {
            assert_eq!(
                serde_json::to_value(ArrowType::from(&data_type)).unwrap(),
                expected,
                "{data_type}"
            );
        }
    }

    #[test]
    fn field_shape() {
        let plain = Field::new("x", DataType::Int32, true);
        assert_eq!(
            serde_json::to_value(ArrowField::from(&plain)).unwrap(),
            json!({"name": "x", "type": "int32", "nullable": true})
        );

        let rich = Field::new(
            "d",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
            false,
        )
        .with_dict_is_ordered(true)
        .with_metadata([("k", "v")]);
        assert_eq!(
            serde_json::to_value(ArrowField::from(&rich)).unwrap(),
            json!({
                "name": "d",
                "type": {"dictionary": {"key": "int8", "value": "utf8"}},
                "nullable": false,
                "dictionary_ordered": true,
                "metadata": {"k": "v"},
            })
        );
    }

    #[test]
    fn defaults() {
        let field: ArrowField =
            serde_json::from_value(json!({"name": "x", "type": "int32", "nullable": false}))
                .unwrap();
        assert_eq!(
            Field::try_from(field).unwrap(),
            Field::new("x", DataType::Int32, false)
        );

        let schema: ArrowSchema = serde_json::from_value(json!({"fields": []})).unwrap();
        assert_eq!(Schema::try_from(schema).unwrap(), Schema::empty());
    }

    #[test]
    fn unknown_types() -> anyhow::Result<()> {
        for unknown in [
            json!("int128"),
            json!({"timestamp": "us"}),
            json!({"list": "int32"}),
        ] {
            let parsed: ArrowType = serde_json::from_value(unknown.clone())?;
            assert_eq!(parsed, ArrowType::Unknown(unknown.clone()));
            assert!(DataType::try_from(parsed).is_err(), "{unknown}");
        }

        Ok(())
    }

    /// The json is well formed, but arrow refuses two members with the same
    /// type id.
    #[test]
    fn bad_union() {
        let member = ArrowField::from(&Field::new("x", DataType::Int32, true));
        let union = ArrowType::Union {
            mode: ArrowUnionMode::Dense,
            fields: vec![
                ArrowUnionField {
                    id: 1,
                    field: member.clone(),
                },
                ArrowUnionField {
                    id: 1,
                    field: member,
                },
            ],
        };
        assert!(DataType::try_from(union).is_err());
    }
}
