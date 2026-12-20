//! Adapts Arrow data produced by other engines to the types the encoder reads.
//!
//! The encoder skips any column whose type it does not recognise. That is
//! unsafe for data ptars did not produce itself: [`normalize_struct`] converts
//! the representations that carry the same values, and reports everything else
//! as an error instead of dropping it.

use std::sync::Arc;

use arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::compute::cast;
use arrow_array::{make_array, Array, ArrayRef, LargeListArray, ListArray, MapArray, StructArray};
use arrow_schema::{ArrowError, DataType, Field, Fields};
use prost_reflect::{FieldDescriptor, Kind, MessageDescriptor};

use crate::arrow_to_proto::can_encode_field;

/// Convert `array` so that every one of its columns can be encoded as a field
/// of `descriptor`.
///
/// - String and binary views, and dictionaries, become large strings/binaries.
/// - Lists of two-field structs become maps where the field is a map.
/// - Fixed size lists become lists.
/// - Columns of type `Null` are removed, which leaves the field unset.
///
/// Fields of the message that have no column are left unset. A column that
/// matches no field, or whose type does not fit its field, is an error.
pub fn normalize_struct(
    array: &StructArray,
    descriptor: &MessageDescriptor,
) -> Result<StructArray, ArrowError> {
    normalize_message(array, descriptor, "")
}

fn normalize_message(
    array: &StructArray,
    descriptor: &MessageDescriptor,
    path: &str,
) -> Result<StructArray, ArrowError> {
    let mut fields = Vec::with_capacity(array.num_columns());
    let mut columns = Vec::with_capacity(array.num_columns());
    for (arrow_field, column) in array.fields().iter().zip(array.columns()) {
        let name = arrow_field.name();
        let path = if path.is_empty() {
            name.clone()
        } else {
            format!("{path}.{name}")
        };
        let field = descriptor.get_field_by_name(name).ok_or_else(|| {
            ArrowError::SchemaError(format!(
                "field '{path}' does not exist in message '{}'",
                descriptor.full_name()
            ))
        })?;
        if is_untyped_null(column.data_type()) {
            continue;
        }
        let column = normalize_field(column, &field, &path)?;
        fields.push(Field::new(name, column.data_type().clone(), true));
        columns.push(column);
    }
    StructArray::try_new_with_length(
        Fields::from(fields),
        columns,
        array.nulls().cloned(),
        array.len(),
    )
}

/// Whether a column can only hold nulls, or lists of nulls.
fn is_untyped_null(data_type: &DataType) -> bool {
    match data_type {
        DataType::Null => true,
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            f.data_type() == &DataType::Null
        }
        _ => false,
    }
}

fn normalize_field(
    array: &ArrayRef,
    field: &FieldDescriptor,
    path: &str,
) -> Result<ArrayRef, ArrowError> {
    let normalized = if field.is_map() {
        normalize_map(array, field, path)?
    } else if field.is_list() {
        normalize_list(array, &field.kind(), path)?
    } else {
        normalize_value(array, &field.kind(), path)?
    };
    if can_encode_field(field, normalized.as_ref()) {
        Ok(normalized)
    } else {
        Err(ArrowError::SchemaError(format!(
            "field '{path}' of type {} cannot be encoded as protobuf field '{}' ({})",
            array.data_type(),
            field.full_name(),
            describe(field),
        )))
    }
}

fn describe(field: &FieldDescriptor) -> String {
    let kind = format!("{:?}", field.kind());
    if field.is_map() {
        format!("map {kind}")
    } else if field.is_list() {
        format!("repeated {kind}")
    } else {
        kind
    }
}

/// Normalize a singular value, or the elements of a list or map.
fn normalize_value(array: &ArrayRef, kind: &Kind, path: &str) -> Result<ArrayRef, ArrowError> {
    match array.data_type() {
        DataType::Utf8View => cast(array, &DataType::LargeUtf8),
        DataType::BinaryView => cast(array, &DataType::LargeBinary),
        DataType::Dictionary(_, values) => match values.as_ref() {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                cast(array, &DataType::LargeUtf8)
            }
            _ => Ok(array.clone()),
        },
        DataType::Struct(_) => match kind {
            Kind::Message(descriptor) => {
                let array = downcast::<StructArray>(array);
                Ok(Arc::new(normalize_message(array, descriptor, path)?))
            }
            _ => Ok(array.clone()),
        },
        _ => Ok(array.clone()),
    }
}

fn normalize_list(array: &ArrayRef, kind: &Kind, path: &str) -> Result<ArrayRef, ArrowError> {
    let element = |values: &ArrayRef| -> Result<(Arc<Field>, ArrayRef), ArrowError> {
        let values = normalize_value(values, kind, path)?;
        let field = Arc::new(Field::new("item", values.data_type().clone(), true));
        Ok((field, values))
    };
    match array.data_type() {
        DataType::List(_) => {
            let list = downcast::<ListArray>(array);
            let (field, values) = element(list.values())?;
            let nulls = list.nulls().cloned();
            let list = ListArray::try_new(field, list.offsets().clone(), values, nulls)?;
            Ok(Arc::new(list))
        }
        DataType::LargeList(_) => {
            let list = downcast::<LargeListArray>(array);
            let (field, values) = element(list.values())?;
            let nulls = list.nulls().cloned();
            let list = LargeListArray::try_new(field, list.offsets().clone(), values, nulls)?;
            Ok(Arc::new(list))
        }
        DataType::FixedSizeList(item, _) => normalize_list(
            &cast(array, &DataType::LargeList(item.clone()))?,
            kind,
            path,
        ),
        _ => Ok(array.clone()),
    }
}

fn normalize_map(
    array: &ArrayRef,
    field: &FieldDescriptor,
    path: &str,
) -> Result<ArrayRef, ArrowError> {
    let (entries, offsets) = match array.data_type() {
        DataType::Map(_, _) => {
            let map = downcast::<MapArray>(array);
            let offsets = map.offsets().iter().map(|o| *o as i64).collect();
            (Arc::new(map.entries().clone()) as ArrayRef, offsets)
        }
        DataType::List(_) => {
            let list = downcast::<ListArray>(array);
            let offsets = list.offsets().iter().map(|o| *o as i64).collect();
            (list.values().clone(), offsets)
        }
        DataType::LargeList(_) => {
            let list = downcast::<LargeListArray>(array);
            (list.values().clone(), list.offsets().to_vec())
        }
        _ => return Ok(array.clone()),
    };
    let Some(entries) = entries.as_any().downcast_ref::<StructArray>() else {
        return Ok(array.clone());
    };
    build_map(entries, offsets, array.nulls(), field, path)
}

fn build_map(
    entries: &StructArray,
    offsets: Vec<i64>,
    nulls: Option<&NullBuffer>,
    field: &FieldDescriptor,
    path: &str,
) -> Result<ArrayRef, ArrowError> {
    let Kind::Message(entry) = field.kind() else {
        unreachable!("the kind of a map field is its entry message")
    };
    let error = |reason: &str| ArrowError::SchemaError(format!("map field '{path}' {reason}"));
    let (Some(keys), Some(values), 2) = (
        entries.column_by_name("key"),
        entries.column_by_name("value"),
        entries.num_columns(),
    ) else {
        return Err(error(
            "must have exactly two entry fields, 'key' and 'value'",
        ));
    };

    // Keep only the entries the rows refer to, then rebase the offsets on them:
    // a sliced list still carries all of its values.
    let (first, last) = (offsets[0], offsets[offsets.len() - 1]);
    let (start, len) = (first as usize, (last - first) as usize);
    if i32::try_from(len).is_err() {
        return Err(error("has more than 2^31 - 1 entries in a single array"));
    }
    let entry_nulls = entries.nulls().map(|n| n.slice(start, len));
    let keys = keys.slice(start, len);
    let values = values.slice(start, len);
    let offsets: Vec<i32> = offsets.iter().map(|o| (o - first) as i32).collect();

    // Entries hidden under a null row are never read, so only visible ones count.
    let missing = |nulls: Option<&NullBuffer>| nulls.filter(|n| n.null_count() > 0).cloned();
    let invalid = [missing(entry_nulls.as_ref()), missing(keys.nulls())];
    for (row, range) in offsets.windows(2).enumerate() {
        if invalid.iter().all(Option::is_none) {
            break;
        }
        if nulls.is_some_and(|n| n.is_null(row)) {
            continue;
        }
        for i in range[0] as usize..range[1] as usize {
            if invalid.iter().flatten().any(|n| n.is_null(i)) {
                return Err(error("has a null entry or a null key"));
            }
        }
    }

    let key_kind = entry.map_entry_key_field().kind();
    let value_kind = entry.map_entry_value_field().kind();
    let keys = normalize_value(&keys, &key_kind, &format!("{path}.key"))?;
    // Arrow maps cannot hold null keys, and any that remain are never read.
    let keys = make_array(keys.to_data().into_builder().nulls(None).build()?);
    let values = normalize_value(&values, &value_kind, &format!("{path}.value"))?;
    let fields = Fields::from(vec![
        Field::new("key", keys.data_type().clone(), false),
        Field::new("value", values.data_type().clone(), true),
    ]);
    let entries = StructArray::try_new(fields, vec![keys, values], None)?;
    let map = MapArray::try_new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        entries,
        nulls.cloned(),
        false,
    )?;
    Ok(Arc::new(map))
}

fn downcast<T: 'static>(array: &ArrayRef) -> &T {
    array
        .as_any()
        .downcast_ref::<T>()
        .expect("the array matches its data type")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{binary_to_struct_array, struct_array_to_binary, PtarsConfig};
    use arrow_array::builder::{Int32Builder, LargeListBuilder, StringBuilder, StructBuilder};
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int32Type, Int8Type};
    use arrow_array::{
        BinaryViewArray, DictionaryArray, Int32Array, Int64Array, LargeBinaryArray, NullArray,
        StringArray, StringViewArray,
    };
    use prost_reflect::prost_types::field_descriptor_proto::{Label, Type};
    use prost_reflect::prost_types::{
        DescriptorProto, FieldDescriptorProto, FileDescriptorProto, MessageOptions,
    };
    use prost_reflect::DescriptorPool;

    fn proto_field(
        name: &str,
        number: i32,
        kind: Type,
        label: Label,
        type_name: Option<&str>,
    ) -> FieldDescriptorProto {
        FieldDescriptorProto {
            name: Some(name.to_string()),
            number: Some(number),
            label: Some(label.into()),
            r#type: Some(kind.into()),
            type_name: type_name.map(str::to_string),
            ..Default::default()
        }
    }

    /// ```proto
    /// message Node {
    ///   string name = 1;
    ///   int32 id = 2;
    ///   map<string, int32> counts = 3;
    ///   Node child = 4;
    ///   repeated Node children = 5;
    ///   map<string, Node> by_name = 6;
    ///   Inner inner = 7;
    ///   repeated string tags = 8;
    /// }
    /// message Inner { string name = 1; }
    /// ```
    fn descriptor() -> MessageDescriptor {
        use {Label::*, Type::*};
        let entry = |name: &str, value| DescriptorProto {
            name: Some(name.to_string()),
            field: vec![proto_field("key", 1, String, Optional, None), value],
            options: Some(MessageOptions {
                map_entry: Some(true),
                ..Default::default()
            }),
            ..Default::default()
        };
        let node = DescriptorProto {
            name: Some("Node".to_string()),
            field: vec![
                proto_field("name", 1, String, Optional, None),
                proto_field("id", 2, Int32, Optional, None),
                proto_field("counts", 3, Message, Repeated, Some(".t.Node.CountsEntry")),
                proto_field("child", 4, Message, Optional, Some(".t.Node")),
                proto_field("children", 5, Message, Repeated, Some(".t.Node")),
                proto_field("by_name", 6, Message, Repeated, Some(".t.Node.ByNameEntry")),
                proto_field("inner", 7, Message, Optional, Some(".t.Inner")),
                proto_field("tags", 8, String, Repeated, None),
            ],
            nested_type: vec![
                entry(
                    "CountsEntry",
                    proto_field("value", 2, Int32, Optional, None),
                ),
                entry(
                    "ByNameEntry",
                    proto_field("value", 2, Message, Optional, Some(".t.Node")),
                ),
            ],
            ..Default::default()
        };
        let inner = DescriptorProto {
            name: Some("Inner".to_string()),
            field: vec![proto_field("name", 1, String, Optional, None)],
            ..Default::default()
        };
        let mut pool = DescriptorPool::new();
        pool.add_file_descriptor_proto(FileDescriptorProto {
            name: Some("t.proto".to_string()),
            package: Some("t".to_string()),
            syntax: Some("proto3".to_string()),
            message_type: vec![node, inner],
            ..Default::default()
        })
        .unwrap();
        pool.get_message_by_name("t.Node").unwrap()
    }

    fn single(name: &str, column: ArrayRef) -> StructArray {
        let field = Field::new(name, column.data_type().clone(), true);
        StructArray::new(vec![field].into(), vec![column], None)
    }

    fn encode(array: &StructArray) -> LargeBinaryArray {
        struct_array_to_binary(array, &descriptor()).unwrap()
    }

    fn encode_error(array: &StructArray) -> std::string::String {
        struct_array_to_binary(array, &descriptor())
            .unwrap_err()
            .to_string()
    }

    #[test]
    fn nulls_round_trip_and_differ_from_empty_messages() {
        let messages = BinaryViewArray::from(vec![Some(&b"\x0a\x01a"[..]), None, Some(&b""[..])]);
        let decoded =
            binary_to_struct_array(&messages, &descriptor(), &PtarsConfig::default()).unwrap();
        assert!(decoded.is_valid(0) && decoded.is_null(1) && decoded.is_valid(2));

        let encoded = encode(&decoded);
        assert_eq!(
            encoded,
            LargeBinaryArray::from(vec![Some(&b"\x0a\x01a"[..]), None, Some(&b""[..])])
        );
        // Same through a slice that starts on the null row.
        let sliced = encode(&decoded.slice(1, 2));
        assert_eq!(sliced, LargeBinaryArray::from(vec![None, Some(&b""[..])]));
    }

    #[test]
    fn views_and_dictionaries_are_encoded() {
        let expected = LargeBinaryArray::from(vec![Some(&b"\x0a\x01a"[..]), Some(&b""[..])]);
        let view = StringViewArray::from(vec![Some("a"), None]);
        assert_eq!(encode(&single("name", Arc::new(view))), expected);
        let dictionary: DictionaryArray<Int8Type> = vec![Some("a"), None].into_iter().collect();
        assert_eq!(encode(&single("name", Arc::new(dictionary))), expected);

        // Nested in a message.
        let inner = single("name", Arc::new(StringViewArray::from(vec!["a"])));
        assert_eq!(
            encode(&single("inner", Arc::new(inner))).value(0),
            b"\x3a\x03\x0a\x01a"
        );
    }

    type Entry<'a> = (Option<&'a str>, i32);

    /// `rows` are lists of key/value structs, the way Polars represents maps.
    fn key_value_lists(rows: &[Option<&[Entry]>]) -> LargeListArray {
        let fields = Fields::from(vec![
            Field::new("key", DataType::Utf8, true),
            Field::new("value", DataType::Int32, true),
        ]);
        let mut builder = LargeListBuilder::new(StructBuilder::from_fields(fields, 0));
        for row in rows {
            for (key, value) in row.unwrap_or_default() {
                let entry = builder.values();
                let keys = entry.field_builder::<StringBuilder>(0).unwrap();
                keys.append_option(*key);
                let values = entry.field_builder::<Int32Builder>(1).unwrap();
                values.append_value(*value);
                entry.append(true);
            }
            builder.append(row.is_some());
        }
        builder.finish()
    }

    #[test]
    fn lists_of_key_value_structs_are_encoded_as_maps() {
        let lists = key_value_lists(&[
            Some(&[(Some("a"), 1), (Some("b"), 2)]),
            None,
            Some(&[(Some("c"), 3)]),
        ]);
        let expected = [
            &b"\x1a\x05\x0a\x01a\x10\x01\x1a\x05\x0a\x01b\x10\x02"[..],
            b"",
            b"\x1a\x05\x0a\x01c\x10\x03",
        ];
        let encoded = encode(&single("counts", Arc::new(lists.clone())));
        assert_eq!(encoded, LargeBinaryArray::from_iter_values(expected));
        // A slice keeps the entries of the rows before it.
        let encoded = encode(&single("counts", Arc::new(lists.slice(1, 2))));
        assert_eq!(encoded, LargeBinaryArray::from_iter_values(&expected[1..]));
    }

    #[test]
    fn null_map_keys_are_an_error_only_where_visible() {
        let lists = key_value_lists(&[Some(&[(None, 1)]), Some(&[(Some("c"), 3)])]);
        let error = encode_error(&single("counts", Arc::new(lists.clone())));
        assert!(error.contains("map field 'counts' has a null entry or a null key"));

        let hidden = LargeListArray::new(
            match lists.data_type() {
                DataType::LargeList(field) => field.clone(),
                _ => unreachable!(),
            },
            lists.offsets().clone(),
            lists.values().clone(),
            Some(NullBuffer::from(vec![false, true])),
        );
        let encoded = encode(&single("counts", Arc::new(hidden)));
        assert_eq!(encoded.value(0), b"");
        assert_eq!(encoded.value(1), b"\x1a\x05\x0a\x01c\x10\x03");
    }

    #[test]
    fn recursive_fields_round_trip() {
        // name: "r", child {name: "c"}, children [{name: "d"}, {}], by_name {"k": {name: "e"}}
        let message: &[u8] =
            b"\x0a\x01r\x22\x03\x0a\x01c\x2a\x03\x0a\x01d\x2a\x00\x32\x08\x0a\x01k\x12\x03\x0a\x01e";
        let array = LargeBinaryArray::from_iter_values([message]);
        let decoded =
            binary_to_struct_array(&array, &descriptor(), &PtarsConfig::default()).unwrap();
        assert_eq!(encode(&decoded).value(0), message);
    }

    #[test]
    fn mismatches_are_errors() {
        let error = encode_error(&single("id", Arc::new(Int64Array::from(vec![1]))));
        assert!(error.contains("field 'id' of type Int64"), "{error}");

        let error = encode_error(&single("nope", Arc::new(Int32Array::from(vec![1]))));
        assert!(error.contains("field 'nope' does not exist"), "{error}");

        let inner = single("name", Arc::new(Int32Array::from(vec![1])));
        let error = encode_error(&single("inner", Arc::new(inner)));
        assert!(error.contains("field 'inner.name'"), "{error}");

        let error = encode_error(&single("tags", Arc::new(StringArray::from(vec!["a"]))));
        assert!(error.contains("field 'tags'"), "{error}");
    }

    #[test]
    fn untyped_null_columns_are_unset() {
        let encoded = encode(&single("id", Arc::new(NullArray::new(2))));
        assert_eq!(encoded.len(), 2);
        assert_eq!(encoded.value(1), b"");
    }

    #[test]
    fn ids_decode_under_null_rows() {
        let messages = LargeBinaryArray::from(vec![None, Some(&b"\x10\x07"[..])]);
        let decoded =
            binary_to_struct_array(&messages, &descriptor(), &PtarsConfig::default()).unwrap();
        let ids = decoded.column_by_name("id").unwrap();
        assert_eq!(ids.as_primitive::<Int32Type>().value(1), 7);
    }
}
