from __future__ import annotations

import re
import typing as t

import sqlframe.base.types as _base_types
from sqlframe.base.types import *

# Spark's JSON names for the atomic types SQLFrame has (DataType.jsonValue() of each).
_ATOMIC_TYPES: t.Dict[str, t.Callable[[], _base_types.DataType]] = {
    "string": _base_types.StringType,
    "binary": _base_types.BinaryType,
    "boolean": _base_types.BooleanType,
    "date": _base_types.DateType,
    "timestamp": _base_types.TimestampType,
    "timestamp_ntz": _base_types.TimestampNTZType,
    "double": _base_types.DoubleType,
    "float": _base_types.FloatType,
    "byte": _base_types.ByteType,
    "integer": _base_types.IntegerType,
    "long": _base_types.LongType,
    "short": _base_types.ShortType,
    # SQLFrame's own jsonValue() writes the SQL names for these.
    "bigint": _base_types.LongType,
    "int": _base_types.IntegerType,
    "smallint": _base_types.ShortType,
    "tinyint": _base_types.ByteType,
    # PySpark writes "void" (NullType) for a column that was all NULL; Spark's readers take it as a
    # string, and SQLFrame has no NullType.
    "void": _base_types.StringType,
}
_DECIMAL = re.compile(r"decimal\(\s*(\d+)\s*,\s*(-?\d+)\s*\)")
_WITH_LENGTH = re.compile(r"(char|varchar)\(\s*(\d+)\s*\)")


def _parse_datatype_json_value(json_value: t.Any) -> _base_types.DataType:
    """The SQLFrame type for one value of Spark's JSON schema format (what
    ``DataType.jsonValue()`` produces, and ``df.schema.json()`` in Spark)."""
    if isinstance(json_value, str):
        if json_value in _ATOMIC_TYPES:
            return _ATOMIC_TYPES[json_value]()
        if json_value == "decimal":
            return _base_types.DecimalType()
        match = _DECIMAL.fullmatch(json_value)
        if match:
            return _base_types.DecimalType(precision=int(match.group(1)), scale=int(match.group(2)))
        match = _WITH_LENGTH.fullmatch(json_value)
        if match:
            cls = _base_types.CharType if match.group(1) == "char" else _base_types.VarcharType
            return cls(length=int(match.group(2)))
        raise ValueError(f"Could not parse datatype: {json_value!r}")
    if isinstance(json_value, dict):
        kind = json_value.get("type")
        if kind == "struct":
            return _base_types.StructType(
                fields=[_parse_struct_field_json_value(field) for field in json_value.get("fields", [])]
            )
        if kind == "array":
            return _base_types.ArrayType(
                elementType=_parse_datatype_json_value(json_value["elementType"]),
                containsNull=json_value.get("containsNull", True),
            )
        if kind == "map":
            return _base_types.MapType(
                keyType=_parse_datatype_json_value(json_value["keyType"]),
                valueType=_parse_datatype_json_value(json_value["valueType"]),
                valueContainsNull=json_value.get("valueContainsNull", True),
            )
    raise ValueError(f"Could not parse datatype: {json_value!r}")


def _parse_struct_field_json_value(json_value: t.Dict[str, t.Any]) -> _base_types.StructField:
    return _base_types.StructField(
        name=json_value["name"],
        dataType=_parse_datatype_json_value(json_value["type"]),
        nullable=json_value.get("nullable", True),
        metadata=json_value.get("metadata"),
    )


def _struct_type_from_json(cls: t.Any, json: t.Dict[str, t.Any]) -> _base_types.StructType:
    """Spark's ``StructType.fromJson()``: a schema from its JSON form, a dict
    such as ``json.load()`` of a file holding PySpark's ``df.schema.json()``. As in
    PySpark, only ``"fields"`` is read: a top-level ``"type"`` may be missing."""
    if "fields" not in json:
        kind = json.get("type")
        raise ValueError(
            f"Expected a struct schema (with 'fields'), got {'type ' + repr(kind) if kind else 'no fields'}"
        )
    return _base_types.StructType(fields=[_parse_struct_field_json_value(field) for field in json["fields"]])


def _struct_field_from_json(cls: t.Any, json: t.Dict[str, t.Any]) -> _base_types.StructField:
    """Spark's ``StructField.fromJson()``."""
    return _parse_struct_field_json_value(json)


def _array_type_from_json(cls: t.Any, json: t.Dict[str, t.Any]) -> _base_types.ArrayType:
    """Spark's ``ArrayType.fromJson()``."""
    return t.cast(_base_types.ArrayType, _parse_datatype_json_value(dict(json, type="array")))


def _map_type_from_json(cls: t.Any, json: t.Dict[str, t.Any]) -> _base_types.MapType:
    """Spark's ``MapType.fromJson()``."""
    return t.cast(_base_types.MapType, _parse_datatype_json_value(dict(json, type="map")))


# SQLFrame's types have Spark's jsonValue() but not its fromJson() classmethods, which code that
# keeps schemas in JSON files calls (`StructType.fromJson(json.load(f))`). They're added to
# SQLFrame's own classes, not to subclasses here, so `isinstance(df.schema, StructType)` stays
# true; a SQLFrame that has them already keeps its own.
for _cls, _from_json in (
    (_base_types.StructType, _struct_type_from_json),
    (_base_types.StructField, _struct_field_from_json),
    (_base_types.ArrayType, _array_type_from_json),
    (_base_types.MapType, _map_type_from_json),
):
    if not hasattr(_cls, "fromJson"):
        setattr(_cls, "fromJson", classmethod(_from_json))
