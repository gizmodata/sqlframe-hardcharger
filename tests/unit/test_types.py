"""StructType.fromJson() and friends, which SQLFrame's types lack and this package adds."""

import json

import pytest

from sqlframe_hardcharger.types import (
    ArrayType,
    DecimalType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    VarcharType,
)

SCHEMA = StructType(
    fields=[
        StructField(name="_id", dataType=StructType(fields=[StructField(name="_oid", dataType=StringType())])),
        StructField(name="n", dataType=LongType(), nullable=False, metadata={"comment": "count"}),
        StructField(name="price", dataType=DecimalType(precision=12, scale=2)),
        StructField(name="code", dataType=VarcharType(length=8)),
        StructField(name="tags", dataType=ArrayType(elementType=StringType(), containsNull=False)),
        StructField(
            name="attribute",
            dataType=MapType(
                keyType=StringType(),
                valueType=StructType(fields=[StructField(name="textvalue", dataType=StringType())]),
            ),
        ),
    ]
)


def test_round_trips_spark_json():
    restored = StructType.fromJson(json.loads(json.dumps(SCHEMA.jsonValue())))
    assert restored == SCHEMA
    assert restored.jsonValue() == SCHEMA.jsonValue()
    assert restored.fields[1].nullable is False
    assert restored.fields[1].metadata == {"comment": "count"}


def test_spark_schema_file_form():
    # What PySpark's df.schema.json() writes (and IQVIA's combined_patient_form_schema.json holds),
    # with a key this package ignores alongside.
    doc = {
        "description": "ignored",
        "type": "struct",
        "fields": [
            {"name": "finalized", "type": "boolean", "nullable": True, "metadata": {}},
            {"name": "at", "type": "timestamp_ntz", "nullable": True, "metadata": {}},
            {"name": "d", "type": "decimal(10,0)", "nullable": True, "metadata": {}},
        ],
    }
    schema = StructType.fromJson(doc)
    assert [field.dataType.simpleString() for field in schema] == ["boolean", "timestamp_ntz", "decimal(10, 0)"]


def test_other_types_from_json():
    assert StructField.fromJson({"name": "a", "type": "long"}) == StructField(name="a", dataType=LongType())
    assert ArrayType.fromJson({"elementType": "string", "containsNull": True}) == ArrayType(elementType=StringType())
    assert MapType.fromJson({"keyType": "string", "valueType": "long"}) == MapType(
        keyType=StringType(), valueType=LongType()
    )


def test_rejects_what_it_cannot_parse():
    with pytest.raises(ValueError, match="Could not parse datatype"):
        StructType.fromJson({"type": "struct", "fields": [{"name": "x", "type": "geometry"}]})
    with pytest.raises(ValueError, match="Expected a struct schema"):
        StructType.fromJson({"type": "array", "elementType": "string"})


def test_isinstance_still_holds_for_sqlframe_schemas():
    import sqlframe.base.types as base

    assert StructType is base.StructType
