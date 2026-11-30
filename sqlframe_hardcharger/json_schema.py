"""Spark-compatible JSON schema inference, done in streaming/constant memory.

Apache Spark's ``spark.read.json()`` infers one schema for a set of JSON
records with three simple rules (``JsonInferSchema`` in Spark):

1. Objects are merged field-by-field: the result has the union of every field
   ever seen, at every nesting level.
2. When the *same* field is seen with two irreconcilable types (a string in
   one record, an object in the next; an array of numbers here, an array of
   objects there) the field degrades to ``StringType`` — the raw JSON text.
   Integers and floats reconcile to ``double``.
3. Struct fields are sorted by name.

This module reproduces those rules over a stream of documents, so the schema
is built one record at a time with ``json.loads`` — no columnar
materialization, no pyarrow schema unification — and memory stays flat
regardless of file size.

It then adds two deviations that keep document-shaped data (MongoDB
exports, EHR forms, ...) tractable on this engine: a **nesting budget**. Spark
happily produces a struct with hundreds of thousands of leaf fields for such
data because its schema lives in the driver and never crosses a wire. Here it
would have to be expressed as a DuckDB ``STRUCT`` type, sent as the Arrow
schema of every result, and be re-parsed by sqlglot on every DataFrame
operation — none of which survives a million-leaf struct. So any nested subtree whose field count exceeds
``max_nested_fields`` collapses to a single ``JSON`` column (the subtree's
raw text, still fully queryable with DuckDB's JSON functions), exactly the
way Spark itself falls back to a string on a type conflict. Top-level columns
are never collapsed: the DataFrame always has one column per top-level key,
which is what Spark-derived pipelines key off.

Before that budget applies, objects whose keys are data rather than field names
(ids or dates used as keys: ``{"<form id>_attribute_0": {...}, ...}``, a
different set in every document) are inferred as ``MAP(VARCHAR, value)``, the
way DuckDB's own ``read_json`` does (its ``map_inference_threshold``). Spark
would union every key it ever sees into one struct, which grows with every
document and makes inference quadratic: 62,481 documents with 90 unique keys
each are 5.6 million struct fields. An object folds to a MAP as soon as more
than ``map_inference_threshold`` distinct keys have been seen under it and
that is more than twice as many as the newest single object had, so the
running schema stays small and inference stays linear. Objects that are only
wide, with much the same keys every time, stay structs.

The inferred schema is emitted as the *structure* argument of DuckDB's
``from_json(json, structure)``, which is lenient in the same way Spark is:
missing keys become NULL, a mismatch against a ``VARCHAR`` target yields the
raw JSON text rather than an error.
"""

from __future__ import annotations

import json
import random
import typing as t

from sqlglot import exp

# Inferred type representation:
#   None                         -> nothing but JSON nulls seen yet (Spark: NullType,
#                                   which canonicalizes to StringType)
#   "BIGINT" | "DOUBLE" | "BOOLEAN" | "VARCHAR" | "JSON"
#   ("array", elem)              -> Spark ArrayType
#   ("struct", {name: type...})  -> Spark StructType. While inferring, a third element
#                                   (objects with keys, total key appearances) counts how
#                                   often its keys appeared, for the MAP rule.
#   ("map", value_type)          -> Spark MapType(StringType, value_type): an object whose
#                                   keys are data (see map_inference_threshold)
InferredType = t.Union[None, str, t.Tuple[t.Any, ...]]

_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1

#: Default nesting budget: a nested struct/array subtree with more than this
#: many fields (counted recursively) collapses to a single JSON column.
DEFAULT_MAX_NESTED_FIELDS = 1000

#: Default map inference threshold (DuckDB read_json's own default): an object
#: with more than this many distinct keys across documents, whose keys each
#: appear in fewer than FIELD_APPEARANCE_THRESHOLD of the objects on average, is
#: inferred as MAP(VARCHAR, value) instead of a struct.
DEFAULT_MAP_INFERENCE_THRESHOLD = 200

#: DuckDB read_json's field_appearance_threshold: below this average share of
#: objects a key appears in, the keys are data (ids, dates), not field names.
FIELD_APPEARANCE_THRESHOLD = 0.1


def _kind(inferred: InferredType) -> t.Optional[str]:
    if inferred is None:
        return None
    return inferred[0] if isinstance(inferred, tuple) else inferred


def infer_value_type(value: t.Any, map_threshold: t.Optional[int] = DEFAULT_MAP_INFERENCE_THRESHOLD) -> InferredType:
    """Infer the type of one decoded JSON value, Spark-style. ``map_threshold``
    is passed on to :func:`merge_types` for array elements (``None``: never
    infer a MAP)."""
    if value is None:
        return None
    # bool is a subclass of int in Python; check it first.
    if isinstance(value, bool):
        return "BOOLEAN"
    if isinstance(value, int):
        # Spark widens integers outside the long range to DecimalType; DOUBLE is
        # the closest thing DuckDB's from_json can target without a precision.
        return "BIGINT" if _INT64_MIN <= value <= _INT64_MAX else "DOUBLE"
    if isinstance(value, float):
        return "DOUBLE"
    if isinstance(value, str):
        # Spark infers a zero-length string as NullType ("JSON generators that do not
        # distinguish between the two"), so "" never conflicts with a typed field; from_json
        # reads it as NULL there.
        return "VARCHAR" if value else None
    if isinstance(value, list):
        element: InferredType = None
        for item in value:
            element = merge_types(
                left=element,
                right=infer_value_type(value=item, map_threshold=map_threshold),
                map_threshold=map_threshold,
            )
        return ("array", element)
    if isinstance(value, dict):
        fields = {key: infer_value_type(value=item, map_threshold=map_threshold) for key, item in value.items()}
        # An empty object isn't counted: it says nothing about which keys recur (Spark ignores it).
        return ("struct", fields, (1 if fields else 0, len(fields)))
    raise TypeError(f"Unsupported JSON value type: {type(value).__name__}")


#: Below this average share of objects a key appears in, keys whose values agree are taken as
#: data too (decided on the finished schema): in id-keyed data each key is in about one object,
#: in a record every key is in nearly every object, so a wide record stays a struct as in Spark.
RECORD_APPEARANCE_THRESHOLD = 0.5


class _Conflict(Exception):
    """Two value types that only merge by Spark's fallback to a string."""


def _shape(inferred: InferredType) -> t.Any:
    """An inferred type without the key statistics, hashable, for comparing value types."""
    if not isinstance(inferred, tuple):
        return inferred
    if inferred[0] == "struct":
        return ("struct", tuple(sorted((name, _shape(child)) for name, child in inferred[1].items())))
    return (inferred[0], _shape(inferred[1]))


def _merge_shapes(left: t.Any, right: t.Any) -> t.Any:
    """Merge two shapes (see :func:`_shape`) without a conflict, or raise :class:`_Conflict`:
    nulls merge with anything, integers with floats, structs with the same field names field by
    field, arrays and MAPs by their element and value types. Nothing is changed in place."""
    if left is None:
        return right
    if right is None:
        return left
    if left == right:
        return left
    if not isinstance(left, tuple) or not isinstance(right, tuple):
        if {left, right} == {"BIGINT", "DOUBLE"}:
            return "DOUBLE"
        raise _Conflict
    if left[0] != right[0]:
        raise _Conflict
    if left[0] == "struct":
        left_fields, right_fields = dict(left[1]), dict(right[1])
        if left_fields.keys() != right_fields.keys():
            raise _Conflict
        return ("struct", tuple(sorted((k, _merge_shapes(left_fields[k], right_fields[k])) for k in left_fields)))
    return (left[0], _merge_shapes(left[1], right[1]))


def _value_types_agree(fields: t.Iterable[InferredType]) -> bool:
    """DuckDB's "similar types" condition for a MAP: all the values merge into one type without a
    conflict (nulls, "" and integers next to floats agree; structs need the same field names)."""
    merged: t.Any = None
    try:
        for child in fields:
            merged = _merge_shapes(left=merged, right=_shape(child))
    except _Conflict:
        return False
    return True


def _should_fold(fields: t.Dict[str, InferredType], objects: int, total: int, map_threshold: t.Optional[int]) -> bool:
    """The part of DuckDB read_json's MAP rule that is decided while inferring, and bounds the
    running schema: more than ``map_threshold`` distinct keys, each appearing on average in fewer
    than FIELD_APPEARANCE_THRESHOLD of the (non-empty) objects (the keys are data: ids, dates).
    The other part, values that all agree, is decided once on the finished schema
    (:func:`finalize_maps`), so no single object can trigger it."""
    if map_threshold is None or len(fields) <= map_threshold:
        return False
    return total < FIELD_APPEARANCE_THRESHOLD * len(fields) * objects


def finalize_maps(inferred: InferredType, map_threshold: t.Optional[int]) -> InferredType:
    """The finished schema with DuckDB's second MAP path applied, below the top level: a struct
    with more than ``map_threshold`` keys whose values all agree (:func:`_value_types_agree`)
    becomes a MAP if it was seen once, or if its keys appear in fewer than
    RECORD_APPEARANCE_THRESHOLD of the objects on average. A wide record (its keys in nearly
    every object) stays a struct, as in Spark. Works on a copy: ``inferred`` is unchanged."""
    import copy

    if map_threshold is None or not isinstance(inferred, tuple):
        return inferred

    def _walk(node: InferredType, top: bool) -> InferredType:
        if not isinstance(node, tuple):
            return node
        if node[0] in ("array", "map"):
            return (node[0], _walk(node[1], top=False))
        fields = {name: _walk(child, top=False) for name, child in node[1].items()}
        if not top and len(fields) > map_threshold and _value_types_agree(fields=fields.values()):
            objects, total = _struct_stats(node=node)
            if objects <= 1 or total < RECORD_APPEARANCE_THRESHOLD * len(fields) * objects:
                return _fold_to_map(value_type=None, fields=fields.values(), map_threshold=map_threshold)
        return ("struct", fields) + tuple(node[2:])

    return _walk(copy.deepcopy(inferred), top=True)


def _struct_stats(node: t.Any) -> t.Tuple[int, int]:
    """(objects seen with at least one key, total key appearances) of a struct node: the average
    appearance of its keys is total / (keys * objects). A struct built without them (by hand, in
    tests) counts as one object."""
    if len(node) > 2:
        return node[2]
    return (1 if node[1] else 0), len(node[1])


def _fold_to_map(
    value_type: InferredType, fields: t.Iterable[InferredType], map_threshold: t.Optional[int]
) -> InferredType:
    """A MAP whose value type is ``value_type`` merged with every one of ``fields``."""
    for child in fields:
        value_type = merge_types(left=value_type, right=child, map_threshold=map_threshold)
    return ("map", value_type)


def merge_types(
    left: InferredType, right: InferredType, map_threshold: t.Optional[int] = DEFAULT_MAP_INFERENCE_THRESHOLD
) -> InferredType:
    """Merge two inferred types the way Spark's ``compatibleType`` does, except
    that an object whose keys keep changing becomes a MAP.

    ``left`` is the running schema and ``right`` the type of the next document
    (or array element). Merging two structs unions their fields, as Spark does;
    if the union then has more than ``map_threshold`` fields, and more than
    twice as many as ``right`` alone, the keys are evidently data, and the
    object becomes ``("map", <every field's type merged>)``. A struct merged
    with a MAP joins the MAP. ``map_threshold=None`` keeps Spark's behavior
    (structs only)."""
    if left is None:
        return right
    if right is None:
        return left
    if left == right and not isinstance(left, tuple):
        # Only for scalars: two equal structs still have to be merged so that the second one's
        # keys are counted (the MAP rule depends on every object being counted).
        return left
    left_kind = _kind(left)
    right_kind = _kind(right)
    if left_kind == "struct" and right_kind == "struct":
        # ``left`` is the running schema, which only this inference holds, and ``right`` the type
        # of one document's value: ``left``'s dicts are updated in place, so a merge costs what
        # the document holds, not what the schema has accumulated.
        merged = t.cast(tuple, left)[1]
        right_fields = t.cast(tuple, right)[1]
        for name, right_type in right_fields.items():
            merged[name] = merge_types(left=merged.get(name), right=right_type, map_threshold=map_threshold)
        left_objects, left_total = _struct_stats(node=left)
        right_objects, right_total = _struct_stats(node=right)
        objects = left_objects + right_objects
        total = left_total + right_total
        # DuckDB's rule, on every object seen at this position: many keys whose values share one
        # type, or many keys each in few of the objects (ids or dates as keys). Every object is
        # counted, empty ones aside, so one sparse object, or any number of empty ones, can't fold
        # a wide struct whose keys recur.
        if _should_fold(fields=merged, objects=objects, total=total, map_threshold=map_threshold):
            return _fold_to_map(value_type=None, fields=merged.values(), map_threshold=map_threshold)
        return ("struct", merged, (objects, total))
    if left_kind == "map" and right_kind == "map":
        return (
            "map",
            merge_types(left=t.cast(tuple, left)[1], right=t.cast(tuple, right)[1], map_threshold=map_threshold),
        )
    if {left_kind, right_kind} == {"map", "struct"}:
        map_type, struct_type = (left, right) if left_kind == "map" else (right, left)
        return _fold_to_map(
            value_type=t.cast(tuple, map_type)[1],
            fields=t.cast(tuple, struct_type)[1].values(),
            map_threshold=map_threshold,
        )
    if left_kind == "array" and right_kind == "array":
        return (
            "array",
            merge_types(left=t.cast(tuple, left)[1], right=t.cast(tuple, right)[1], map_threshold=map_threshold),
        )
    if {left_kind, right_kind} == {"BIGINT", "DOUBLE"}:
        return "DOUBLE"
    # Anything else is a conflict: Spark falls back to StringType, i.e. the raw
    # JSON text of whatever the value is.
    return "VARCHAR"


def count_fields(inferred: InferredType) -> int:
    """Number of leaf fields in a subtree — the "size" the nesting budget
    is measured against."""
    if inferred is None or isinstance(inferred, str):
        return 1
    if inferred[0] in ("array", "map"):
        return count_fields(inferred[1])
    return sum(count_fields(child) for child in inferred[1].values()) or 1


def apply_nesting_budget(inferred: InferredType, max_nested_fields: t.Optional[int]) -> InferredType:
    """Collapse nested subtrees wider than ``max_nested_fields`` to JSON.

    ``inferred`` is the top-level (struct) type; its own fields are never
    collapsed, only what hangs below them. ``None`` disables the budget.
    """
    if max_nested_fields is None or not isinstance(inferred, tuple):
        return inferred

    def _collapse(node: InferredType) -> InferredType:
        if node is None or isinstance(node, str):
            return node
        if count_fields(node) > max_nested_fields:
            return "JSON"
        if node[0] in ("array", "map"):
            return (node[0], _collapse(node[1]))
        return ("struct", {name: _collapse(child) for name, child in node[1].items()})

    if inferred[0] == "struct":
        return ("struct", {name: _collapse(child) for name, child in inferred[1].items()})
    return _collapse(inferred)


def to_from_json_structure(inferred: InferredType) -> t.Any:
    """Convert an inferred type to DuckDB's ``from_json`` structure object
    (nested dicts/lists of type-name strings), with struct fields sorted by
    name like Spark."""
    if inferred is None:
        # Only nulls seen: Spark's NullType canonicalizes to StringType.
        return "VARCHAR"
    if isinstance(inferred, str):
        return inferred
    if inferred[0] == "array":
        return [to_from_json_structure(inferred[1])]
    if inferred[0] == "map":
        # from_json's structure has no MAP form of its own; a DuckDB type name
        # anywhere in the structure is taken as is.
        return to_duckdb_type(inferred)
    # Spark drops a field whose type has no fields left (only {} seen, or arrays of those):
    # DuckDB's from_json refuses an empty object in the structure, and there's nothing to read.
    names = _kept_field_names(inferred=inferred)
    if names is None:
        return "JSON"
    return {name: to_from_json_structure(inferred[1][name]) for name in names}


def _kept_field_names(inferred: t.Any) -> t.Optional[t.List[str]]:
    """The field names of a struct that become columns, sorted as Spark sorts them: Spark drops
    a field named "" and one whose type has no fields left ({} only). None when two names differ
    only in case, which a DuckDB struct can't hold: that object stays JSON text."""
    names = [name for name in sorted(inferred[1]) if name != "" and not _is_empty_struct(inferred=inferred[1][name])]
    if len({name.lower() for name in names}) != len(names):
        return None
    return names


def _is_empty_struct(inferred: InferredType) -> bool:
    """A struct with no fields that would survive (Spark's canonicalizeType returns None)."""
    if not isinstance(inferred, tuple):
        return False
    if inferred[0] == "array":
        return _is_empty_struct(inferred=inferred[1])
    if inferred[0] == "struct":
        return all(_is_empty_struct(inferred=child) for child in inferred[1].values())
    return False


def _quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def to_duckdb_type(inferred: InferredType) -> str:
    """The DuckDB type name for an inferred type, struct fields sorted by name
    like Spark: ``MAP(VARCHAR, STRUCT("a" BIGINT, "b" VARCHAR[]))``. A struct
    with no fields (only ``{}`` seen) is ``JSON``, since DuckDB has no empty
    STRUCT type."""
    if inferred is None:
        return "VARCHAR"
    if isinstance(inferred, str):
        return inferred
    if inferred[0] == "array":
        return f"{to_duckdb_type(inferred[1])}[]"
    if inferred[0] == "map":
        return f"MAP(VARCHAR, {to_duckdb_type(inferred[1])})"
    names = _kept_field_names(inferred=inferred)
    if not names:
        return "JSON"
    fields = ", ".join(f"{_quote_identifier(name)} {to_duckdb_type(inferred[1][name])}" for name in names)
    return f"STRUCT({fields})"


def datatype_to_from_json_structure(data_type: exp.DataType) -> t.Any:
    """Convert a sqlglot DataType (from a DDL-string schema) to a ``from_json``
    structure, preserving the user's field order. Field names are used as parsed
    (a DDL string quotes odd ones with backticks), and quoted wherever they end up
    inside a DuckDB type name (MAP values)."""
    if data_type.this == exp.DataType.Type.STRUCT:
        if not data_type.expressions:
            raise ValueError(f"Schema has a struct with no fields: {data_type.sql(dialect='spark')}")
        structure: t.Dict[str, t.Any] = {}
        for column_def in data_type.expressions:
            structure[column_def.this.name] = datatype_to_from_json_structure(column_def.args["kind"])
        return structure
    if data_type.this in (exp.DataType.Type.ARRAY, exp.DataType.Type.LIST):
        (element,) = data_type.expressions
        return [datatype_to_from_json_structure(element)]
    return _sqlglot_type_to_duckdb(data_type=data_type)


def _sqlglot_type_to_duckdb(data_type: exp.DataType) -> str:
    """A DuckDB type name for a parsed type, with struct field names quoted
    (sqlglot writes them bare, which DuckDB misreads for ``$oid``, ``a-b``, ...)."""
    if data_type.this == exp.DataType.Type.STRUCT:
        if not data_type.expressions:
            raise ValueError(f"Schema has a struct with no fields: {data_type.sql(dialect='spark')}")
        fields = ", ".join(
            f"{_quote_identifier(column_def.this.name)} {_sqlglot_type_to_duckdb(data_type=column_def.args['kind'])}"
            for column_def in data_type.expressions
        )
        return f"STRUCT({fields})"
    if data_type.this in (exp.DataType.Type.ARRAY, exp.DataType.Type.LIST):
        (element,) = data_type.expressions
        return f"{_sqlglot_type_to_duckdb(data_type=element)}[]"
    if data_type.this == exp.DataType.Type.MAP:
        key, value = data_type.expressions
        return f"MAP({_sqlglot_type_to_duckdb(data_type=key)}, {_sqlglot_type_to_duckdb(data_type=value)})"
    return data_type.sql(dialect="duckdb")


def spark_type_to_from_json_structure(data_type: t.Any) -> t.Any:
    """Convert a SQLFrame/PySpark-style type object (``StructType``, ``ArrayType``,
    ``MapType``, atomic types) to a ``from_json`` structure, preserving field order.

    The type objects are walked directly: flattening them to Spark's
    ``simpleString()`` and parsing that again loses every field name that isn't a
    plain identifier (``$oid``, ``@type``, ``a-b``, ``text value``, reserved words)."""
    from sqlframe.base import types as spark_types

    if isinstance(data_type, spark_types.StructType):
        if not data_type.fields:
            raise ValueError("Schema has a struct with no fields")
        return {field.name: spark_type_to_from_json_structure(data_type=field.dataType) for field in data_type.fields}
    if isinstance(data_type, spark_types.ArrayType):
        return [spark_type_to_from_json_structure(data_type=data_type.elementType)]
    return spark_type_to_duckdb(data_type=data_type)


def spark_type_to_duckdb(data_type: t.Any) -> str:
    """The DuckDB type name for a SQLFrame/PySpark-style type object, struct field
    names quoted. Atomic types map as the Spark dialect maps their names."""
    from sqlframe.base import types as spark_types

    if isinstance(data_type, spark_types.StructType):
        if not data_type.fields:
            raise ValueError("Schema has a struct with no fields")
        fields = ", ".join(
            f"{_quote_identifier(field.name)} {spark_type_to_duckdb(data_type=field.dataType)}"
            for field in data_type.fields
        )
        return f"STRUCT({fields})"
    if isinstance(data_type, spark_types.ArrayType):
        return f"{spark_type_to_duckdb(data_type=data_type.elementType)}[]"
    if isinstance(data_type, spark_types.MapType):
        return (
            f"MAP({spark_type_to_duckdb(data_type=data_type.keyType)}, "
            f"{spark_type_to_duckdb(data_type=data_type.valueType)})"
        )
    return exp.DataType.build(data_type.simpleString(), dialect="spark").sql(dialect="duckdb")


def structure_to_sql_literal(structure: t.Any) -> str:
    """Render a structure as a single-quoted SQL string literal."""
    return "'" + json.dumps(structure, separators=(",", ":")).replace("'", "''") + "'"


class JsonSchemaInferrer:
    """Accumulates a Spark-style schema over a stream of JSON documents.

    Parameters
    ----------
    sampling_ratio : float
        Fraction of documents to look at, like Spark's ``samplingRatio``
        option (1.0 = all). Sampling is deterministic for a given input order.
    max_nested_fields : int or None
        Nesting budget applied by :meth:`structure`; see
        :func:`apply_nesting_budget`.
    map_inference_threshold : int or None
        Distinct keys after which an object whose keys keep changing is
        inferred as a MAP; see :func:`merge_types`. ``None`` never infers a
        MAP (Spark's behavior, quadratic on data with ids as keys).
    """

    def __init__(
        self,
        sampling_ratio: float = 1.0,
        max_nested_fields: t.Optional[int] = DEFAULT_MAX_NESTED_FIELDS,
        map_inference_threshold: t.Optional[int] = DEFAULT_MAP_INFERENCE_THRESHOLD,
    ) -> None:
        if not 0.0 < sampling_ratio <= 1.0:
            raise ValueError(f"samplingRatio must be in (0, 1], got {sampling_ratio}")
        if max_nested_fields is not None and max_nested_fields < 1:
            raise ValueError(f"maxNestedFields must be >= 1 (or unset), got {max_nested_fields}")
        if map_inference_threshold is not None and map_inference_threshold < 1:
            raise ValueError(f"mapInferenceThreshold must be >= 1 (or unset), got {map_inference_threshold}")
        self.map_inference_threshold = map_inference_threshold
        self.sampling_ratio = sampling_ratio
        self.max_nested_fields = max_nested_fields
        self._random = random.Random(0)
        self._schema: InferredType = None
        self.documents_seen = 0
        self.documents_sampled = 0

    def observe(self, document: str) -> None:
        """Fold one raw JSON document (text) into the running schema."""
        self.documents_seen += 1
        if self.sampling_ratio < 1.0 and self._random.random() >= self.sampling_ratio:
            return
        self.documents_sampled += 1
        self.observe_value(value=json.loads(document))

    def observe_value(self, value: t.Any) -> None:
        """Fold one already-decoded JSON value into the running schema."""
        inferred = infer_value_type(value=value, map_threshold=self.map_inference_threshold)
        if _kind(self._schema) == "struct" and _kind(inferred) == "struct":
            # The top-level keys are the DataFrame's columns: merge field by
            # field so the document itself never folds to a MAP, only what is
            # nested in it.
            merged = dict(t.cast(tuple, self._schema)[1])
            for name, child in t.cast(tuple, inferred)[1].items():
                merged[name] = merge_types(
                    left=merged.get(name), right=child, map_threshold=self.map_inference_threshold
                )
            self._schema = ("struct", merged)
        else:
            self._schema = merge_types(left=self._schema, right=inferred, map_threshold=self.map_inference_threshold)

    @property
    def inferred(self) -> InferredType:
        """The raw merged type, before the nesting budget."""
        return self._schema

    def top_level_fields(self) -> t.List[str]:
        """Sorted top-level column names (empty if no object was seen)."""
        if isinstance(self._schema, tuple) and self._schema[0] == "struct":
            return sorted(self._schema[1])
        return []

    def finished(self) -> InferredType:
        """The inferred schema with the MAP rule's whole-input part applied (:func:`finalize_maps`)."""
        return finalize_maps(inferred=self._schema, map_threshold=self.map_inference_threshold)

    def structure(self) -> t.Dict[str, t.Any]:
        """The ``from_json`` structure for the inferred schema, after the
        nesting budget. Raises if no top-level object fields were seen."""
        budgeted = apply_nesting_budget(inferred=self.finished(), max_nested_fields=self.max_nested_fields)
        if not (isinstance(budgeted, tuple) and budgeted[0] == "struct" and budgeted[1]):
            raise ValueError(
                "Could not infer any columns: no JSON object with at least one key was seen "
                f"in the {self.documents_sampled} sampled document(s)."
            )
        # The top level: one column per key, Spark's way (no "" key, no {}-only field). Keys that
        # differ only in case are left to the reader, which refuses them with a clear message.
        return {
            name: to_from_json_structure(budgeted[1][name])
            for name in sorted(budgeted[1])
            if name != "" and not _is_empty_struct(inferred=budgeted[1][name])
        }

    def map_fields(self) -> t.List[str]:
        """Dotted paths of the objects inferred as MAPs that stay MAPs after the
        nesting budget (``[]`` marks an array element), for logging."""
        paths: t.List[str] = []

        def _walk(node: InferredType, path: str) -> None:
            if not isinstance(node, tuple):
                return
            if node[0] == "map":
                paths.append(path)
                _walk(node[1], path + "{}")
            elif node[0] == "array":
                _walk(node[1], path + "[]")
            else:
                for name, child in node[1].items():
                    _walk(child, f"{path}.{name}" if path else name)

        _walk(apply_nesting_budget(inferred=self.finished(), max_nested_fields=self.max_nested_fields), "")
        return paths

    def case_collision_fields(self) -> t.List[str]:
        """Dotted paths of nested objects kept as JSON because two keys differ only in case."""
        paths: t.List[str] = []

        def _walk(node: InferredType, path: str, top: bool) -> None:
            if not isinstance(node, tuple):
                return
            if node[0] in ("array", "map"):
                _walk(node[1], path + ("[]" if node[0] == "array" else "{}"), top=False)
                return
            if not top and _kept_field_names(inferred=node) is None:
                paths.append(path)
                return
            for name, child in node[1].items():
                _walk(child, f"{path}.{name}" if path else name, top=False)

        _walk(self.finished(), "", top=True)
        return paths

    def collapsed_fields(self) -> t.List[str]:
        """Dotted paths of the subtrees the nesting budget collapsed to JSON —
        for logging, so users can see what did not get expanded."""
        collapsed: t.List[str] = []

        def _walk(original: InferredType, budgeted: t.Any, path: str) -> None:
            if isinstance(original, tuple):
                if budgeted == "JSON" and original[0] in ("struct", "array", "map"):
                    if not (original[0] == "struct" and _kept_field_names(inferred=original) is None):
                        collapsed.append(path)  # (case-colliding keys are reported on their own)
                    return
                if original[0] == "array" and isinstance(budgeted, list):
                    _walk(original[1], budgeted[0], path + "[]")
                elif original[0] == "struct" and isinstance(budgeted, dict):
                    for name, child in original[1].items():
                        _walk(child, budgeted.get(name), f"{path}.{name}" if path else name)

        try:
            _walk(self.finished(), self.structure(), "")
        except ValueError:
            pass
        return collapsed
