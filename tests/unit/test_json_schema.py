"""Unit tests for Spark-compatible streaming JSON schema inference."""

import json

import pytest
from sqlglot import exp

from sqlframe_hardcharger.json_schema import (
    JsonSchemaInferrer,
    apply_nesting_budget,
    count_fields,
    datatype_to_from_json_structure,
    infer_value_type,
    merge_types,
    structure_to_sql_literal,
    to_duckdb_type,
    to_from_json_structure,
)


def infer(*documents, **kwargs):
    inferrer = JsonSchemaInferrer(**kwargs)
    for document in documents:
        inferrer.observe(document=json.dumps(document))
    return inferrer


class TestInferValueType:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            (None, None),
            (True, "BOOLEAN"),
            (1, "BIGINT"),
            (2**63, "DOUBLE"),
            (1.5, "DOUBLE"),
            ("x", "VARCHAR"),
            ([1, 2], ("array", "BIGINT")),
            ([], ("array", None)),
            ({"a": 1}, ("struct", {"a": "BIGINT"})),
        ],
    )
    def test_scalars_and_containers(self, value, expected):
        inferred = infer_value_type(value=value)
        # A struct also carries its key statistics (for MAP inference) as a third element.
        assert (inferred[:2] if isinstance(inferred, tuple) else inferred) == expected

    def test_struct_counts_its_keys(self):
        assert infer_value_type(value={"a": 1, "b": "x"})[2] == (1, {"a": 1, "b": 1}, 2)

    def test_empty_string_is_null_like_spark(self):
        assert infer_value_type(value="") is None
        assert merge_types(left=infer_value_type(value=""), right="BIGINT") == "BIGINT"


class TestMergeTypes:
    def test_null_is_absorbed(self):
        assert merge_types(None, "BIGINT") == "BIGINT"
        assert merge_types("BIGINT", None) == "BIGINT"

    def test_int_and_float_widen_to_double(self):
        assert merge_types("BIGINT", "DOUBLE") == "DOUBLE"

    def test_conflict_falls_back_to_string_like_spark(self):
        assert merge_types("BIGINT", "VARCHAR") == "VARCHAR"
        assert merge_types("BOOLEAN", "BIGINT") == "VARCHAR"
        assert merge_types(("struct", {"a": "BIGINT"}), "VARCHAR") == "VARCHAR"
        assert merge_types(("array", "BIGINT"), ("struct", {})) == "VARCHAR"

    def test_structs_union_fields_recursively(self):
        merged = merge_types(
            ("struct", {"a": "BIGINT", "n": ("struct", {"x": "VARCHAR"})}),
            ("struct", {"b": "BOOLEAN", "n": ("struct", {"y": "DOUBLE"})}),
        )
        assert merged[:2] == ("struct", {"a": "BIGINT", "n": merged[1]["n"], "b": "BOOLEAN"})
        assert merged[1]["n"][:2] == ("struct", {"x": "VARCHAR", "y": "DOUBLE"})

    def test_array_elements_merge(self):
        assert merge_types(("array", "BIGINT"), ("array", None)) == ("array", "BIGINT")
        assert merge_types(("array", "BIGINT"), ("array", "VARCHAR")) == ("array", "VARCHAR")


class TestNestingBudget:
    def test_count_fields(self):
        assert count_fields("BIGINT") == 1
        assert count_fields(("array", ("struct", {"a": None, "b": "BIGINT"}))) == 2
        assert count_fields(("struct", {})) == 1

    def test_wide_subtree_collapses_to_json_but_top_level_never_does(self):
        wide = ("struct", {f"f{i}": "BIGINT" for i in range(5)})
        inferred = ("struct", {"small": ("struct", {"a": "BIGINT"}), "big": wide, "bigs": ("array", wide)})

        budgeted = apply_nesting_budget(inferred=inferred, max_nested_fields=3)

        assert budgeted == ("struct", {"small": ("struct", {"a": "BIGINT"}), "big": "JSON", "bigs": "JSON"})
        # Even the top level has > 3 fields in total; it is not collapsed.
        assert apply_nesting_budget(inferred=wide, max_nested_fields=3) == wide

    def test_none_disables_budget(self):
        wide = ("struct", {f"f{i}": "BIGINT" for i in range(5)})
        assert apply_nesting_budget(inferred=("struct", {"big": wide}), max_nested_fields=None) == (
            "struct",
            {"big": wide},
        )


class TestStructure:
    def test_fields_sorted_and_nulls_become_varchar(self):
        assert to_from_json_structure(("struct", {"b": None, "a": ("array", None)})) == {
            "a": ["VARCHAR"],
            "b": "VARCHAR",
        }

    def test_sql_literal_escapes_quotes(self):
        assert structure_to_sql_literal({"it's": "VARCHAR"}) == "'{\"it''s\":\"VARCHAR\"}'"

    def test_from_spark_datatype(self):
        data_type = exp.DataType.build("STRUCT<a: INT, tags: ARRAY<STRING>, n: STRUCT<x: DOUBLE>>", dialect="spark")
        assert datatype_to_from_json_structure(data_type) == {"a": "INT", "tags": ["TEXT"], "n": {"x": "DOUBLE"}}


class TestJsonSchemaInferrer:
    def test_end_to_end_spark_semantics(self):
        inferrer = infer(
            {"id": 1, "meta": {"_oid": "abc"}, "tags": [{"k": 1}], "flag": True},
            {"id": 2.5, "meta": {"_date": "2024"}, "tags": "oops", "extra": None},
        )
        assert inferrer.structure() == {
            "extra": "VARCHAR",
            "flag": "BOOLEAN",
            "id": "DOUBLE",
            "meta": {"_date": "VARCHAR", "_oid": "VARCHAR"},
            "tags": "VARCHAR",
        }
        assert inferrer.top_level_fields() == ["extra", "flag", "id", "meta", "tags"]
        assert inferrer.collapsed_fields() == []

    def test_collapsed_fields_are_reported(self):
        inferrer = infer({"ok": {"a": 1}, "huge": {"deep": [{f"f{i}": i for i in range(50)}]}}, max_nested_fields=10)
        assert inferrer.structure()["huge"] == "JSON"
        assert inferrer.structure()["ok"] == {"a": "BIGINT"}
        assert inferrer.collapsed_fields() == ["huge"]

    def test_sampling_ratio_is_deterministic_and_skips_documents(self):
        docs = [{"i": n} for n in range(200)]
        a = infer(*docs, sampling_ratio=0.25)
        b = infer(*docs, sampling_ratio=0.25)
        assert a.documents_seen == 200
        assert 0 < a.documents_sampled < 200
        assert a.documents_sampled == b.documents_sampled
        assert a.structure() == {"i": "BIGINT"}

    def test_no_object_fields_raises(self):
        with pytest.raises(ValueError, match="Could not infer any columns"):
            infer({}, {}).structure()
        with pytest.raises(ValueError, match="Could not infer any columns"):
            infer(1, "x").structure()

    def test_invalid_parameters(self):
        with pytest.raises(ValueError, match="samplingRatio"):
            JsonSchemaInferrer(sampling_ratio=0)
        with pytest.raises(ValueError, match="maxNestedFields"):
            JsonSchemaInferrer(max_nested_fields=0)


def id_keyed_document(form_id, keys=90):
    """A document like IQVIA's patient forms: an object keyed by ids unique to the document."""
    return {
        "_id": {"_oid": form_id},
        "details": {
            "attribute": {
                f"{form_id}_attribute_{i}": {"name": f"attribute_{i % 15}", "value": "x"} for i in range(keys)
            },
            "code": "c",
        },
    }


class TestMapInference:
    def test_keys_that_differ_per_document_become_a_map(self):
        inferrer = infer(*(id_keyed_document(form_id=f"f{n}") for n in range(20)))
        assert inferrer.structure() == {
            "_id": {"_oid": "VARCHAR"},
            "details": {
                "attribute": 'MAP(VARCHAR, STRUCT("name" VARCHAR, "value" VARCHAR))',
                "code": "VARCHAR",
            },
        }
        assert inferrer.map_fields() == ["details.attribute"]
        assert inferrer.collapsed_fields() == []

    def test_running_schema_stays_small(self):
        # Without folding the union reaches 90 * 2000 = 180,000 fields (and inference is quadratic).
        inferrer = infer(*(id_keyed_document(form_id=f"f{n}") for n in range(2000)))
        assert count_fields(inferrer.inferred) == 4

    def test_threshold_none_keeps_sparks_struct(self):
        inferrer = infer(*(id_keyed_document(form_id=f"f{n}") for n in range(10)), map_inference_threshold=None)
        assert inferrer.map_fields() == []
        assert len(inferrer.inferred[1]["details"][1]["attribute"][1]) == 900
        assert inferrer.structure()["details"] == "JSON"  # 1,801 fields: the nesting budget still applies

    def test_wide_object_with_stable_keys_stays_a_struct(self):
        wide = {f"field_{i}": i for i in range(300)}
        inferrer = infer(*({"id": n, "wide": wide} for n in range(5)))
        assert inferrer.map_fields() == []
        assert len(inferrer.structure()["wide"]) == 300

    def test_wide_object_with_optional_keys_stays_a_struct(self):
        # 250 known keys, each document has a different 200 of them: the union never doubles.
        inferrer = infer(*({"o": {f"k{i}": 1 for i in range(n, n + 200)}} for n in range(0, 50, 10)))
        assert inferrer.map_fields() == []
        assert len(inferrer.structure()["o"]) == 240

    def test_small_id_keyed_objects_fold_once_past_the_threshold(self):
        docs = ({"tags": {f"id{n}_{i}": True for i in range(3)}} for n in range(100))
        inferrer = infer(*docs, map_inference_threshold=20)
        assert inferrer.structure() == {"tags": "MAP(VARCHAR, BOOLEAN)"}

    def test_top_level_never_folds(self):
        inferrer = infer(*({f"col_{n}_{i}": n for i in range(5)} for n in range(100)), map_inference_threshold=10)
        assert len(inferrer.structure()) == 500
        assert inferrer.map_fields() == []

    def test_map_values_merge_like_spark_fields(self):
        docs = [{"m": {f"a{n}_{i}": {"x": 1} for i in range(10)}} for n in range(20)]
        docs.append({"m": {"late": {"x": 1.5, "y": "s"}}})
        inferrer = infer(*docs, map_inference_threshold=15)
        assert inferrer.structure() == {"m": 'MAP(VARCHAR, STRUCT("x" DOUBLE, "y" VARCHAR))'}
        conflicting = infer(*docs, {"m": {"z": "text"}}, map_inference_threshold=15)
        assert conflicting.structure() == {"m": "MAP(VARCHAR, VARCHAR)"}

    def test_maps_inside_arrays(self):
        docs = [{"rows": [{"cells": {f"r{n}_{i}": i for i in range(30)}}]} for n in range(20)]
        inferrer = infer(*docs, map_inference_threshold=40)
        assert inferrer.structure() == {"rows": [{"cells": "MAP(VARCHAR, BIGINT)"}]}
        assert inferrer.map_fields() == ["rows[].cells"]

    def test_merge_types_folds_struct_into_map(self):
        assert merge_types(left=("map", "BIGINT"), right=("struct", {"a": "DOUBLE"})) == ("map", "DOUBLE")
        assert merge_types(left=("struct", {"a": "BIGINT"}), right=("map", "BIGINT")) == ("map", "BIGINT")
        assert merge_types(left=("map", "BIGINT"), right="VARCHAR") == "VARCHAR"

    def test_nesting_budget_counts_a_map_by_its_value(self):
        wide_value = ("struct", {f"f{i}": "BIGINT" for i in range(5)})
        inferred = ("struct", {"m": ("map", wide_value), "n": ("map", "BIGINT")})
        assert apply_nesting_budget(inferred=inferred, max_nested_fields=3) == (
            "struct",
            {"m": "JSON", "n": ("map", "BIGINT")},
        )

    def test_id_keys_need_evidence_before_folding(self):
        # Keys in 1 of 5 objects (20%) are still above DuckDB's 10% appearance threshold.
        assert infer(*(id_keyed_document(form_id=f"f{n}") for n in range(5))).map_fields() == []
        assert infer(*(id_keyed_document(form_id=f"f{n}") for n in range(11))).map_fields() == ["details.attribute"]

    @pytest.mark.parametrize("odd_one", [{}, {"field_7": 1}], ids=["empty", "sparse"])
    def test_one_odd_object_never_folds_a_wide_struct(self, odd_one):
        wide = {f"field_{i}": i for i in range(300)}
        docs = [{"id": n, "wide": wide} for n in range(50)]
        for ordered in (docs + [{"id": 99, "wide": odd_one}], [{"id": 99, "wide": odd_one}] + docs):
            inferrer = infer(*ordered)
            assert inferrer.map_fields() == []
            assert len(inferrer.structure()["wide"]) == 300

    def test_sparse_record_with_a_fixed_vocabulary_stays_a_struct(self):
        import random

        rng = random.Random(7)
        docs = [{"o": {f"k{i}": 1 for i in rng.sample(range(450), 200)}} for _ in range(60)]
        assert infer(*docs).map_fields() == []

    def test_schema_does_not_depend_on_document_order(self):
        import random

        rng = random.Random(3)
        docs = [id_keyed_document(form_id=f"f{n}") for n in range(30)] + [
            {"_id": {"_oid": "x"}, "details": {"attribute": {}, "code": "c"}}
        ]
        expected = infer(*docs).structure()
        for _ in range(5):
            rng.shuffle(docs)
            assert infer(*docs).structure() == expected

    def test_invalid_threshold(self):
        with pytest.raises(ValueError, match="mapInferenceThreshold"):
            JsonSchemaInferrer(map_inference_threshold=0)


class TestToDuckDBType:
    def test_types(self):
        assert to_duckdb_type(None) == "VARCHAR"
        assert to_duckdb_type(("array", ("map", "BIGINT"))) == "MAP(VARCHAR, BIGINT)[]"
        assert (
            to_duckdb_type(("struct", {"b": "VARCHAR", 'we"ird name': ("array", None), "a": ("struct", {})}))
            == 'STRUCT("a" JSON, "b" VARCHAR, "we""ird name" VARCHAR[])'
        )


class TestEmptyValuesLikeSpark:
    def test_empty_string_does_not_turn_a_typed_field_into_text(self):
        inferrer = infer({"qty": 5, "addr": {"city": "x"}, "v": [1, 3]}, {"qty": "", "addr": "", "v": ["", 2]})
        assert inferrer.structure() == {"addr": {"city": "VARCHAR"}, "qty": "BIGINT", "v": ["BIGINT"]}

    def test_only_empty_string_is_a_string(self):
        assert infer({"s": ""}, {"s": None}).structure() == {"s": "VARCHAR"}

    def test_fields_only_ever_empty_objects_are_dropped(self):
        inferrer = infer({"id": 1, "meta": {}, "a": {"b": {}, "c": 1}, "arr": [{}]}, {"id": 2, "meta": {}})
        assert inferrer.structure() == {"a": {"c": "BIGINT"}, "id": "BIGINT"}
