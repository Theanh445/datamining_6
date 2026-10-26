import unittest

import pandas as pd

from etl_data_cleaning import clean_dataframe


class CleanDataFrameTests(unittest.TestCase):
    def test_normalizes_values_and_drops_invalid_and_duplicate_rows(self) -> None:
        source = pd.DataFrame(
            [
                {"id": "1", "name": " Alice ", "email": "ALICE@example.com", "quantity": "2"},
                {"id": "1", "name": " Alice ", "email": "ALICE@example.com", "quantity": "2"},
                {"id": "2", "name": "Bob", "email": "not-an-email", "quantity": "1"},
                {"id": "3", "name": " Carol ", "email": "carol@example.com", "quantity": "-1"},
                {"id": "4", "name": "   ", "email": "dana@example.com", "quantity": "1"},
            ]
        )

        cleaned = clean_dataframe(
            source,
            table_name="test_users",
            required_columns=("id", "name", "email", "quantity"),
            key_columns=("id",),
            numeric_rules={"id": {"integer": True, "min": 1}, "quantity": {"integer": True, "min": 1}},
            email_columns=("email",),
        )

        self.assertEqual(len(cleaned), 1)
        self.assertEqual(cleaned.loc[0, "id"], 1)
        self.assertEqual(cleaned.loc[0, "name"], "Alice")
        self.assertEqual(cleaned.loc[0, "email"], "alice@example.com")
        self.assertEqual(cleaned.loc[0, "quantity"], 2)
        self.assertEqual(str(cleaned["id"].dtype), "Int64")

    def test_preserves_optional_nulls_and_checks_foreign_keys(self) -> None:
        source = pd.DataFrame(
            [
                {"id": "1", "label": " first ", "parent_id": "10", "updated_at": "2026-01-01"},
                {"id": "2", "label": " second ", "parent_id": "99", "updated_at": "2026-01-01"},
                {"id": "3", "label": " third ", "parent_id": "10", "updated_at": "not-a-date"},
            ]
        )

        cleaned = clean_dataframe(
            source,
            table_name="test_children",
            required_columns=("id", "label", "parent_id", "updated_at"),
            key_columns=("id",),
            numeric_rules={"id": {"integer": True}, "parent_id": {"integer": True}},
            date_columns=("updated_at",),
            foreign_keys={"parent_id": {10}},
        )

        self.assertEqual(len(cleaned), 1)
        self.assertEqual(cleaned.loc[0, "label"], "first")
        self.assertTrue(pd.api.types.is_datetime64_any_dtype(cleaned["updated_at"]))

    def test_converts_blank_optional_fields_to_null_without_dropping_row(self) -> None:
        cleaned = clean_dataframe(
            pd.DataFrame([{"id": "1", "optional": "  "}]),
            table_name="test_optional",
            required_columns=("id",),
            key_columns=("id",),
            numeric_rules={"id": {"integer": True, "min": 1}},
        )

        self.assertEqual(len(cleaned), 1)
        self.assertTrue(pd.isna(cleaned.loc[0, "optional"]))

    def test_preserves_repeated_products_on_distinct_order_lines(self) -> None:
        cleaned = clean_dataframe(
            pd.DataFrame(
                [
                    {"order_id": 7, "line_number": 1, "product_id": 56, "quantity": 1},
                    {"order_id": 7, "line_number": 2, "product_id": 56, "quantity": 2},
                ]
            ),
            table_name="test_order_items",
            required_columns=("order_id", "line_number", "product_id", "quantity"),
            key_columns=("order_id", "line_number"),
            numeric_rules={
                "order_id": {"integer": True, "min": 1},
                "line_number": {"integer": True, "min": 1},
                "product_id": {"integer": True, "min": 1},
                "quantity": {"integer": True, "min": 1},
            },
        )

        self.assertEqual(len(cleaned), 2)
        self.assertEqual(cleaned["product_id"].tolist(), [56, 56])

    def test_drops_conflicting_rows_with_the_same_primary_key(self) -> None:
        cleaned = clean_dataframe(
            pd.DataFrame(
                [
                    {"id": 1, "name": "first"},
                    {"id": 1, "name": "conflicting"},
                    {"id": 2, "name": "valid"},
                ]
            ),
            table_name="test_conflicting_key",
            required_columns=("id", "name"),
            key_columns=("id",),
        )

        self.assertEqual(cleaned.to_dict("records"), [{"id": 2, "name": "valid"}])

    def test_rejects_non_finite_numeric_values(self) -> None:
        cleaned = clean_dataframe(
            pd.DataFrame([{"id": 1, "amount": float("inf")}, {"id": 2, "amount": 10}]),
            table_name="test_finite_values",
            required_columns=("id", "amount"),
            key_columns=("id",),
            numeric_rules={"id": {"integer": True, "min": 1}, "amount": {"min": 0}},
        )

        self.assertEqual(cleaned.to_dict("records"), [{"id": 2, "amount": 10.0}])


if __name__ == "__main__":
    unittest.main()
