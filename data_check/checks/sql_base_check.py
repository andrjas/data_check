from contextlib import suppress
from pathlib import Path
from typing import cast

import numpy as np
import pandas as pd

from data_check.sql.query_result import QueryResult

from ..file_ops import read_sql_file
from ..result import DataCheckResult, ResultType
from .base_check import BaseCheck


class SQLBaseCheck(BaseCheck):
    """Implements basic functionality for SQL checks.
    Base class for others, not really a check in itself.
    """

    def get_sql_result(self) -> DataCheckResult | QueryResult:
        return self.read_sql_file(sql_file=self.check_path)

    def read_sql_file(self, sql_file: Path) -> DataCheckResult | QueryResult:
        try:
            query = read_sql_file(
                sql_file=sql_file, template_data=self.data_check.template_data
            )
            return self.data_check.sql.run_query_with_result(
                query, params=self.data_check.sql_params
            )
        except Exception as exc:
            return self.data_check.output.prepare_result(
                ResultType.FAILED_WITH_EXCEPTION, source=sql_file, exception=exc
            )

    @staticmethod
    def merge_results(
        sql_result: pd.DataFrame, expect_result: pd.DataFrame
    ) -> pd.DataFrame:
        """
        Merges the results of a SQL query and the expected results.
        Returns the merged DataFrame.
        """
        SQLBaseCheck.convert_mixed_columns(sql_result, expect_result)
        SQLBaseCheck.convert_mixed_tzinfo_columns(sql_result, expect_result)

        try:
            df_merged = sql_result.merge(expect_result, indicator=True, how="outer")
        except pd.errors.MergeError as e:
            raise e
        except ValueError:
            # treat both columns as str if their data types differ
            for sc in cast(list[str], sql_result.columns):
                if (
                    sc in expect_result.columns
                    and sql_result[sc].dtype != expect_result[sc].dtype
                ):
                    sql_result[sc], expect_result[sc] = SQLBaseCheck.convert_dtypes(
                        sql_result[sc], expect_result[sc]
                    )
            df_merged = sql_result.merge(expect_result, indicator=True, how="outer")
        return df_merged

    @staticmethod
    def convert_mixed_columns(df_1: pd.DataFrame, df_2: pd.DataFrame):
        integer_types = (int, np.integer)
        float_types = (float, np.floating)
        numeric_types = (*integer_types, *float_types)
        for column in df_1.columns.intersection(df_2.columns):
            left, right = df_1[column], df_2[column]
            has_object_column = object in (left.dtype, right.dtype)
            if left.dtype == right.dtype and not has_object_column:
                continue
            types = SQLBaseCheck.comparison_types(left) | SQLBaseCheck.comparison_types(
                right
            )
            if all(issubclass(t, numeric_types) for t in types):
                has_integer = any(issubclass(t, integer_types) for t in types)
                has_float = any(issubclass(t, float_types) for t in types)
                if has_integer and has_float:
                    # Python compares integers and floats without rounding the integers.
                    df_1[column] = SQLBaseCheck.box_numeric_values(left)
                    df_2[column] = SQLBaseCheck.box_numeric_values(right)
            elif has_object_column and len(types) > 1 and all(
                t is str or issubclass(t, numeric_types) for t in types
            ):
                df_1[column], df_2[column] = SQLBaseCheck.convert_dtypes(left, right)

    @staticmethod
    def comparison_types(column: pd.Series) -> set[type]:
        if column.dtype == object:
            return {type(value) for value in column.dropna().array}
        return {column.dtype.type}

    @staticmethod
    def box_numeric_values(column: pd.Series) -> pd.Series:
        if column.dtype != object:
            return column.astype(object)
        values = (
            value.item() if isinstance(value, np.number) else value for value in column
        )
        return pd.Series(values, index=column.index, dtype=object)

    @staticmethod
    def convert_dtypes(
        col_1: pd.Series, col_2: pd.Series
    ) -> tuple[pd.Series, pd.Series]:
        # float64 can be in scientific notation, so it cannot be compared against a str
        if np.float64 in (col_1.dtype, col_2.dtype):
            # use Float64 instead of np.float64 since it is nullable
            with suppress(Exception):
                col_1 = col_1.astype("Float64")
            with suppress(Exception):
                col_2 = col_2.astype("Float64")
        else:
            col_1 = col_1.astype("str")
            col_2 = col_2.astype("str")
        return col_1, col_2

    @staticmethod
    def convert_mixed_tzinfo_columns(df_1: pd.DataFrame, df_2: pd.DataFrame):
        """Compare local clock times when only one datetime column has a timezone."""
        for column in df_1.columns.intersection(df_2.columns):
            left_dtype, right_dtype = df_1[column].dtype, df_2[column].dtype
            if not (
                pd.api.types.is_datetime64_any_dtype(left_dtype)
                and pd.api.types.is_datetime64_any_dtype(right_dtype)
            ):
                continue
            left_aware = isinstance(left_dtype, pd.DatetimeTZDtype)
            right_aware = isinstance(right_dtype, pd.DatetimeTZDtype)
            if left_aware and not right_aware:
                df_1[column] = df_1[column].dt.tz_localize(None)
            elif right_aware and not left_aware:
                df_2[column] = df_2[column].dt.tz_localize(None)
