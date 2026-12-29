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
        SQLBaseCheck.convert_mixed_object_columns(sql_result, expect_result)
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
    def convert_mixed_object_columns(df_1: pd.DataFrame, df_2: pd.DataFrame):
        # If we have object columns, convert them to string
        # if they contain mixed int/float and string values.
        object_columns = set(df_1.columns[df_1.dtypes == "object"])
        object_columns.update(set(df_2.columns[df_2.dtypes == "object"]))
        for o_col in object_columns:
            if o_col in df_1.columns and o_col in df_2.columns:
                df_1_types = {type(el) for el in df_1[o_col].array}
                df_2_types = {type(el) for el in df_2[o_col].array}
                both_types = df_1_types.union(df_2_types)
                is_numeric_or_str = all(
                    t is str or issubclass(t, (int, float, np.integer, np.floating))
                    for t in both_types
                )
                if len(both_types) > 1 and is_numeric_or_str:
                    # convert if the columns mix str with a numeric type, or mix
                    # different numeric types (e.g. a float column compared against
                    # an object column of Python ints, which would otherwise be
                    # compared at full precision instead of float precision)
                    df_1[o_col], df_2[o_col] = SQLBaseCheck.convert_dtypes(
                        df_1[o_col], df_2[o_col]
                    )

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
