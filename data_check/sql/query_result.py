from typing import cast

import pandas as pd
from pandas.api.types import is_string_dtype
from sqlalchemy.engine.cursor import CursorResult
from sqlalchemy.engine.row import Row

from ..date import parse_date_columns
from ..exceptions import DataCheckError


class QueryResult:
    def __init__(self, query: str, result: CursorResult | None):
        self.query = query
        self.data: list[Row] = []
        self.columns: list[str] = []
        self._df: pd.DataFrame | None = None
        self._date_columns: list[str] = []

        if result is not None:
            self.columns = list(result.keys())
            if len(set(self.columns)) != len(self.columns):
                raise DataCheckError("Data columns not unique")
            self.data = cast(list[Row], result.fetchall())

    @property
    def date_columns(self) -> list[str]:
        if self._df is None:
            self._load_df()
        return self._date_columns

    @property
    def string_columns(self) -> list[str]:
        return [
            k
            for k in cast(list[str], self.df.keys())
            if is_string_dtype(self.df[k]) and k not in self.date_columns
        ]

    def _load_df(self):
        # use coerce_float=True as it is used in pandas by default
        frame = pd.DataFrame.from_records(
            self.data,  # type: ignore[arg-type]
            columns=self.columns,
            coerce_float=True,
        )
        date_cols, df = parse_date_columns(frame)
        self._date_columns = date_cols
        self._df = df

    @property
    def df(self) -> pd.DataFrame:
        if self._df is None:
            self._load_df()
        return cast(pd.DataFrame, self._df)

    def __len__(self):
        return len(self.df)
