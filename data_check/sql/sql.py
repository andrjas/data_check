from collections.abc import Iterator, Sequence
from contextlib import contextmanager, suppress
from functools import cached_property
from os import path
from pathlib import Path
from time import sleep, time
from typing import Any, cast

import pandas as pd
from sqlalchemy import create_engine, inspect
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.engine.cursor import CursorResult
from sqlalchemy.engine.reflection import Inspector
from sqlalchemy.engine.row import Row
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.pool import NullPool, SingletonThreadPool
from sqlalchemy.sql import text
from sqlalchemy.sql.elements import TextClause
from sqlalchemy.sql.expression import bindparam

from data_check.config import DataCheckConfig

from ..exceptions import DataCheckError
from ..file_ops import print_csv, write_csv
from ..output import DataCheckOutput
from ..runner import DataCheckRunner
from .query_result import QueryResult
from .table_loader import TableLoader


class DataCheckSql:
    def __init__(
        self,
        connection: str,
        runner: DataCheckRunner | None = None,
        output: DataCheckOutput | None = None,
        config: DataCheckConfig | None = None,
    ) -> None:
        self.connection = connection
        self.__connection: Connection | None = None
        self.__engine: Engine | None = None

        if output is None:
            output = DataCheckOutput()
        self.output = output

        if config is None:
            config = DataCheckConfig()
        self.config = config

        if runner is None:
            runner = DataCheckRunner(
                workers=1, output=self.output, use_process=self.config.use_process
            )
        self.runner = runner

    @cached_property
    def table_loader(self) -> TableLoader:
        """
        Lazy-load a TableLoader.
        """
        return TableLoader(self, self.output, self.config.default_load_mode)

    def get_db_params(self) -> dict[str, Any]:
        """
        Return parameter specific to a database.
        """
        return {}  # no special parameters needed for now

    def keep_connection(self):
        # Do not keep the connection if runner has more than 1 workers.
        # Cannot pickle otherwise.
        return self.runner.workers == 1

    def get_engine(self, extra_params: dict[str, Any] | None = None) -> Engine:
        """
        Return the database engine for the connection.
        """
        # ignore unclosed SSLSocket ResourceWarning for Databricks
        import warnings  # noqa: PLC0415

        if extra_params is None:
            extra_params = {}
        warnings.filterwarnings(
            action="ignore", message="unclosed", category=ResourceWarning
        )

        if self.__engine is None:
            keep_connection = self.keep_connection()
            _engine = create_engine(
                path.expandvars(self.connection),
                **{**self.get_db_params(), **extra_params},
                poolclass=SingletonThreadPool if keep_connection else NullPool,
            )
            self.post_get_engine_hook(_engine)
            if keep_connection:
                self.__engine = _engine
            else:
                return _engine
        return self.__engine

    def post_get_engine_hook(self, engine: Engine):
        pass

    @contextmanager
    def conn(self) -> Iterator[Connection]:
        with self.get_engine().connect() as c:
            yield c
            c.commit()

    def disconnect(self):
        if self.__connection:
            with suppress(ProgrammingError):
                self.__connection.close()
            self.__connection = None
        if self.__engine:
            with suppress(ProgrammingError):
                self.__engine.dispose()
            self.__engine = None

    def __del__(self):
        # __del__ is not always called when the object gets deleted,
        # but when it does, we should disconnect cleanly.
        self.disconnect()

    @property
    def dialect(self) -> str:
        return self.get_engine().dialect.name

    def run_query(
        self, query: str, params: dict[str, Any] | None = None
    ) -> pd.DataFrame:
        """
        Run a query on the database and return a Pandas DataFrame with the result.
        """
        if params is None:
            params = {}
        return self.run_query_with_result(query, params=params).df

    def use_parameters(self) -> bool:
        return True

    def _bindparams(self, query: str) -> TextClause:
        sql = text(query)
        if not self.use_parameters():
            return sql
        for bp in sql._bindparams:
            sql = sql.bindparams(bindparam(bp, expanding=True))
        return sql

    def run_query_with_result(
        self, query: str, params: dict[str, Any] | None = None
    ) -> QueryResult:
        if params is None:
            params = {}
        if not self.connection:
            raise DataCheckError(f"undefined connection: {self.connection}")
        sql = self._bindparams(query)
        with self.conn() as c:
            if self.use_parameters():
                result = QueryResult(query, c.execute(sql, parameters=params))
            else:
                result = QueryResult(query, c.execute(sql))
        return result

    def _try_connect(self, engine) -> bool:
        try:
            with engine.connect():
                pass
            return True
        except Exception as e:
            self.output.print_exception(e)
            return False

    def test_connection(
        self,
        wait=False,
        timeout=DataCheckConfig.wait_timeout,
        retry=DataCheckConfig.wait_retry,
    ) -> bool:
        """
        Returns True if we can connect to the database.
        If "wait" is true, we retry each "retry" second, for "timeout" seconds.
        Mainly for integration tests.
        """
        success_msg = "connecting succeeded"
        engine = self.get_engine(extra_params={"pool_pre_ping": True})
        if wait:
            timeout_time = time() + timeout
            while time() < timeout_time:
                if self._try_connect(engine):
                    self.output.print(success_msg)
                    return True
                else:
                    sleep(retry)
                    self.output.print("retry")
        elif self._try_connect(engine):
            self.output.print(success_msg)
            return True
        self.output.print("connecting failed")
        return False

    def run_sql(
        self,
        query: str,
        output: str | Path = "",
        params: dict[str, Any] | None = None,
        base_path: Path = Path(),
        sort_output: bool = False,
    ) -> bool | Sequence[Row]:
        """
        Runs a SQL statement. If it is a query, a list of the rows is returned,
        otherwise a boolean is returned indicating success or failure of the statement.
        If output is given, the result of the query is written to the file
        relative to base_path.
        """
        if params is None:
            params = {}
        sq_text = self._bindparams(query)
        with self.conn() as connection:
            result: CursorResult
            if self.use_parameters():
                result = connection.execute(
                    sq_text.execution_options(), parameters=params
                )
            else:
                result = connection.execute(sq_text.execution_options())
            try:
                res: Sequence[Row] = result.fetchall()
                columns: list[str] = list(result.keys())
            except Exception:
                return bool(result)
        try:
            df = pd.DataFrame(data=res, columns=columns)
            if output:
                write_csv(
                    df, output=output, base_path=base_path, sort_output=sort_output
                )
            else:
                print_csv(df, self.output.print)
            return self.prepare_result(res, columns)
        except Exception:
            return bool(result)

    def prepare_result(
        self, res: Sequence[Row], columns: list[str]
    ) -> bool | Sequence[Row]:
        """This hook is for dialect specific handling of results."""
        return res

    @property
    def inspector(self) -> Inspector:
        return cast(Inspector, inspect(self.get_engine()))

    def get_truncate_table_statement(self, table_name: str) -> str:
        return f"TRUNCATE TABLE {table_name}"

    def get_drop_table_statement(self, table_name: str) -> str:
        return f"DROP TABLE {table_name}"
