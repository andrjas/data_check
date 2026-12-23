
from data_check.sql.load_mode import LoadMode

from .load_step import LoadStep


class AppendStep(LoadStep):
    mode: str | LoadMode = LoadMode.APPEND
