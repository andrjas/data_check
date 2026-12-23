import datetime
import locale
import os
from collections.abc import Callable
from pathlib import Path
from typing import IO, Any


class OutputHandler:
    """
    Handles the output for data_check.
    """

    def __init__(self, quiet: bool):
        self.quiet = quiet
        self.encoding = locale.getpreferredencoding(False)
        self.log_path: Path | None = None
        self.printer: Callable[[Any | None], None] = print

    def write_log(self, msg: str):
        if self.log_path:
            with self.log_path.open("a") as log:
                s_log = f"{datetime.datetime.now()}: {msg}{os.linesep}"
                log.write(s_log)

    def print(self, msg: Any, _print: bool = True, log_msg: str = ""):
        msg = str(msg)
        if not self.quiet and _print:
            self.printer(msg)
        self.write_log(log_msg or msg)

    def handle_subprocess_output(self, pipe: IO[bytes], _print: bool = True):
        for line in iter(pipe.readline, b""):
            try:
                # try printing the line with the system encoding
                self.print(line.decode(self.encoding).rstrip(os.linesep), _print=_print)
            except Exception:
                # if this doesn't help, print the raw bytes without the b''
                self.print(str(line)[2:-1].rstrip(os.linesep), _print=_print)
