"""Shared task policy metadata. Authentication belongs to the host router."""
from dataclasses import dataclass
import math
import re


@dataclass(frozen=True)
class BusinessDeadline:
    """A host-supplied deadline with complete provenance, never model input.

    Format validation does not authenticate a person or grant authorization.
    Only an authenticated human router may construct and submit this metadata.
    """
    at: float
    source_app: str
    source_user: str
    source_message: str

    def __post_init__(self):
        if type(self.at) not in (int, float):
            raise ValueError("finite positive business deadline required")
        try:
            numeric = float(self.at)
        except OverflowError:
            raise ValueError("finite positive business deadline required") from None
        if not math.isfinite(numeric) or numeric <= 0:
            raise ValueError("finite positive business deadline required")
        object.__setattr__(self, "at", numeric)
        for value, prefix in ((self.source_app, "cli_"), (self.source_user, "ou_"),
                              (self.source_message, "om_")):
            if not isinstance(value, str) or not re.fullmatch(prefix + r"[A-Za-z0-9_]+", value):
                raise ValueError("concrete human deadline provenance required")
