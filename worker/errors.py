class BadAudio(Exception):
    """The file is at fault, so trying again won't help."""

    def __init__(self, code, message):
        super().__init__(message)
        self.code, self.message = code, message


class Temporary(Exception):
    """Something is down or slow, and may be back. The text is a short reason, safe to publish."""


class Permanent(Exception):
    """It would fail the same way again, through no fault of the file. The text is only logged."""
