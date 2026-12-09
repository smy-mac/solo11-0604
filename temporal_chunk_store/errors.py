"""Shared rejection type for request validation and capacity conflicts."""


class Rejected(ValueError):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def accept(condition, message, code='invalid'):
    if not condition:
        raise Rejected(code, message)
