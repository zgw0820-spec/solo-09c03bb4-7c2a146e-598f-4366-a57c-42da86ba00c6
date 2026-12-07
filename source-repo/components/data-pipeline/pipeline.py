"""Data pipeline (version 1)."""


def process(records):
    return [r * 2 for r in records]
