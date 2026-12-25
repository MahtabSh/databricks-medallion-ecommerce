"""Reusable, side-effect-free PySpark transformations.

Databricks notebooks are responsible for reading and writing tables. Functions
in this package only transform DataFrames, which keeps business rules testable.
"""
