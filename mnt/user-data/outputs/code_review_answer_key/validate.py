import logging

logger = logging.getLogger(__name__)


class ValidationError(Exception):
    pass


def check_schema_compatible(old_schema, new_schema):
    old_fields = {f.name: f.dataType for f in old_schema.fields}
    new_fields = {f.name: f.dataType for f in new_schema.fields}

    removed = set(old_fields) - set(new_fields)
    if removed:
        raise ValidationError(f"Breaking change: columns removed: {removed}")

    for col_name, dtype in old_fields.items():
        if col_name in new_fields and new_fields[col_name] != dtype:
            raise ValidationError(
                f"Breaking change: {col_name} type changed from {dtype} to {new_fields[col_name]}"
            )


def validate_output(agg_df, min_expected_rows=1):
    """
    A real validation gate — checked in the pipeline AND as a CI/CD pre-deploy gate
    against staging data. This is what catches "the job succeeded but the numbers
    are wrong" bugs that unit tests on toy fixtures can't see.
    """
    total = agg_df.count()
    if total < min_expected_rows:
        raise ValidationError(f"Output has only {total} rows — expected at least {min_expected_rows}")

    null_amounts = agg_df.filter(agg_df["sum(amount)"].isNull()).count()
    if null_amounts / total > 0.01:
        raise ValidationError(f"Too many null revenue rows: {null_amounts}/{total}")

    negative = agg_df.filter(agg_df["sum(amount)"] < 0).count()
    if negative > 0:
        raise ValidationError(f"Found {negative} rows with negative revenue")

    logger.info("Validation passed: %d rows, %d nulls, %d negative", total, null_amounts, negative)
    return True
