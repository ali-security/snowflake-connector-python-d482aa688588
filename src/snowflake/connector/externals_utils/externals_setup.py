#
# Copyright (c) 2012-2023 Snowflake Computing Inc. All rights reserved.
#

from __future__ import annotations

from snowflake.connector.logging_utils.filters import (
    DISABLE_LOG_SECRET_MASKING_ENV,
    install_secret_masking_filters,
)

# Re-exported for tests and callers that import it from here.
__all__ = [
    "DISABLE_LOG_SECRET_MASKING_ENV",
    "MODULES_TO_MASK_LOGS_NAMES",
    "add_filters_to_external_loggers",
    "setup_external_libraries",
]

MODULES_TO_MASK_LOGS_NAMES = [
    "snowflake.connector",
    "snowflake.connector.vendored.urllib3",
    "botocore",
    "boto3",
]


def add_filters_to_external_loggers():
    install_secret_masking_filters(MODULES_TO_MASK_LOGS_NAMES)


def setup_external_libraries():
    """
    Assures proper setup and injections before any external libraries are used.
    """
    add_filters_to_external_loggers()
