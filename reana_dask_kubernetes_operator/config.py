# -*- coding: utf-8 -*-
#
# This file is part of REANA.
# Copyright (C) 2025, 2026 CERN.
#
# REANA is free software; you can redistribute it and/or modify it
# under the terms of the MIT License; see LICENSE file for more details.

"""Reana Dask Kubernetes Operator configuration."""

import os

import kopf
from reana_commons.config import (
    REANA_COMPONENT_PREFIX,
    REANA_RUNTIME_KUBERNETES_NAMESPACE,
)

DASK_PODS_FINALIZER_NAME = "dask.kopf.dev/logs"
"""Finalizer name for Dask pods."""

REANA_OPENSEARCH_ENABLED = (
    os.getenv("REANA_OPENSEARCH_ENABLED", "false").lower() == "true"
)
"""OpenSearch enabled flag."""


def get_dask_pod_labels(component):
    """Return the labels of the Dask pods of REANA workflows to watch.

    :param component: Dask component of the pods, ``scheduler`` or ``worker``.
    """
    return {
        "dask.org/component": component,
        "reana.io/runtime": "dask",
        "app.kubernetes.io/instance": REANA_COMPONENT_PREFIX,
        "reana.io/workflow-uuid": kopf.PRESENT,
    }


def is_in_runtime_namespace(namespace, **_):
    """Return whether a pod runs in the REANA runtime namespace."""
    return namespace == REANA_RUNTIME_KUBERNETES_NAMESPACE
