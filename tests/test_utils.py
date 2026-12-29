# -*- coding: utf-8 -*-
#
# This file is part of REANA.
# Copyright (C) 2025, 2026 CERN.
#
# REANA is free software; you can redistribute it and/or modify it
# under the terms of the MIT License; see LICENSE file for more details.

"""REANA-Dask-Kubernetes-Operator tests."""

import pytest

from reana_dask_kubernetes_operator.utils import extract_component_name


@pytest.mark.parametrize("prefix", ["reana", "worker-lab"])
@pytest.mark.parametrize(
    "pod_suffix, labels, expected",
    [
        (
            "scheduler-8499f4f8b4-qztft",
            {"dask.org/component": "scheduler"},
            "scheduler",
        ),
        (
            "default-worker-0f1e2d3c4b-8499f4cdsv-dsvfd",
            {
                "dask.org/component": "worker",
                "dask.org/workergroup-name": "{cluster}-default",
            },
            "worker-0f1e2d3c4b-8499f4cdsv-dsvfd",
        ),
        ("scheduler-8499f4f8b4-qztft", {}, None),
    ],
)
def test_extract_component_name(prefix, pod_suffix, labels, expected):
    """Take the role from the Dask labels, whatever the component prefix."""
    cluster = f"{prefix}-run-dask-50e66ffb"
    labels = {key: value.format(cluster=cluster) for key, value in labels.items()}
    assert extract_component_name(f"{cluster}-{pod_suffix}", labels) == expected
