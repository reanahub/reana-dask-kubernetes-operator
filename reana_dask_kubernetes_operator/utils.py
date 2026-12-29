# -*- coding: utf-8 -*-
#
# This file is part of REANA.
# Copyright (C) 2025, 2026 CERN.
#
# REANA is free software; you can redistribute it and/or modify it
# under the terms of the MIT License; see LICENSE file for more details.

"""REANA-Dask-Kubernetes-Operator utils."""


def extract_component_name(pod_name: str, labels: dict) -> str | None:
    """Return the Dask component of a pod, ``scheduler`` or ``worker-<id>``.

    :param pod_name: Name of the Dask pod.
    :param labels: Labels of the Dask pod, set by the Dask operator.
    """
    component = labels.get("dask.org/component")
    if component == "scheduler":
        return "scheduler"
    if component == "worker":
        worker_group = labels.get("dask.org/workergroup-name", "")
        if worker_group and pod_name.startswith(f"{worker_group}-"):
            return pod_name[len(worker_group) + 1 :]
        return pod_name
    return None
