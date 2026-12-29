# -*- coding: utf-8 -*-
#
# This file is part of REANA.
# Copyright (C) 2026 CERN.
#
# REANA is free software; you can redistribute it and/or modify it
# under the terms of the MIT License; see LICENSE file for more details.

"""Tests for the Dask pod watcher."""

from types import SimpleNamespace
from unittest.mock import Mock, patch

import kopf
import pytest
from kopf._core.intents.registries import _matches_filter_callback, _matches_labels
from reana_commons.config import REANA_RUNTIME_KUBERNETES_NAMESPACE

from reana_dask_kubernetes_operator import watcher
from reana_dask_kubernetes_operator.watcher import _store_pod_logs

WORKFLOW_ID = "50e66ffb-0000-0000-0000-000000000000"
DASK_POD_LABELS = {
    "dask.org/cluster-name": "reana-run-dask-50e66ffb",
    "reana.io/workflow-uuid": WORKFLOW_ID,
    "reana.io/user-uuid": "00000000-0000-0000-0000-000000000001",
    "reana.io/runtime": "dask",
    "app.kubernetes.io/instance": "reana",
}


def _matching_pod_handlers(labels, namespace=REANA_RUNTIME_KUBERNETES_NAMESPACE):
    """Return the pod handlers of the watcher that kopf would call for a pod."""
    registry = kopf.get_default_registry()
    pod_handlers = [
        handler
        for handler in [
            *registry._watching.get_all_handlers(),
            *registry._changing.get_all_handlers(),
        ]
        if handler.fn in (watcher.add_finalizer, watcher.on_pod_terminating)
    ]
    assert len(pod_handlers) == 8
    cause = SimpleNamespace(
        body={"metadata": {"labels": labels}}, kwargs={"namespace": namespace}
    )
    return [
        handler
        for handler in pod_handlers
        if _matches_labels(handler, cause, {})
        and _matches_filter_callback(handler, cause, {})
    ]


@pytest.mark.parametrize("component", ["scheduler", "worker"])
def test_handlers_watch_dask_pods_of_reana_workflows(component):
    """Add the finalizer to, and store the logs of, REANA Dask pods."""
    labels = {**DASK_POD_LABELS, "dask.org/component": component}
    assert len(_matching_pod_handlers(labels)) == 4


@pytest.mark.parametrize(
    "labels, namespace",
    [
        ({"reana.io/runtime": None, "reana.io/workflow-uuid": None}, None),
        ({"reana.io/workflow-uuid": None}, None),
        ({"app.kubernetes.io/instance": "other"}, None),
        ({"reana.io/runtime": "batch"}, None),
        ({}, "other-namespace"),
    ],
)
def test_handlers_leave_other_dask_pods_alone(labels, namespace):
    """Leave Dask pods of other workflows, instances and namespaces alone."""
    pod_labels = {**DASK_POD_LABELS, "dask.org/component": "worker", **labels}
    pod_labels = {key: value for key, value in pod_labels.items() if value}
    assert not _matching_pod_handlers(
        pod_labels, namespace or REANA_RUNTIME_KUBERNETES_NAMESPACE
    )


def test_store_pod_logs_preserves_newlines():
    """Raw Dask pod log bytes are stored as str with newlines preserved.

    Guards against kubernetes 36.x's str-deserialiser regression that
    turns ``bytes`` payloads into ``"b'...'"`` repr strings with literal
    backslash-n inside; such strings would also break the ``ServiceLog.log``
    JSONB column serialisation.
    """
    pod_logs = b"scheduler started\nworker connected\n"
    service = Mock(id_="service-id", logs=[])
    session = Mock()
    session.query.return_value.filter_by.return_value.first.return_value = service
    service_log = Mock()
    # Pass the k8s client mock via the ``new=`` positional argument so that
    # ``unittest.mock.patch`` does not introspect the original attribute.
    # ``current_k8s_corev1_api_client`` is a werkzeug ``LocalProxy``; any
    # ``getattr``/``hasattr`` on the proxy resolves the underlying object,
    # which in turn calls ``k8s_config.load_incluster_config()`` and fails
    # outside a Kubernetes cluster.
    k8s_client = Mock()
    k8s_client.read_namespaced_pod_log.return_value = Mock(data=pod_logs)

    with (
        patch(
            "reana_dask_kubernetes_operator.watcher.current_k8s_corev1_api_client",
            k8s_client,
        ),
        patch("reana_dask_kubernetes_operator.watcher.Session", return_value=session),
        patch(
            "reana_dask_kubernetes_operator.watcher.ServiceLog",
            return_value=service_log,
        ) as service_log_class,
    ):
        _store_pod_logs(
            name="reana-run-dask-50e66ffb-scheduler-pod",
            meta={
                "labels": {**DASK_POD_LABELS, "dask.org/component": "scheduler"},
                "uid": "pod-uid",
            },
            namespace="default",
            logger=Mock(),
        )

    session.query.return_value.filter_by.assert_called_once_with(
        name="dask-service-50e66ffb"
    )
    stored_log = service_log_class.call_args.kwargs["log"]
    assert stored_log["component"] == "scheduler"
    assert isinstance(stored_log["content"], str)
    assert stored_log["content"] == pod_logs.decode("utf-8")
    assert "b'" not in stored_log["content"]
    assert "\\n" not in stored_log["content"]
    session.add.assert_called_once_with(service_log)
    session.commit.assert_called_once_with()
    # Lock in the kubernetes 36.x workaround: the call MUST pass
    # ``_preload_content=False`` so we get raw bytes from urllib3
    # instead of the broken str-deserialiser output.
    assert k8s_client.read_namespaced_pod_log.called
    for call in k8s_client.read_namespaced_pod_log.call_args_list:
        assert call.kwargs.get("_preload_content") is False
