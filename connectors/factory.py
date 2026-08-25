"""Connector factory: ``source.type`` -> connector class.

This is the only place that knows the mapping. The ETL engine calls
``create_connector(source)`` and never branches on the source type itself.
"""
from __future__ import annotations

from typing import Dict, Optional, Type

from config.models import SourceConfig
from connectors.base import SourceConnector
from utils.logging import get_logger

log = get_logger("connectors.factory")


class ConnectorFactory:
    _registry: Dict[str, Type[SourceConnector]] = {}

    @classmethod
    def register(cls, type_name: str):
        def decorator(connector_cls: Type[SourceConnector]) -> Type[SourceConnector]:
            if type_name in cls._registry and cls._registry[type_name] is not connector_cls:
                raise ValueError(f"Connector type '{type_name}' is already registered")
            connector_cls.type_name = type_name
            cls._registry[type_name] = connector_cls
            return connector_cls

        return decorator

    @classmethod
    def available(cls):
        return sorted(cls._registry)

    @classmethod
    def create(cls, source: SourceConfig, query: Optional[str] = None,
               **kwargs) -> SourceConnector:
        connector_cls = cls._registry.get(source.type)
        if connector_cls is None:
            raise ValueError(
                f"No connector registered for source.type '{source.type}'. "
                f"Available: {cls.available()}"
            )
        log.debug("Creating %s for source.type=%s", connector_cls.__name__, source.type)
        return connector_cls(source, query=query, **kwargs)


def create_connector(source: SourceConfig, query: Optional[str] = None,
                     **kwargs) -> SourceConnector:
    return ConnectorFactory.create(source, query=query, **kwargs)
