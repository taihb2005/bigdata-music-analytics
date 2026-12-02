"""Offline ALS/BPR recommendation jobs for the Gold layer."""

from .interactions import InteractionMatrix, build_interaction_matrix
from .trainer import train_model

__all__ = ["InteractionMatrix", "build_interaction_matrix", "train_model"]
