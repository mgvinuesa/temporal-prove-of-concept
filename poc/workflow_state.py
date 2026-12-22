"""Estado consultable común a los workflows de la POC.

``EventLog`` guarda en ``self.state`` el paso actual y una lista de eventos con
hora. Es código de workflow: usa ``workflow.now()`` (hora determinista del
historial, en UTC) y nunca ``datetime.now()``.

Cada workflow sigue declarando su propio ``@workflow.query get_state`` para que
el handler quede explícito en la clase registrada.
"""
from typing import Any

from temporalio import workflow


class EventLog:
    """Mixin con el estado del workflow y los helpers para registrar eventos."""

    state: dict[str, Any]

    def _init_state(self, **extra: Any) -> None:
        """Inicializa ``self.state`` con ``step``, ``events`` y los campos extra."""
        self.state = {"step": "init", "events": [], **extra}

    def _event(self, msg: str) -> None:
        """Añade un evento con la hora del workflow (HH:MM:SS UTC)."""
        self.state["events"].append(f"{workflow.now().strftime('%H:%M:%S')} {msg}")

    def _step(self, step: str) -> None:
        """Cambia el paso actual y lo registra como evento."""
        self.state["step"] = step
        self._event(f"-> {step}")
