"""Revisión humana fuera de Temporal: webhook a un portal externo y callback de vuelta.

  workflow ──(activity: webhook firmado)──► portal de revisión (UI web, :8000)
     ▲                                             │ el revisor decide
     └──(Update validado)── gateway (:8001) ◄──────┘ (callback firmado)

- ``portal``: simula el sistema externo (no sabe nada de Temporal).
- ``gateway``: único componente que habla con Temporal para entregar decisiones.
- ``workflow`` / ``activities``: orquestación y envío del webhook.
"""
