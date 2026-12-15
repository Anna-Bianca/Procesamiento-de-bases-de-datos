# Registro de decisiones

Esta carpeta conserva los ADR del proyecto: registros del contexto, el motivo y las consecuencias de cada decisión acordada. Su objetivo es que podamos entender y continuar el trabajo sin depender del historial de una conversación.

## Índice

| ADR | Decisión | Estado | Fecha del acuerdo |
| --- | --- | --- | --- |
| [0001](0001-registrar-decisiones-en-adr.md) | Registrar las decisiones del proyecto en ADR | Aceptado | 2026-12-08 |
| [0002](0002-diagnosticar-deduplicacion-desde-copia-con-logs-persistentes.md) | Diagnosticar la deduplicación desde una copia con logs persistentes | Aceptado | 2026-12-08 |
| [0003](0003-explicitar-criterios-y-metricas-de-deduplicacion-en-readme.md) | Explicitar criterios y métricas de deduplicación en el README del paso 4 | Aceptado | 2026-12-08 |
| [0004](0004-medir-reanudacion-de-deduplicacion-con-3000-pares.md) | Medir la reanudación de deduplicación con 3.000 pares | Aceptado | 2026-12-08 |
| [0005](0005-comparar-deduplicacion-con-entrada-en-disco-local.md) | Comparar la verificación con el JSONL en disco local del Job | Aceptado | 2026-12-09 |
| [0006](0006-reanudar-auditoria-oficial-con-entrada-en-disco-local.md) | Reanudar la auditoría oficial con el JSONL en disco local | Reemplazado | 2026-12-09 |
| [0007](0007-acotar-disco-y-ram-en-la-reanudacion-oficial.md) | Acotar disco y RAM en la reanudación oficial | Aceptado | 2026-12-09 |
| [0008](0008-preparar-campana-automatica-sin-iniciar-workers.md) | Preparar la campaña automática y revisar antes de iniciar workers | Aceptado | 2026-12-13 |
| [0009](0009-separar-coordinacion-y-workers-de-auditoria.md) | Justificar la separación entre coordinador y workers por tramos | Aceptado | 2026-12-13; justificación registrada el 2026-12-14 |

## Cómo registrar una decisión

1. Consultar los ADR relacionados y copiar [plantilla.md](plantilla.md).
2. Asignar el siguiente número disponible: `0003-titulo-descriptivo.md`, por ejemplo. No renumerar ni reutilizar números existentes.
3. Completar contexto, decisión, motivos, alternativas, consecuencias y referencias. Usar la fecha del acuerdo en `America/Buenos_Aires`; si es retrospectivo, aclarar también cuándo se registró.
4. Indicar el estado correcto y separar la aceptación de la decisión de la implementación o validación que todavía falte.
5. Añadir una fila al índice en el mismo cambio.

## Estados

- **Propuesto:** se está evaluando; todavía no hay un acuerdo.
- **Aceptado:** es una decisión vigente. Puede tener trabajo o validaciones pendientes, que deben quedar explícitos.
- **Reemplazado:** otro ADR cambió la decisión; incluir el enlace al nuevo registro.
- **Retirado:** dejó de aplicarse sin una decisión sustituta; registrar el motivo y la fecha.

Los ADR aceptados conservan el acuerdo original. Los cambios de criterio se registran en un ADR nuevo, enlazando ambos documentos. Las correcciones de errores y el seguimiento pueden añadirse al documento existente con una nota fechada cuando cambien hechos relevantes.
