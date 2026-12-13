# ADR-0003: Explicitar criterios y métricas de deduplicación en el README del paso 4

- **Estado:** Aceptado
- **Fecha del acuerdo:** 2026-12-08 (America/Buenos_Aires)
- **Fecha de registro:** 2026-12-08 (America/Buenos_Aires)
- **Reemplaza a:** Ninguno
- **Reemplazado por:** No aplica

## Contexto

Al explicar al usuario cómo se mide la deduplicación, se distinguieron la selección de candidatos, la clasificación de coincidencias, el avance de la verificación y las acciones aplicadas. El usuario pidió comprobar que esta explicación estuviera en el README del paso 4.

El README ya describía el criterio general de conservación, pero no explicitaba los umbrales de cobertura del 95 % y Jaccard de 0,85, sus fórmulas ni el significado de los contadores. El diagnóstico remoto revisado en el ADR-0002 aporta un ejemplo fechado de esas diferencias.

## Decisión y motivo

Completar `Procesamiento/4 - Dedup interna/README.md` con las reglas que ya implementa el motor: selección de candidatos, orden y umbrales de clasificación, normalización, cálculo de Jaccard y cobertura, interpretación del avance y separación entre coincidencias de pares y registros eliminados o recortados.

Explicitar también que los contadores no evalúan precisión ni recuperación frente a una muestra etiquetada. El ejemplo del checkpoint debe tener fecha y referencia a la evidencia para no presentarse como un estado actual permanente.

El alcance de este acuerdo es documental. La fecha indicada no atribuye una fecha de aprobación original a los umbrales existentes ni modifica los criterios de procesamiento.

## Alternativas consideradas

- Mantener solo el resumen anterior: deja implícitas las fórmulas y permite confundir pares comprobados con duplicados encontrados.
- Conservar el detalle únicamente en la conversación: dificulta consultar el funcionamiento desde el repositorio.
- Reescribir todo el README: no es necesario para completar esta explicación; se conserva el contenido restante.

## Consecuencias

- La documentación permite interpretar las clasificaciones y los resultados sin depender de la conversación.
- Los cambios futuros en estas reglas deben reflejarse en la explicación correspondiente.
- La documentación distingue evidencia de funcionamiento y evaluación de calidad; no certifica la auditoría completa ni autoriza acciones sobre el corpus.

## Implementación y validación pendientes

Se añade la explicación al README y se contrasta con `dedup_core.py`, `4_Dedup_interna.py` y `hf/diagnose_resume.py`. Se revisan las rutas, referencias y formato de los cambios documentales.

La verificación restante del corpus y una evaluación con datos etiquetados siguen pendientes. Este trabajo no modifica el motor ni ejecuta Jobs.

## Referencias

- [Explicación de detección y métricas](<../Procesamiento/4 - Dedup interna/README.md#cómo-se-detectan-y-se-miden-las-coincidencias>).
- [Reglas de comparación](<../Procesamiento/4 - Dedup interna/dedup_core.py>).
- [Motor de auditoría y aplicación](<../Procesamiento/4 - Dedup interna/4_Dedup_interna.py>).
- [Cálculo de contadores del diagnóstico](<../Procesamiento/4 - Dedup interna/hf/diagnose_resume.py>).
- [ADR-0002 y evidencia del diagnóstico](0002-diagnosticar-deduplicacion-desde-copia-con-logs-persistentes.md).
- [ADR-0001: registro de decisiones](0001-registrar-decisiones-en-adr.md).
