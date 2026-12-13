# ADR-0007: Acotar disco y RAM en la reanudación oficial

- **Estado:** Aceptado
- **Fecha del acuerdo:** 2026-12-09 (`America/Buenos_Aires`)
- **Fecha de registro:** 2026-12-09 (`America/Buenos_Aires`)
- **Reemplaza a:** [ADR-0006](0006-reanudar-auditoria-oficial-con-entrada-en-disco-local.md)
- **Reemplazado por:** No aplica

## Contexto

El primer tramo oficial conservó el rendimiento de la copia local, pero el pod fue expulsado por el límite de 50 GB mientras preparaba el primer snapshot. El avance duradero permaneció en 4.402.000 pares. El usuario aprobó probar y operar con 40 GB de disco y 28 GB de RAM como presupuestos.

## Decisión y motivo

Descargar y verificar por SHA-256 el JSONL a disco local mediante la API del bucket. Confirmar el último lote, cerrar el lector y retirar la copia del JSONL antes de crear cada snapshot. Sustituir los snapshots periódicos durante la lectura por una publicación al cierre de cada tramo. Validar por descarga el SHA-256, `quick_check`, fase y cursor de cada snapshot nuevo antes de actualizar `latest.json`. Conservar el primer snapshot oficial como respaldo.

Medir los bloques de disco asignados bajo la carpeta que contiene el SQLite, JSONL, temporales y cachés de transferencia. Registrar el espacio libre del sistema de archivos por separado. La medición de carpetas controladas no sustituye la contabilidad de la cuota de Hugging Face. Medir la RAM del cgroup completo, incluida su caché de archivos. Los umbrales de 40.000.000.000 y 28.000.000.000 bytes son presupuestos de medición y cierre, no cuotas impuestas al pod por el kernel.

Primero correr un diagnóstico de diez minutos de verificación. Comparar los primeros 3.000 pares y sus coincidencias con el benchmark local del ADR-0005. Pasar a la auditoría oficial si restaura su snapshot, completa el tramo previsto, observa picos inferiores a ambos presupuestos y proyecta un tiempo inferior a 50,95 días incluyendo preparación y publicación. El primer tramo oficial será de 30 minutos. Los siguientes serán de hasta una hora, uno a la vez, siempre desde el último checkpoint confirmado. La agrupación y exportación se ejecutan en un Job separado al agotar los candidatos.

## Alternativas consideradas

- Mantener el JSONL durante la creación de cada snapshot. Concentra el pico de uso de disco que precedió la expulsión.
- Volver a las lecturas dispersas desde el bucket. El ADR-0005 midió un ritmo menor para el mismo tramo.
- Cambiar de hardware. Daría más espacio, pero no probaría los presupuestos aprobados y puede aumentar el costo.

## Consecuencias

- Se descarga el JSONL al inicio de cada tramo. Los tiempos de esa preparación entran en la proyección.
- Una interrupción antes de la publicación conserva el último checkpoint confirmado. Al alcanzar un umbral de reserva durante la lectura, el verificador cierra el lote disponible para poder publicar si se mantienen los presupuestos.
- Los criterios de deduplicación y la aprobación de acciones siguen vigentes.

## Implementación y validación pendientes

Los launchers del benchmark y de la auditoría comparten el worker del modo `-ResourceBounded`. Se comprobarán los resultados simulados, el diagnóstico real y el primer avance oficial en este orden.

## Seguimiento del 2026-12-09 (America/Buenos_Aires)

Pasaron las 36 pruebas locales y la previsualización de ambos launchers. La prueba con un bucket simulado confirmó que se libera el JSONL antes de preparar la publicación y que fallar durante la restauración conserva el puntero anterior. Hugging Face aceptó el diagnóstico con ID `anna-bianca/6b1a0c86521aa6716e05c5b8`.

El diagnóstico terminó en `COMPLETED` a las 23:39:43, hora argentina. Verificó **7.157 pares en 600,30 segundos**, con **11,92 pares por segundo**. Las coincidencias de los primeros 3.000 pares fueron iguales a las del benchmark anterior. Se restauró el snapshot de diagnóstico, que registra 4.409.157 pares y el último par `[1990465, 2381124]`.

El pico observado de disco controlado fue **31,52 GB** al descargar y validar el JSONL. Durante la creación del snapshot fue **14,84 GB**. El máximo de RAM del cgroup fue **25,06 GB**. Descargar y validar la entrada tomó 144,29 segundos. La restauración de origen, copia del snapshot y publicación con restauración tomaron 75,39, 98,43 y 99,54 segundos, respectivamente. A ese ritmo, la proyección fue **17,22 días** para verificar los pares pendientes en tramos de una hora incluyendo sus costos de preparación y cierre. La agrupación y la exportación quedan fuera de la proyección.

Antes del primer envío oficial se añadió la persistencia periódica de `resources.json` y se comprobó que el umbral de RAM usa el pico del kernel aun cuando el uso actual ya bajó. La suite quedó en 37 pruebas aprobadas.

Confirmadas las condiciones del diagnóstico, se verificó que el puntero oficial seguía en 4.402.000 pares y que no había otro Job de auditoría activo. Se envió el primer tramo oficial de 30 minutos como `anna-bianca/6b1a11e927757469b97142cf`. El benchmark de 7.157 pares se conserva aparte y el tramo oficial parte del checkpoint validado de origen.

La primera consulta del tramo oficial confirmó la restauración del origen, la validación del JSONL y el primer lote de 1.000 pares escrito en SQLite. El cierre y la publicación del nuevo checkpoint quedaron en curso. Su carpeta remota de informes es `Base de datos/4 - Dedup interna/v1.0.0/runs/completo-v1/diagnosticos/oficial-resource-20261210T024345Z-d52f0299/`.

## Cierre comprobado el 2026-12-13 (America/Buenos_Aires)

La consulta a HF confirmó `COMPLETED` el 10 de diciembre a las 00:21:33 de Argentina, con 2.250 segundos de ejecución. El informe indica `paused`, cierre por tiempo y restauración verificada. Confirmó 19.181 pares nuevos: el avance oficial es **4.421.181**, quedan **15.869.013** y la fase sigue en `candidates`. `latest.json` coincide con el checkpoint publicado, SHA-256 `8860bc959c419e185ae492c437b055be7406cffd8683de7c61d31199ee6adf40`.

El ritmo fue 10,65 pares por segundo, con picos de 31.525.453.824 bytes de disco controlado y 24.466.800.640 bytes de RAM. La proyección fue 19,26 días incluyendo preparación y publicación en tramos horarios, sin agrupación/exportación. La consulta no encontró auditorías activas de `completo-v1`. La evidencia está en `Base de datos/4 - Dedup interna/revision-20261213/`. El [ADR-0008](0008-preparar-campana-automatica-sin-iniciar-workers.md) registra la preparación posterior de una campaña automática y la condición de conversar antes de iniciar nuevos Jobs.

## Referencias

- [Fallo del primer tramo oficial](0006-reanudar-auditoria-oficial-con-entrada-en-disco-local.md#cierre-observado-el-2026-12-09-americabuenos_aires).
- [Benchmark de referencia](0005-comparar-deduplicacion-con-entrada-en-disco-local.md).
- [Worker de tramos](<../Procesamiento/4 - Dedup interna/hf/bounded_resume.py>).
- [Medición de recursos](<../Procesamiento/4 - Dedup interna/hf/resource_watch.py>).
- [Diagnóstico remoto de los presupuestos](https://huggingface.co/jobs/anna-bianca/6b1a0c86521aa6716e05c5b8).
- [Informe descargado del diagnóstico](<../Base de datos/4 - Dedup interna/diagnostico-completo-v1/benchmark-resource-20261210T022041Z-c629c56b/result.json>).
- [Primer tramo oficial con los presupuestos de recursos](https://huggingface.co/jobs/anna-bianca/6b1a11e927757469b97142cf).
