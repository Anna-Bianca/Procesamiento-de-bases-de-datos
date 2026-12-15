# ADR-0009: Separar la coordinación y los workers de auditoría

- **Estado:** Aceptado
- **Fecha del acuerdo:** 2026-12-13 (`America/Buenos_Aires`), según ADR-0008
- **Fecha de registro:** 2026-12-14 (`America/Buenos_Aires`)
- **Reemplaza a:** Ninguno
- **Reemplazado por:** No aplica
- **Complementa a:** [ADR-0007](0007-acotar-disco-y-ram-en-la-reanudacion-oficial.md) y [ADR-0008](0008-preparar-campana-automatica-sin-iniciar-workers.md)

## Contexto

La verificación pendiente de la deduplicación requiere varios días. La proyección del último tramo oficial fue de 19,26 días desde un checkpoint de 4.421.181 pares comprobados sobre 20.290.194 candidatos. Esa proyección incluye preparación y publicación en tramos horarios, y deja fuera agrupación, exportación, revisión y aplicación.

La arquitectura de campaña ya fue aceptada en el ADR-0008. El 14 de diciembre el usuario solicitó dejar una justificación explícita y reutilizable de su elección frente a un único worker prolongado. Este registro amplía los motivos y las limitaciones de ese acuerdo; las comparaciones de diseño siguientes no equivalen a un benchmark de las dos arquitecturas completas.

La evidencia que motivó dar prioridad a la recuperación y al almacenamiento es:

- Dos auditorías históricas agotaron sus timeouts de siete días. Un proceso largo terminó sin completar la auditoría y requirió reanudación. Los antecedentes están en `PLAN_HUGGING_FACE_DEDUP.md`, sección 14.
- El primer intento oficial con entrada local fue expulsado al superar el límite de 50 GB de almacenamiento efímero mientras creaba un snapshot. El SQLite temporal había confirmado 41.000 pares adicionales que no llegaron al bucket. El avance recuperable permaneció en 4.402.000 pares. El ADR-0006 documenta el incidente y sus límites de observación.
- El recorrido posterior liberó la entrada antes de crear el snapshot y completó publicación y restauración. El tramo oficial de 30 minutos agregó 19.181 pares, con picos observados de 31,53 GB de disco controlado y 24,47 GB de RAM. El cierre está documentado en el ADR-0007.

La conclusión respaldada por esos hechos es que importa distinguir avance en disco temporal de avance remoto confirmado, y comprobar el cierre de cada tramo. El incidente de disco explica el cambio en el ciclo de lectura y publicación; por sí solo no demuestra que sea obligatorio tener un coordinador separado.

## Decisión y motivo

Operar la auditoría como una campaña con **un coordinador y un único worker de procesamiento activo por vez**. Los workers se suceden; los dos Jobs visibles durante un tramo tienen responsabilidades distintas.

| Componente | Responsabilidad | Límites y estado |
| --- | --- | --- |
| Coordinador en `cpu-basic` | Consultar Jobs y metadatos, registrar el intento de envío, reconciliar envíos inciertos y autorizar el tramo siguiente después de comprobar el cierre anterior. | Consulta cada 60 segundos. Rota a las 23 h 45 min, con timeout exterior de 24 horas. Persiste estado en el bucket. |
| Worker en `cpu-upgrade` | Restaurar SQLite, descargar y validar la entrada, comparar pares, confirmar lotes y publicar/restaurar el checkpoint de cierre. | Hasta una hora de verificación, comprobada entre pares, y timeout exterior de 90 minutos. Presupuestos de medición/cierre de 40 GB de disco y 28 GB de RAM. |
| Programación nativa de HF | Iniciar una sesión del coordinador cuando la anterior haya terminado. | Disparos cada cinco minutos, sin concurrencia; los disparos durante una sesión activa se omiten. |

El worker comprueba la restauración del snapshot descargado. El coordinador contrasta su informe con el monitor, la procedencia del código, el manifiesto oficial, el cursor y los recursos antes de continuar. El coordinador no vuelve a descargar todo el SQLite para hacer otra comprobación independiente de integridad.

Los motivos concretos de la elección son:

1. **Una unidad de ejecución y cierre acotada.** Cada tramo termina con un resultado comprobable. Si falla antes de publicar, se conserva el último checkpoint remoto válido y queda pendiente el trabajo no publicado del tramo en curso. No se promete pérdida cero ni un límite exacto de tiempo de recuperación.
2. **Un ciclo de recursos ya medido.** El worker cierra el lector y libera el JSONL antes del snapshot. Cada worker nuevo obtiene un contenedor y disco temporal nuevos. Esto evita depender durante toda la campaña de una limpieza continua de cachés, temporales y memoria dentro del mismo contenedor. Los presupuestos del código no son cuotas adicionales impuestas por el kernel y no garantizan el éxito de todos los tramos futuros.
3. **Supervisión fuera del proceso que compara textos.** El coordinador permanece disponible para observar que el Job terminó, incluso si el worker fue expulsado o agotó su timeout. Las salidas por error suspenden la campaña para revisión; no se encadenan reintentos de procesamiento indefinidos.
4. **Continuidad sin la computadora del operador.** La programación recupera una sesión del coordinador que terminó. El estado persistido permite adoptar el worker en curso y evita repetir un envío cuya respuesta se perdió. La continuación normal se automatiza, manteniendo un solo worker oficial activo.
5. **Reutilización y trazabilidad.** Se conserva el motor de comparación y el recorrido acotado del ADR-0007, con el código fijado por commit y hashes. Cada tramo deja Job, contador, cursor, recursos, resultado de publicación y evidencia de restauración para revisión posterior.

La separación resuelve necesidades de operación y recuperación. La comparación de pares sigue siendo secuencial en un solo worker; el coordinador no aumenta el paralelismo ni mejora por sí mismo la precisión, la recuperación de duplicados o la velocidad del algoritmo.

### Texto breve para justificar la elección

Se eligió una campaña de workers secuenciales supervisados por un coordinador remoto para disponer de unidades de ejecución acotadas, checkpoints verificables y continuidad sin intervención manual. La elección se apoyó en timeouts históricos y en un incidente de almacenamiento que perdió avance temporal no publicado. Se aceptaron el costo del coordinador y la preparación repetida de cada tramo a cambio de mejorar el control operativo y la trazabilidad. El motor y los criterios de deduplicación se mantienen; todavía falta medir la campaña completa para evaluar su duración y costo reales.

## Alternativas consideradas

### Un único worker durante toda la auditoría

Es técnicamente posible diseñar un worker prolongado con checkpoints periódicos, publicación validada, liberación de la entrada, limpieza de temporales, límites de recursos y supervisión de su propio progreso. Un Job largo con checkpoints correctos también puede reanudarse después de fallar. No se descartó por un supuesto límite demostrado de HF que prohíba ejecutar durante 19 días.

| Aspecto | Un único worker prolongado con checkpoints | Coordinador y workers por tramos |
| --- | --- | --- |
| Preparación | Puede amortizar instalación y ciertas transferencias durante una sesión larga. | Repite arranque, restauración y descarga de entrada por tramo. |
| Disco y memoria | Debe administrar explícitamente acumulación, limpieza y publicación durante toda la sesión. | Reutiliza el cierre medido y obtiene un contenedor nuevo por worker. |
| Recuperación del Job | Un checkpoint permite recuperar avance, pero hace falta un mecanismo externo para reenviar el Job si termina. | El coordinador y la programación aportan ese mecanismo y la reconciliación del estado. |
| Confirmación de avance | Puede publicar y validar periódicamente si se implementa ese recorrido. | Exige el resultado y checkpoint de cierre antes de iniciar el siguiente tramo. |
| Complejidad | Menos Jobs; concentra procesamiento y control de su ciclo de vida. | Más metadatos y componentes: programación, coordinador, worker y estado de campaña. |
| Costo | Evita el costo de un coordinador separado y puede reducir preparación repetida. | Agrega el coordinador y las transferencias/preparaciones por tramo. |

Se eligió la campaña porque el recorrido acotado ya tenía mediciones y validación de cierre, y se necesitaba automatizar su continuidad con supervisión externa. La alternativa prolongada queda disponible para una evaluación posterior si se quiere reducir el costo de coordinación y preparación. Exigiría comprobar un ciclo equivalente de recursos, publicación y recuperación; no hay una medición comparativa completa que permita afirmar cuál termina antes o cuesta menos en este corpus.

### Tramos enviados manualmente o un worker programado directamente cada hora

El envío manual exige intervención repetida durante cientos de tramos. La programación horaria directa, tal como se consideró en el ADR-0008, omite disparos cuando la hora de verificación más preparación/publicación excede la cadencia. La campaña inicia el siguiente worker después de confirmar el anterior. Un diseño diferente de programación directa que incorpore esas comprobaciones sigue siendo posible, pero requeriría trasladar la coordinación y la política de errores a ese recorrido.

## Consecuencias

- Se aceptan aproximadamente 414 tramos horarios al ritmo de la muestra medida, con tiempo adicional de instalación, restauración, descarga, publicación y breves esperas del coordinador. La cifra de 19,26 días es una proyección, no un plazo garantizado.
- Las tarifas consultadas el 13 de diciembre fueron USD 0,03/h para `cpu-upgrade` y USD 0,01/h para `cpu-basic`. Sobre 19,26 días, el escenario registrado estima USD 13,87 en workers y USD 4,62 adicionales de coordinador: USD 18,49 de cómputo. La separación agrega ese costo de supervisión; no se presenta como un ahorro demostrado. Almacenamiento, impuestos, exportación y repeticiones quedan aparte. El cargo de USD 0,06 mencionado por el usuario no tenía desglose suficiente para atribuirlo a una tarifa.
- El coordinador y el worker comparten plataforma, bucket y credenciales de acceso. Separarlos no elimina fallas comunes de HF o del almacenamiento. Un error de red o de metadatos puede suspender la campaña y requerir intervención.
- El worker puede perder avance local no publicado si termina abruptamente. La publicación al cierre del tramo y la restauración validada hacen explícito qué avance es recuperable.
- La agrupación/exportación se ejecuta después en un Job separado. La revisión y aplicación de eliminaciones/recortes continúan requiriendo aprobación humana.

## Implementación y validación pendientes

**Comprobado:** código de campaña incluido en el commit `6bb226c`; 103 pruebas locales aprobadas, con casos de recuperación, envíos inciertos, bloqueo de concurrencia, pausa, validación de resultados y exportación pequeña con SQLite real. También existe la evidencia remota previa del recorrido acotado del ADR-0007.

**Arranque observado:** el 14 de diciembre, el usuario informó la creación de `campaign-20261215T022540Z-71f8e0ac`. La consulta de HF confirmó el coordinador `6b20a63f83f78225c4a80eb6` en `RUNNING` desde las 23:30:29 y el primer worker `6b20a652cc12545d656bcfb3` desde las 23:30:53, zona `America/Buenos_Aires`. Los identificadores usan una fecha UTC del 15 de diciembre. Esa observación confirma el envío y arranque; no certifica el cierre del primer tramo ni la duración proyectada de toda la campaña.

**Pendiente:** constatar el primer cierre oficial de la campaña nueva, su continuación y rotación diarias, comportamiento ante fallas reales y consumo sostenido. Medir agrupación/exportación a escala completa y comparar duración/costo de una arquitectura alternativa si se decide evaluarla. La aceptación de esta decisión conserva las incertidumbres mencionadas.

## Referencias

- [ADR-0006: incidente de almacenamiento y avance no publicado](0006-reanudar-auditoria-oficial-con-entrada-en-disco-local.md).
- [ADR-0007: presupuestos y tramo oficial validado](0007-acotar-disco-y-ram-en-la-reanudacion-oficial.md).
- [ADR-0008: acuerdo e implementación de la campaña](0008-preparar-campana-automatica-sin-iniciar-workers.md).
- [Plan e historial de auditorías](../PLAN_HUGGING_FACE_DEDUP.md).
- [Procedimiento operativo](<../Procesamiento/4 - Dedup interna/README.md>).
- [Coordinador y comprobación de resultados](<../Procesamiento/4 - Dedup interna/hf/campaign_controller.py>).
- [Worker, liberación de entrada y publicación](<../Procesamiento/4 - Dedup interna/hf/bounded_resume.py>).
- [Persistencia y validación de checkpoints](<../Procesamiento/4 - Dedup interna/hf/checkpoint_store.py>).
- [Pruebas de campaña](../tests/test_dedup_campaign.py) y [pruebas SQLite/transferencias](../tests/test_dedup_hf.py).
- [Evidencia del tramo oficial anterior](<../Base de datos/4 - Dedup interna/revision-20261213/oficial-result.json>).
- [Programación de la campaña](https://huggingface.co/jobs/scheduled/anna-bianca/6b20a59783f78225c4a80d82), [coordinador inicial](https://huggingface.co/jobs/anna-bianca/6b20a63f83f78225c4a80eb6) y [primer worker](https://huggingface.co/jobs/anna-bianca/6b20a652cc12545d656bcfb3).
