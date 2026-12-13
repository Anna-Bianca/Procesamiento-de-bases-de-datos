# ADR-0002: Diagnosticar la deduplicación desde una copia con logs persistentes

- **Estado:** Aceptado
- **Fecha del acuerdo:** 2026-12-08
- **Fecha de registro:** 2026-12-08
- **Reemplaza a:** Ninguno
- **Reemplazado por:** No aplica

## Contexto

La auditoría completa de deduplicación en Hugging Face terminó por timeout y sus logs históricos dejaron de estar disponibles. El Job de recuperación de un checkpoint había terminado correctamente, pero ese resultado no implicaba que la auditoría completa hubiera finalizado.

El checkpoint disponible declara 2.393.171 registros indexados, 4.402.000 pares comprobados y fase `candidates`. Se descargó una copia de 6.785.101.824 bytes y se verificaron su SHA-256 y el recuento de registros. La comprobación completa de integridad y el recuento de candidatos todavía estaban pendientes al acordar esta decisión.

El usuario aceptó preparar la validación, la persistencia de logs y una prueba controlada antes de volver a ejecutar la auditoría larga.

## Decisión y motivo

Preparar un diagnóstico aislado que use una copia del checkpoint y las funciones de comparación del motor existente. El diagnóstico debe validar tamaño, hash, integridad de SQLite, identidad de entrada y coherencia de los contadores, y luego probar los siguientes pares pendientes.

La configuración inicial procesa una muestra de 200 pares, limita el worker a 30 minutos y configura un timeout de 45 minutos para el Job completo. El checkpoint original permanece sin modificaciones; los pares de la muestra no se agregan al avance oficial.

Guardar logs, progreso, estado e informe en una carpeta nueva de `runs/completo-v1/diagnosticos/<id>/`. Publicar estos archivos pequeños por API cada 60 segundos y al finalizar, para poder inspeccionar la fase o el par alcanzado aunque no estén los logs de la consola de Jobs.

## Alternativas consideradas

- Relanzar otra auditoría de siete días con los mismos parámetros sin un diagnóstico previo: no aporta primero la evidencia necesaria sobre integridad, fase y velocidad de avance.
- Reiniciar toda la indexación: descartaría el avance que podría recuperarse del checkpoint.
- Seguir dependiendo únicamente de los logs de la consola: mantiene la misma dificultad de diagnóstico si esos registros dejan de estar disponibles.

## Consecuencias

- Se preserva el checkpoint y se obtiene evidencia para decidir cómo continuar.
- La validación y la muestra consumen tiempo de lectura y cómputo. Si se ejecutan en HF, utilizan un Job adicional acotado.
- La muestra prueba la continuación desde el estado guardado, pero no completa la auditoría ni demuestra la ausencia de demoras en todos los pares restantes.
- No se recupera la causa exacta del timeout anterior solo por validar el checkpoint.
- Una interrupción puede dejar sin publicar el último intervalo de logs. Un fallo al guardar los artefactos finales debe terminar con error.

## Implementación y validación pendientes

Se prepararon el diagnóstico, el monitor y el launcher, con pruebas del motor y del diagnóstico, incluyendo timeout, persistencia durante la ejecución y preservación del snapshot. También se verificó la previsualización del comando de envío.

La integridad completa del archivo real y el informe del diagnóstico remoto siguen pendientes de concluir y revisar. Este ADR acepta el procedimiento; no certifica una auditoría completa ni autoriza por sí mismo la promoción de una salida como corpus deduplicado final.

## Seguimiento del 2026-12-08 (America/Buenos_Aires)

Esta nota actualiza la evidencia pendiente del apartado anterior, sin modificar el acuerdo original. El usuario informó que envió el diagnóstico como `anna-bianca/6b18b4896c8590431152ffed`. Se consultó el estado real por la API de Jobs y se descargaron sus cuatro artefactos de diagnóstico; no se lanzó otra ejecución ni se reanudó la auditoría.

- El Job terminó en `COMPLETED`, con 124 segundos de ejecución, el 2026-12-08 a las 22:55:31, zona `America/Buenos_Aires`. Tanto el monitor como el worker informaron salida 0; la telemetría registró cero fallos.
- Se confirmó que el diagnóstico usó el snapshot señalado en el contexto: tamaño y SHA-256 coincidentes, `quick_check = ok`, 2.393.171 registros y contadores coherentes. La identidad de entrada se comprobó mediante tamaño y hash de muestras del comienzo y final, según `quick_identity`; este diagnóstico no recalculó el SHA-256 completo de la entrada. `quick_check` tampoco equivale a ejecutar `PRAGMA integrity_check` con todas sus comprobaciones adicionales.
- Se contaron 20.290.194 candidatos en total, 4.402.000 pares ya comprobados y 15.888.194 pendientes. El avance de la verificación es 21,7 %. La tabla `verified` contiene 924.799 coincidencias de pares; ese recuento no representa registros eliminados ni grupos. La tabla `groups` todavía contiene cero filas y el manifiesto declara cero acciones aplicadas.
- Los 200 pares siguientes se procesaron en 61,6669 segundos de medición interna: 3,2432 pares por segundo. Se observaron 23 relaciones parciales y 177 pares sin coincidencia. La muestra no modifica el avance oficial y abarca solo cinco valores distintos de `a`, por lo que no representa aleatoriamente todos los pares pendientes.
- Si se mantuviera exactamente esa velocidad, la verificación restante requeriría aproximadamente 56,7 días, antes de añadir escrituras, checkpoints y fases posteriores. Es una extrapolación condicionada, no un plazo garantizado ni una prueba de la causa de los timeouts históricos. Sigue pendiente medir rendimiento sostenido y localizar su costo dominante antes de acordar recursos o cambios para otra ejecución larga.
- La validación local `validacion-20261209T013638Z` terminó por límite de tiempo a las 23:06:44 del mismo día, con `worker_exit_code = 124` y último progreso en `quick_check`. Ese diagnóstico local quedó incompleto; no informó corrupción. El diagnóstico remoto sí concluyó las comprobaciones mencionadas.

Los artefactos remotos están en `Base de datos/4 - Dedup interna/v1.0.0/runs/completo-v1/diagnosticos/revision-20261209T015242Z-6faccb10/`. Sus copias locales se conservan en `Base de datos/4 - Dedup interna/diagnostico-completo-v1/revision-20261209T015242Z-6faccb10/` como `run.json`, `progress.json`, `result.json` y `probe.log`.

## Referencias

- [Procedimiento de diagnóstico](<../Procesamiento/4 - Dedup interna/README.md#diagnóstico-después-de-perder-los-logs>).
- [Plan y antecedentes de Jobs y checkpoints](../PLAN_HUGGING_FACE_DEDUP.md).
- [Diagnóstico sobre una copia](<../Procesamiento/4 - Dedup interna/hf/diagnose_resume.py>).
- [Monitor de ejecución y logs](<../Procesamiento/4 - Dedup interna/hf/job_monitor.py>).
- [Launcher del diagnóstico](<../Procesamiento/4 - Dedup interna/hf/submit_probe.ps1>).
- [Pruebas del diagnóstico](../tests/test_dedup_probe.py).
- [Job del diagnóstico ejecutado](https://huggingface.co/jobs/anna-bianca/6b18b4896c8590431152ffed).
- [Resultado remoto descargado](<../Base de datos/4 - Dedup interna/diagnostico-completo-v1/revision-20261209T015242Z-6faccb10/result.json>).
- [Estado final del monitor remoto descargado](<../Base de datos/4 - Dedup interna/diagnostico-completo-v1/revision-20261209T015242Z-6faccb10/run.json>).
- [Estado final de la validación local](<../Base de datos/4 - Dedup interna/diagnostico-completo-v1/validacion-20261209T013638Z/run.json>).
- [ADR-0001: registro de decisiones](0001-registrar-decisiones-en-adr.md).
