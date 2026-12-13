# ADR-0005: Comparar la verificación con el JSONL en disco local del Job

- **Estado:** Aceptado
- **Fecha del acuerdo:** 2026-12-09 (`America/Buenos_Aires`)
- **Fecha de registro:** 2026-12-09 (`America/Buenos_Aires`)
- **Reemplaza a:** Ninguno. Complementa el ADR-0004.
- **Reemplazado por:** No aplica

## Contexto

La prueba del ADR-0004 procesó 3.000 pares a 3,61 pares por segundo. Obtener y preparar los registros representó el 88,9 % de la verificación. Esa medida incluye la lectura del bucket, las consultas a SQLite y la tokenización. La proyección de 50,95 días para la verificación restante motivó comprobar si el acceso al JSONL desde disco local mejora el rendimiento.

## Decisión y motivo

Ejecutar la variante con disco local usando el mismo snapshot, los mismos 3.000 pares, lotes de 1.000, `cpu-upgrade` y el mismo motor. Copiar el JSONL a almacenamiento efímero, comprobar que coincidan su tamaño y SHA-256 completo y cronometrar la copia por separado. Confirmar también la publicación y la restauración del checkpoint de prueba en su propia carpeta de diagnóstico.

Comparar el tiempo por lote y el total de verificación con la ejecución desde el bucket. Preservar el manifiesto oficial. Usar el resultado para orientar una decisión posterior sobre cómo ejecutar la auditoría completa.

## Alternativas consideradas

- Aumentar CPU o paralelizar de inmediato. La medición disponible aún agrupa lectura y tokenización, por lo que conviene aislar primero la ubicación del archivo.
- Ejecutar directamente la auditoría con la entrada en disco local. La prueba acotada permite comprobar primero el rendimiento, la transferencia y el espacio necesario.

## Consecuencias

- Copiar la entrada agrega trabajo al comienzo de cada Job y consume almacenamiento efímero. Se mide ese costo para poder compararlo con el ahorro durante la verificación.
- El tiempo estimado a partir de estos pares sigue siendo una proyección del rendimiento en un tramo consecutivo.
- El benchmark publica una copia de avance de prueba en una ruta separada. La auditoría oficial conserva su checkpoint como punto de partida.

## Implementación y validación pendientes

El launcher ofrece `-LocalInput`. El worker registra la duración de la copia y su SHA-256, el tiempo por lote y el ciclo de publicación y restauración. La prueba remota y la comparación con el resultado del ADR-0004 se registrarán en el seguimiento.

## Seguimiento del 2026-12-09 (America/Buenos_Aires)

El Job `anna-bianca/6b18ca11126924c4c8521170` terminó en `COMPLETED` a las 00:30:17, hora argentina, tras 299,2 segundos de ejecución. El informe confirma la copia y validación por SHA-256 de los 23.835.715.266 bytes del JSONL en 39,04 segundos. Pasaron también las 34 pruebas locales de deduplicación y el `-DryRun` del launcher.

| Medición sobre los mismos 3.000 pares | Lectura desde el bucket | Copia en disco local |
| --- | ---: | ---: |
| Preparar la copia de entrada | No aplica | 39,04 s |
| Obtener y preparar registros durante la verificación | 738,67 s | 40,95 s |
| Verificar y confirmar los pares en SQLite | 831,16 s | 112,88 s |
| Pares por segundo | 3,61 | 26,58 |
| Proyección de la verificación restante desde el checkpoint oficial | 50,95 días | 6,92 días |

La verificación fue 7,36 veces más rápida. Los tres lotes terminaron en los mismos pares que en la prueba anterior. Ambos checkpoints de prueba tienen el mismo SHA-256, el mismo contador de 4.405.000 pares y el mismo último par `[1990416, 2010567]`. La variante local confirmó la restauración de su checkpoint y el manifiesto oficial consultado sigue en 4.402.000 pares comprobados.

La proyección de 6,92 días cubre los 15.888.194 pares pendientes de ese snapshot al ritmo del tramo medido. La duración de la auditoría completa depende también de la variación entre tramos, la copia al iniciar cada Job, los checkpoints, la agrupación y la exportación. Queda como propuesta llevar la copia local al launcher de la auditoría y medir el ritmo en la ejecución real. El benchmark ejecutado conserva su alcance de prueba.

Los artefactos remotos están en `Base de datos/4 - Dedup interna/v1.0.0/runs/completo-v1/diagnosticos/benchmark-3000-local-20261209T032442Z-9f6d16db/`. Sus copias locales están en `Base de datos/4 - Dedup interna/diagnostico-completo-v1/benchmark-3000-local-20261209T032442Z-9f6d16db/`.

## Referencias

- [ADR-0004 y medición desde el bucket](0004-medir-reanudacion-de-deduplicacion-con-3000-pares.md).
- [Launcher de la prueba](<../Procesamiento/4 - Dedup interna/hf/submit_benchmark.ps1>).
- [Worker de la prueba](<../Procesamiento/4 - Dedup interna/hf/benchmark_resume.py>).
- [Job de la variante con disco local](https://huggingface.co/jobs/anna-bianca/6b18ca11126924c4c8521170).
- [Resultado del benchmark con disco local](<../Base de datos/4 - Dedup interna/diagnostico-completo-v1/benchmark-3000-local-20261209T032442Z-9f6d16db/result.json>).
