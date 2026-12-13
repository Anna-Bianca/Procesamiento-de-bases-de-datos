# ADR-0006: Reanudar la auditoría oficial con el JSONL en disco local

- **Estado:** Reemplazado
- **Fecha del acuerdo:** 2026-12-09 (`America/Buenos_Aires`)
- **Fecha de registro:** 2026-12-09 (`America/Buenos_Aires`)
- **Reemplaza a:** Ninguno
- **Reemplazado por:** [ADR-0007](0007-acotar-disco-y-ram-en-la-reanudacion-oficial.md)

## Contexto

La comparación del ADR-0005 verificó el mismo tramo con ambos modos de lectura y generó checkpoints idénticos. La velocidad pasó de 3,61 a 26,58 pares por segundo al usar disco local. El checkpoint oficial validado registraba 4.402.000 pares comprobados y quedaban 15.888.194 candidatos. El usuario aprobó trasladar este modo a la auditoría oficial y comenzar con un tramo acotado.

## Decisión y motivo

Reanudar `completo-v1` en `cpu-upgrade` usando una copia efímera del JSONL con SHA-256 completo verificado y el motor de auditoría existente. Exigir que el checkpoint oficial inicial coincida con el hash validado. Mantener el manifiesto y el snapshot de partida como respaldo al publicar el avance oficial. Antes del envío se comprobará que no haya otro Job de auditoría activo para el mismo `RunId`.

El primer tramo tendrá un límite de una hora para la verificación, con checkpoints cada 30 minutos y un timeout exterior de 90 minutos para cubrir preparación, publicación y restauración. El límite se comprueba entre pares, se confirma el lote alcanzado y se publica el cierre. Se descarga ese último checkpoint para validar el SHA-256, la fase, el contador y el último par. El estado `paused` distingue ese cierre de una auditoría terminada.

Liberar la copia local de cada snapshot después de confirmar su publicación. Comprobar espacio para una copia de la base antes de preparar el JSONL y volver a evaluar el espacio antes de crear cada snapshot. El `run.json` oficial registrará la preparación, el avance publicado, el tiempo y si se restauró el checkpoint final.

## Alternativas consideradas

- Reanudar leyendo desde el bucket. El benchmark indica mayor tiempo de verificación para el mismo tramo.
- Lanzar toda la auditoría de una vez. El tramo acotado permite medir el ritmo real y probar el cierre con el checkpoint oficial antes de comprometer un Job largo.
- Conservar cada copia intermedia en el disco del Job. Hacerlo aumenta el uso de espacio, especialmente mientras se crea el snapshot siguiente.

## Consecuencias

- El avance del primer tramo queda disponible para la auditoría siguiente. Se puede continuar con el mismo `RunId` desde el último checkpoint confirmado.
- En caso de faltar espacio o fallar la transferencia, la ejecución se interrumpe y se conserva el checkpoint remoto ya publicado. Cambiar de hardware o estrategias de almacenamiento requiere evaluar el fallo concreto.
- La agrupación, la exportación y la revisión siguen después de verificar todos los pares. La ejecución de auditoría prepara propuestas para revisión.

## Implementación y validación pendientes

Se habilitan `-LocalInput`, `-ExpectedCheckpointSha256` y `-VerificationSeconds` en el launcher de auditoría. El recorrido acotado se prueba localmente con un bucket simulado y luego se comprueba con el primer tramo oficial.

## Seguimiento del 2026-12-09 (America/Buenos_Aires)

Pasaron las 35 pruebas locales. La previsualización confirmó los parámetros del primer tramo. Antes de enviar el Job se comprobó que no hubiera otro Job oficial activo y que el manifiesto de `completo-v1` siguiera en la fase `candidates`, con 4.402.000 pares comprobados y el SHA-256 validado. Hugging Face aceptó el envío como `anna-bianca/6b18cfec126924c4c8521903`.

Al cerrar el seguimiento a pedido del usuario, el Job estaba en `RUNNING` y en fase de verificación. Copió 23.835.715.266 bytes en 47,02 segundos y verificó el SHA-256 completo de la entrada. En una consulta temprana, los logs mostraron 4.406.000 pares confirmados en SQLite. El último manifiesto oficial consultado aún registraba 4.402.000, antes de la primera publicación periódica. Se detuvo únicamente el monitor local. El Job remoto continúa hasta su límite programado.

Para verificar el cierre, consultar el estado real del Job y el `run.json` oficial de `completo-v1`. Se espera `COMPLETED` en Hugging Face, `status: paused` y `restored_checkpoint_verified: true` en el informe. Comparar el SHA-256 y `verified_checked` de `published_checkpoint` con el `latest.json` del checkpoint oficial. Si el Job terminó con error, revisar el último avance oficial y los logs antes de reanudar. Las copias locales de la última consulta están en `Base de datos/4 - Dedup interna/diagnostico-completo-v1/auditoria-oficial-6b18cfec126924c4c8521903/`.

### Cierre observado el 2026-12-09 (America/Buenos_Aires)

Hugging Face registró `ERROR` a las 01:22:31 tras 32 minutos y 9 segundos de ejecución. La plataforma informó que expulsó el pod por superar su límite de 50 GB de almacenamiento efímero. El último latido estaba en `creando snapshot local`, antes del mensaje de subida. El control de espacio libre del sistema de archivos permitió iniciar la copia y no anticipó el límite total del pod. Los logs no desglosan cuánto ocupaba cada componente.

El último latido mostró 4.444.000 pares en curso y 4.443.000 confirmados en el SQLite temporal. Los 41.000 pares adicionales confirmados en SQLite no quedaron publicados. `run.json` conserva `running` y un historial de checkpoints vacío porque se interrumpió el proceso. `latest.json` y el inventario de snapshots y manifiestos confirman que el bucket solo conserva el punto de partida validado: 4.402.000 pares y el mismo SHA-256. No se publicó el cierre ni se hizo una nueva ejecución durante este diagnóstico.

Queda como propuesta probar la descarga directa del JSONL por la API del bucket, medir el uso de disco en cada fase y completar una publicación y restauración cortas en una ruta de diagnóstico antes de volver a comprometer el tramo oficial. Falta verificar si esa vía deja margen suficiente con 50 GB. Un Job con más almacenamiento efímero es una alternativa.

## Referencias

- [ADR-0005 y comparación de rendimiento](0005-comparar-deduplicacion-con-entrada-en-disco-local.md).
- [Launcher de auditoría](<../Procesamiento/4 - Dedup interna/hf/submit_dedup.ps1>).
- [Adaptador de auditoría](<../Procesamiento/4 - Dedup interna/hf/dedup_hf.py>).
- [Motor y checkpoints](<../Procesamiento/4 - Dedup interna/4_Dedup_interna.py>).
- [Primer tramo oficial con el JSONL en disco local](https://huggingface.co/jobs/anna-bianca/6b18cfec126924c4c8521903).
- [Estado final del Job](<../Base de datos/4 - Dedup interna/diagnostico-completo-v1/auditoria-oficial-6b18cfec126924c4c8521903/job-final.json>).
- [Últimas líneas del Job](<../Base de datos/4 - Dedup interna/diagnostico-completo-v1/auditoria-oficial-6b18cfec126924c4c8521903/job-tail.log>).
- [Inventario oficial de checkpoints](<../Base de datos/4 - Dedup interna/diagnostico-completo-v1/auditoria-oficial-6b18cfec126924c4c8521903/checkpoint-inventory.json>).
