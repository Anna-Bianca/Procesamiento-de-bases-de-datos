# ADR-0004: Medir la reanudación de deduplicación con 3.000 pares

- **Estado:** Aceptado
- **Fecha del acuerdo:** 2026-12-08 (`America/Buenos_Aires`)
- **Fecha de registro:** 2026-12-08 (`America/Buenos_Aires`)
- **Reemplaza a:** Ninguno
- **Reemplazado por:** No aplica

## Contexto

El diagnóstico remoto del ADR-0002 confirmó que el checkpoint se puede leer y que los 200 pares siguientes se pueden comparar. Las comparaciones tomaron 61,7 segundos y el Job completo tomó 124 segundos. La muestra abarcó cinco registros distintos del lado izquierdo y se ejecutó en solo lectura. Quedan 15.888.194 pares pendientes en ese checkpoint.

El usuario aprobó medir una reanudación con 3.000 pares para estimar el tiempo restante. También confirmó que una duración superior a siete días es aceptable si la medición la sustenta.

## Decisión y motivo

Ejecutar en `cpu-upgrade` la verificación de hasta 3.000 pares consecutivos, en tres lotes de 1.000, desde una copia del snapshot validado `20261018T012607Z-28a3cc03b129`. Usar el motor de auditoría y confirmar los resultados de cada lote en SQLite. Medir lectura y tokenización, comparación, escrituras y confirmación en SQLite, y medir por separado la publicación y restauración del checkpoint de prueba.

Al llegar a 3.000 pares o al límite de 20 minutos de verificación, guardar el avance confirmado. El límite se comprueba entre pares y permite confirmar un lote parcial. Publicar un checkpoint de prueba separado del oficial y volver a descargarlo para validar hash, integridad rápida, contador y último par. El launcher fija un máximo de 60 minutos para todo el Job, incluidas las transferencias. El usuario iniciará el Job mediante el comando documentado.

Usar la velocidad observada para estimar el tiempo de verificación desde el checkpoint de origen. Esa proyección puede superar siete días y su alcance se limita a la verificación. Los tiempos de restauración, publicación, agrupación y exportación se tratan por separado. Una muestra consecutiva permite estimar el rendimiento del tramo medido. La variabilidad entre lotes orienta la lectura de ese resultado y una prueba parcial debe identificarse como tal.

## Alternativas consideradas

- Repetir la muestra de 200 pares en solo lectura. Valida acceso y comparación, pero deja fuera las escrituras, la confirmación y la recuperación del progreso.
- Reanudar la auditoría larga directamente. Generaría avance oficial, con menos control para aislar los tiempos y comprobar el cierre al llegar al límite de prueba.
- Cambiar primero de hardware o copiar toda la entrada al disco del Job. Se considerará según qué parte de la ejecución concentre el tiempo medido.

## Consecuencias

- Los informes permiten proyectar la duración de la verificación y comprobar si se recupera el avance confirmado.
- La prueba consume cómputo y publica un snapshot adicional en su carpeta de diagnóstico. El checkpoint oficial sigue siendo el punto de partida para una reanudación posterior.
- El grado de representatividad del tramo queda pendiente de observar la variación del resto de candidatos.

## Implementación y validación pendientes

Se prepararon el launcher, la medición por lote y la comprobación posterior a la restauración. Se verifican localmente los límites, la persistencia y el aislamiento con un bucket simulado. La medición con el corpus real y la estimación resultante quedan pendientes del Job.

## Seguimiento del 2026-12-09 (America/Buenos_Aires)

Se revisó el Job `anna-bianca/6b18bdd36c85904311530b8a` y se descargaron sus informes. Hugging Face registró `COMPLETED` el 8 de diciembre a las 23:49:22, hora argentina, tras 986 segundos de ejecución. El monitor registró cero fallos de telemetría y el resultado confirmó los 3.000 pares previstos y la restauración del checkpoint publicado.

- La verificación tomó **831,16 segundos**, con **3,609 pares por segundo**. Los tres lotes de 1.000 pares tardaron 273,32, 284,59 y 273,16 segundos.
- Obtener y preparar los registros tomó **738,67 segundos (88,9 %)**. Esa medida incluye la búsqueda en SQLite, la lectura del archivo, la validación y la tokenización. La comparación tomó 92,21 segundos (11,1 %) y las escrituras y confirmaciones en SQLite, 0,16 segundos. La medición identifica el costo de esa etapa en conjunto.
- Restaurar el snapshot de origen tomó 36,90 segundos. Publicar el checkpoint de prueba y volver a restaurarlo tomó 61,22 y 37,08 segundos, respectivamente. Se confirmó el hash, el contador **4.405.000** y el último par `[1990416, 2010567]` de esa copia.
- El manifiesto oficial consultado sigue apuntando a **4.402.000** pares comprobados. Desde allí quedan **15.888.194** candidatos. A la velocidad medida, su verificación demandaría **50,95 días**. La proyección corresponde a un tramo consecutivo y excluye los checkpoints periódicos y las fases posteriores.

Los artefactos remotos están en `Base de datos/4 - Dedup interna/v1.0.0/runs/completo-v1/diagnosticos/benchmark-3000-20261209T023222Z-63075571/`. Las copias locales, incluida la consulta del manifiesto oficial, están en `Base de datos/4 - Dedup interna/diagnostico-completo-v1/benchmark-3000-20261209T023222Z-63075571/`.

Queda como propuesta comparar los mismos 3.000 pares con el JSONL en el disco local de un Job equivalente. La comparación mediría por separado el tiempo de copiar el archivo y el de verificar los pares, y permitiría estimar el costo de preparar la entrada al iniciar cada Job.

## Referencias

- [ADR-0002 y resultados del diagnóstico anterior](0002-diagnosticar-deduplicacion-desde-copia-con-logs-persistentes.md).
- [Instrucciones para enviar la prueba](<../Procesamiento/4 - Dedup interna/README.md#prueba-de-reanudación-de-3000-pares>).
- [Launcher de la prueba](<../Procesamiento/4 - Dedup interna/hf/submit_benchmark.ps1>).
- [Medición y restauración del checkpoint de prueba](<../Procesamiento/4 - Dedup interna/hf/benchmark_resume.py>).
- [Pruebas de publicación y recuperación](../tests/test_dedup_hf.py).
- [Job del benchmark de 3.000 pares](https://huggingface.co/jobs/anna-bianca/6b18bdd36c85904311530b8a).
- [Resultado del benchmark descargado](<../Base de datos/4 - Dedup interna/diagnostico-completo-v1/benchmark-3000-20261209T023222Z-63075571/result.json>).
- [Manifiesto oficial consultado](<../Base de datos/4 - Dedup interna/diagnostico-completo-v1/benchmark-3000-20261209T023222Z-63075571/latest-oficial-consultado.json>).
