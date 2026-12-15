# Paso 4: deduplicación interna

Entrada predeterminada: `Base de datos/3 - Eliminar ruido/sin_ruido.jsonl`.
Código: `Procesamiento/4 - Dedup interna/`.
Salida predeterminada: `Base de datos/4 - Dedup interna/`.

Estado consultado el **13 de diciembre de 2026**, zona `America/Buenos_Aires`: 2.393.171 registros indexados, 20.290.194 candidatos y **4.421.181 pares comprobados (21,79 %)**. Quedan 15.869.013. El último tramo oficial terminó correctamente y validó su restauración; no hay acciones aplicadas. La campaña nueva requiere revisión con el usuario antes de crear Jobs o programaciones. [ADR-0008](../../decisiones/0008-preparar-campana-automatica-sin-iniciar-workers.md).

## Criterio para conservar contenido

La unidad es cada **registro JSONL**: CoWeSe contiene bloques; SciELO, documentos; SPACCC y MMedC, archivos. `doi` y `link` suelen identificar la colección, por lo que no se usan como prueba de que dos registros sean el mismo artículo.

1. Se comparan palabras Unicode con mayúsculas/minúsculas unificadas. No se cambia el texto original para encontrar coincidencias.
2. Un hash detecta copias exactas de al menos 20 palabras. MinHash en 5-gramas y anclas de pasajes de 16 palabras generan candidatos. Se verifican con Jaccard y pasajes idénticos de **80 palabras o más**.
3. Entre versiones comparables se prefiere **CoWeSe > SciELO > SPACCC > MMedC**. Una versión sustancialmente más completa gana aunque proceda de una fuente posterior. El umbral de contenido adicional es 80 palabras o el 10 % de la versión corta, lo que sea mayor.
4. Se propone eliminar un registro si coincide exactamente con otro o si casi todo su texto está contenido en una versión conservada. Una variante con cifras, dosis, negaciones o términos clínicos protegidos sin correspondencia no se propone como eliminación completa.
5. Si ambos registros contienen información propia, se conservan ambos. Se propone recortar del registro de menor prioridad únicamente oraciones completas dentro de pasajes idénticos. Una similitud aproximada por sí sola no autoriza un recorte.

El criterio es deliberadamente conservador y **toda acción queda pendiente hasta que se apruebe su grupo**. Los grupos grandes de anclas o MinHash (más de 64 registros por defecto) se omiten como generadores de pares para evitar explosiones combinatorias; el resumen informa cuántos se omitieron. Un componente relacionado de más de 500 registros solo recibe propuestas automáticas si todos son copias exactas; los demás quedan señalados para revisión sin propuesta de borrado. La detección aproximada no garantiza encontrar todas las copias y requiere revisar una muestra de falsos positivos y negativos.

## Cómo se detectan y se miden las coincidencias

### Selección y verificación de pares

La detección compara el campo `texto` de cada registro. Primero selecciona pares candidatos mediante hashes de texto completo, MinHash sobre secuencias de 5 palabras y anclas de pasajes de 16 palabras. Esto evita comparar todos los registros contra todos. **Ser candidato no significa tener una coincidencia confirmada.** El límite de 64 registros por agrupación se aplica a anclas y MinHash; las copias exactas se enlazan con un representante sin ese límite.

Cada par candidato se verifica y recibe la primera clasificación que corresponda, en este orden:

| Clasificación | Condición |
| --- | --- |
| `exacto` | Igualdad del hash del texto completo normalizado, con al menos 20 palabras. Se unifican Unicode, mayúsculas/minúsculas y espacios; se conservan cifras y signos. |
| `contenido` | Ambos registros tienen al menos 80 palabras y la cobertura de pasajes coincidentes alcanza el **95 % de al menos uno** de los dos. |
| `casi_total` | Ambos registros tienen al menos 80 palabras y el índice de **Jaccard es ≥ 0,85**, sin haber clasificado como `contenido`. |
| `parcial` | Comparten al menos un pasaje continuo de **80 palabras o más**, sin cumplir las reglas anteriores. |
| Sin coincidencia | Ninguna regla se cumple; el par se cuenta como comprobado, pero no se guarda en `verified`. |

Para la comparación por palabras se usa normalización Unicode y se unifican mayúsculas/minúsculas; la puntuación separa palabras. Los pasajes coincidentes de esta comparación deben tener las mismas secuencias de palabras normalizadas. El texto original se conserva, y los recortes propuestos requieren además comprobar igualdad de los pasajes conservando sus cifras y signos.

El índice de Jaccard se calcula sobre **conjuntos de secuencias de 5 palabras consecutivas**:

```text
Jaccard = secuencias distintas compartidas / secuencias distintas presentes entre ambos textos
```

Una misma secuencia repetida se cuenta una sola vez en cada conjunto. Un Jaccard de 0,85 no equivale directamente a un 85 % de palabras iguales.

La cobertura se calcula por separado para cada registro:

```text
Cobertura de A = palabras de A cubiertas por pasajes coincidentes de al menos 80 palabras / palabras de A
```

Los solapamientos entre pasajes se cuentan una sola vez. Un texto corto puede tener cobertura del 100 % al estar incluido en uno largo, aunque la cobertura del largo sea mucho menor. Estas medidas clasifican relaciones; la propuesta de eliminar o recortar pasa luego por las reglas de conservación y la aprobación del grupo.

Implementación: [`dedup_core.py`](dedup_core.py), funciones `exact_text_key`, `similarity` y `relation`; [`4_Dedup_interna.py`](4_Dedup_interna.py), funciones `candidate_pairs`, `verify_pairs` y `plan_group`.

### Avance, hallazgos y resultado aplicado

| Medida | Qué cuenta |
| --- | --- |
| Registros indexados | Registros de entrada incorporados al índice; `indexed_count` en los metadatos del checkpoint. |
| Pares candidatos | Pares seleccionados para comparar; tabla `candidates`, campo `candidate_pairs` en el resumen de auditoría. |
| Pares comprobados | Comparaciones terminadas y confirmadas, tengan o no coincidencia; `verified_checked` en los metadatos. |
| Pares con coincidencia | Filas de `verified`, campo `verified_pairs` en el resumen. Incluye coincidencias exactas, contenido, casi totales y parciales. |
| Grupos | Componentes de registros relacionados, generados después de verificar los pares. No implican que todos sus miembros sean copias entre sí. |
| Registros eliminados o recortados | Resultado de aplicar las decisiones aprobadas; campos `removed_records` y `trimmed_records` de `aplicacion_resumen.json`. |

Una vez terminada la generación de candidatos, el avance de la **verificación de pares** se calcula así:

```text
Avance (%) = 100 × pares comprobados / pares candidatos
Pendientes = pares candidatos − pares comprobados
```

Por ejemplo, el diagnóstico revisado el **8 de diciembre de 2026**, zona `America/Buenos_Aires`, contó 20.290.194 candidatos y 4.402.000 pares comprobados: **21,7 % de la verificación**, con 15.888.194 pendientes. Había 924.799 pares con coincidencia y todavía no se habían aplicado acciones. Es un estado de ese checkpoint, no el porcentaje de duplicación del corpus ni el avance de todas las fases. La evidencia y el Job están registrados en el [seguimiento del ADR-0002](../../decisiones/0002-diagnosticar-deduplicacion-desde-copia-con-logs-persistentes.md#seguimiento-del-2026-12-08-americabuenos_aires).

Estos contadores tampoco miden la calidad de la detección. Para medir **precisión** (qué proporción de los hallazgos es correcta) y **recuperación o recall** (qué proporción de los duplicados reales se detecta), hace falta una muestra etiquetada y revisar falsos positivos y falsos negativos, incluyendo pares que el motor no seleccionó. El motor actual no calcula esas métricas frente a una referencia etiquetada; sus contadores y pruebas de código no certifican la calidad del corpus completo.

## Auditoría

Desde la raíz del repositorio:

```powershell
python "Procesamiento\4 - Dedup interna\4_Dedup_interna.py" --mode audit
```

La auditoría emite un latido `[ACTIVO]` cada **15 segundos** durante todas las fases, incluso mientras SQLite está trabajando en un bloque largo. Muestra la fase, el lote confirmado en SQLite, el último checkpoint persistido en el bucket y el tiempo transcurrido. Un latido por sí solo no demuestra que el contador esté avanzando. Para cambiar el intervalo:

```powershell
python "Procesamiento\4 - Dedup interna\4_Dedup_interna.py" --mode audit --heartbeat-seconds 5
```

`--heartbeat-seconds 0` desactiva los latidos. Los mensajes `[FASE]` indican cada cambio de etapa. Si la auditoría ya estaba corriendo antes de actualizar el código, detenerla con `Ctrl+C` y ejecutar el mismo comando con `--resume` para activar el latido; el avance confirmado se conserva.

La auditoría crea `grupos.csv`, `miembros.csv`, `acciones_propuestas.csv`, `auditoria_resumen.json` y `dedup_estado.sqlite3` en la carpeta de salida. `grupos.csv` tiene **una fila por grupo**. `miembros.csv` muestra cada registro y una vista previa; `acciones_propuestas.csv` muestra las eliminaciones y recortes con offsets y texto de muestra. Los grupos relacionados por una cadena de similitud no se eliminan automáticamente: cada eliminación se verifica contra un registro que se conserva.

Para un piloto sobre las primeras 500 líneas, usar una carpeta separada y nueva:

```powershell
python "Procesamiento\4 - Dedup interna\4_Dedup_interna.py" --mode audit `
  --max-records 500 `
  --output-dir "Base de datos\4 - Dedup interna\mi_piloto_500"
```

Si se interrumpe la indexación, generación de pares o verificación, repetir el mismo comando con `--resume`. Conservar el archivo de entrada y los parámetros `--max-records` y `--max-bucket`. La base SQLite confirma el avance por lotes. La auditoría no elimina nada de la entrada.

La indexación inserta registros y huellas en lotes de **1.000 registros** por defecto, con un límite adicional de 50.000 huellas por lote. `--batch-size 2000` reduce la frecuencia de los checkpoints si hay memoria suficiente; este parámetro se puede cambiar al reanudar. La verificación reutiliza cada pasaje ya alineado y compara n-gramas directamente, sin alterar el índice persistido. Una muestra de 500 registros bajó de 35,9 a 9,5 segundos en el mismo equipo; ese resultado no predice linealmente el tiempo del corpus completo.

## Revisión y aplicación

En una **copia** de `grupos.csv`, completar solamente:

- `decision`: `aprobar`, `rechazar` o vacío (pendiente).
- `keeper_override`: número de `record_no` de un miembro del mismo grupo si se quiere corregir el representante. Dejar vacío para usar el propuesto.

Las otras columnas identifican y validan el grupo; no deben editarse ni omitirse filas. Aprobar un grupo aplica todas las acciones que resulten de la selección del representante. Si se cambia `keeper_override`, la propuesta se recalcula desde las coincidencias verificadas. Revisar el grupo completo antes de aprobarlo.

```powershell
python "Procesamiento\4 - Dedup interna\4_Dedup_interna.py" --mode apply `
  --review-csv "Base de datos\4 - Dedup interna\grupos_revisados.csv"
```

La aplicación verifica el SHA-256 de la entrada y la integridad de todos los grupos. Produce `deduplicado.jsonl`, `acciones_aplicadas.csv` y `aplicacion_resumen.json`; añade `Paso 4: Dedup interna` a `procesamiento` de cada registro conservado. `sin_ruido.jsonl` permanece intacto. Para reanudar una aplicación interrumpida, usar `--resume` con **el mismo CSV de revisión, sin modificarlo**. Para una revisión posterior, empezar en otra carpeta de salida con una auditoría nueva.

## Verificación

```powershell
python -m unittest -v tests.test_dedup_interna tests.test_dedup_hf tests.test_dedup_probe tests.test_dedup_campaign
```

El piloto de 500 registros reales produjo 902 pares candidatos, 72 pares verificados y 21 grupos. Es un piloto del prefijo CoWeSe; no representa la tasa de duplicados del corpus completo. El corpus completo tiene aproximadamente 2,39 millones de registros y requiere mucho tiempo y espacio para el índice SQLite. Comprobar el espacio disponible y revisar el resumen antes de aprobar grupos.
## Ejecución en Hugging Face Jobs

La implementación remota reutiliza el mismo motor y las mismas reglas que la ejecución local. La auditoría oficial `completo-v1` exige el recorrido con presupuesto de recursos descrito al final de este documento. El adaptador genérico siguiente se conserva para pilotos y aplicación. `hf/dedup_hf.py` mantiene `dedup_estado.sqlite3` en el disco temporal del Job. Cada 60 minutos, y al terminar, crea y valida una copia SQLite local; luego la sube mediante la API de Storage Buckets. El Job recibe `HF_TOKEN` como secreto con permiso de escritura en el bucket privado. No copia el archivo activo ni su journal al bucket montado.

Desde la raíz del repositorio, comprobar primero el comando sin enviar nada:

```powershell
powershell.exe -ExecutionPolicy Bypass -File ".\Procesamiento\4 - Dedup interna\hf\submit_dedup.ps1" `
  -Namespace "TU_USUARIO" `
  -RunId "piloto-500" `
  -MaxRecords 500 `
  -DryRun
```

Para enviar el piloto, quitar `-DryRun`. El launcher monta el código local como solo lectura, monta el bucket privado `corpus-biomedico-DAP`, usa `cpu-upgrade` y guarda:

- resultados en `Base de datos/4 - Dedup interna/v1.0.0/runs/<run-id>/`;
- el checkpoint activo en `Base de datos/4 - Dedup interna/v1.0.0/checkpoints/<run-id>/snapshots/<id>.sqlite3`;
- un manifiesto versionado en `manifests/<id>.json` y el puntero `latest.json`, con tamaño, SHA-256, fase y contadores;
- estado del Job en `run.json`.

La subida tiene un límite de 30 minutos: si falla, el Job termina y conserva el checkpoint anterior. Al restaurar se comprueban tamaño, SHA-256 y `PRAGMA quick_check`. Si el Job se interrumpe, ejecutar otra vez el mismo comando y `RunId`: `--resume` se incluye automáticamente. No ejecutar dos Jobs simultáneos con el mismo `RunId`.

La auditoría completa reanudada el 6 de octubre de 2026 es `anna-bianca/6ac4d9ca404719ba3765e814`. Restauró un checkpoint validado de 622.920 registros y los logs confirmaron que continuó la indexación. Para consultar su estado desde PowerShell:

```powershell
$hfCli = ".\.venv-hf\Scripts\hf.exe"
& $hfCli jobs inspect "anna-bianca/6ac4d9ca404719ba3765e814" --format json
$env:PYTHONIOENCODING = "utf-8"
& $hfCli jobs logs -f "anna-bianca/6ac4d9ca404719ba3765e814"
```

El checkpoint recuperado se archivó localmente en `Base de datos/4 - Dedup interna/recovery-completo-v1/seleccionado-validado.sqlite3`; su SHA-256 es `b35f8e12cf0740600714b74945c9bdfda007a088c2936ede46f8118026052089`. El plan principal registra la recuperación y los IDs de Jobs. Al finalizar la auditoría, archivar también el checkpoint final antes de retirar su versión remota anterior.

Después de editar y subir al bucket una copia revisada de `grupos.csv`, aplicar las decisiones así:

```powershell
powershell.exe -ExecutionPolicy Bypass -File ".\Procesamiento\4 - Dedup interna\hf\submit_dedup.ps1" `
  -Namespace "TU_USUARIO" `
  -RunId "completo-v1" `
  -Mode apply `
  -ReviewCsv "/bucket/Base de datos/4 - Dedup interna/v1.0.0/runs/completo-v1/grupos_revisados.csv"
```

El checkpoint identifica la entrada por tamaño y una muestra hash, no por su ruta de Windows o Linux. Esto permite mover una copia idéntica y reanudarla; la aplicación final sigue verificando el SHA-256 completo de la entrada.

## Diagnóstico después de perder los logs

Como antecedente histórico, la auditoría `anna-bianca/6ad19a7c5ccb47ba0f7ae8fb` terminó por timeout el 23 de octubre de 2026. Los tramos posteriores y el estado vigente se registran en los ADR-0007 y ADR-0008. Su snapshot del 18 de octubre UTC declara 2.393.171 registros y 4.402.000 pares comprobados. El `run.json` anterior quedó en `running` y no demuestra que haya un Job activo.

`hf/diagnose_resume.py` permite verificar y probar la continuación sobre una copia. Comprueba tamaño, SHA-256, `PRAGMA quick_check`, identidad de entrada, fin de indexación, contadores de SQLite y coherencia entre el último par y los pares pendientes. Después verifica una muestra de los siguientes pares con las mismas funciones del motor, abriendo SQLite en modo de solo lectura. La muestra no se agrega al avance oficial y no genera `deduplicado.jsonl`.

El proceso supervisor `hf/job_monitor.py` limita el tiempo del worker y guarda `probe.log`, `progress.json`, `result.json` y `run.json`. En HF los sube por API cada 60 segundos y al terminar a:

```text
Base de datos/4 - Dedup interna/v1.0.0/runs/completo-v1/diagnosticos/<id>/
```

El bucket se monta como solo lectura; el token escribe únicamente los archivos pequeños de esa carpeta mediante la API. El diagnóstico no publica, reemplaza ni retira checkpoints. No usa la carpeta original de resultados para guardar su propio `run.json`.

Previsualizar y luego enviar la prueba (200 pares; worker de hasta 30 minutos; Job de hasta 45 minutos incluyendo instalación y telemetría):

```powershell
$probe = ".\Procesamiento\4 - Dedup interna\hf\submit_probe.ps1"
powershell.exe -ExecutionPolicy Bypass -File $probe -Namespace "anna-bianca" -RunId "completo-v1" -DryRun
powershell.exe -ExecutionPolicy Bypass -File $probe -Namespace "anna-bianca" -RunId "completo-v1"
```

Cada envío usa un identificador de diagnóstico nuevo. Para consultar y descargar sus artefactos:

```powershell
$hf = ".\.venv-hf\Scripts\hf.exe"
& $hf jobs inspect "anna-bianca/ID_DEL_JOB" --format json
& $hf buckets sync "hf://buckets/anna-bianca/corpus-biomedico-DAP/Base de datos/4 - Dedup interna/v1.0.0/runs/completo-v1/diagnosticos/ID_DEL_DIAGNOSTICO" ".\Base de datos\4 - Dedup interna\resultado-diagnostico"
```

La prueba es válida si el Job y su `run.json` terminan en `COMPLETED`/`completed`, `result.json` informa `status: completed`, `quick_check: ok`, contadores coherentes y la muestra procesada. Si agota el límite, `run.json` indica `timed_out` y `progress.json` identifica la última fase o par. Si se interrumpe la conexión, puede faltar el último intervalo de logs; un fallo al publicar el cierre hace que el proceso termine con error. No relanzar la auditoría larga hasta revisar estos resultados.

También se puede validar la copia local ya descargada, sin enviar un Job:

```powershell
.\.venv-hf\Scripts\python.exe ".\Procesamiento\4 - Dedup interna\hf\diagnose_resume.py" `
  --checkpoint-file ".\Base de datos\4 - Dedup interna\diagnostico-completo-v1\20261018T012607Z-28a3cc03b129.sqlite3" `
  --manifest ".\Base de datos\4 - Dedup interna\diagnostico-completo-v1\latest-remoto.json" `
  --input-file ".\Base de datos\3 - Eliminar ruido\sin_ruido.jsonl" `
  --output-dir ".\Base de datos\4 - Dedup interna\validacion-local-nueva" `
  --sample-pairs 20 --max-seconds 1800
```

## Prueba de reanudación de 3.000 pares

Desde la raíz del repositorio, ejecutar en PowerShell:

```powershell
powershell.exe -ExecutionPolicy Bypass -File ".\Procesamiento\4 - Dedup interna\hf\submit_benchmark.ps1" -Namespace "anna-bianca"
```

Con `-DryRun` se puede previsualizar el comando. El envío imprime la carpeta asignada al diagnóstico y devuelve el ID del Job. Usa `cpu-upgrade` con un máximo de 60 minutos para el Job. El manifiesto y el SHA-256 de origen fijan el snapshot validado de `completo-v1`.

La comparación histórica con disco local está registrada en el [ADR-0005](../../decisiones/0005-comparar-deduplicacion-con-entrada-en-disco-local.md). Ese recorrido fue deshabilitado: `-LocalInput` requiere `-ResourceBounded` en ambos launchers y las CLI Python antiguas rechazan `--local-input-sha256`. Para probar el recorrido vigente, usar `submit_benchmark.ps1 -ResourceBounded`; compara el mismo prefijo con la referencia conservada y mide diez minutos.

El motor confirma hasta tres lotes de 1.000 pares en una copia SQLite. El límite de 20 minutos de verificación se comprueba entre pares y permite guardar un lote parcial. Publica un checkpoint en `diagnosticos/benchmark-3000-<id>/checkpoints/` y luego lo restaura para comprobar el SHA-256, `quick_check`, el último par y el contador. Los informes `result.json`, `progress.json`, `run.json` y `probe.log` quedan en la misma carpeta de diagnóstico.

En `result.json`, un `status: completed` indica que se verificaron 3.000 pares y se comprobó la restauración. `status: partial` indica que se procesaron menos pares y se restauró el avance disponible. `pairs_per_second` mide el ritmo de verificación con escrituras y confirmaciones. `estimated_verification_days_from_source` proyecta el tiempo para los pares pendientes del snapshot de origen a ese ritmo. La proyección puede superar siete días y cubre solo la verificación. Los tiempos de publicar y restaurar se informan por separado. [ADR-0004](../../decisiones/0004-medir-reanudacion-de-deduplicacion-con-3000-pares.md)

## Recorrido anterior con entrada local

El recorrido del ADR-0006 fue reemplazado por el ADR-0007 tras superar el límite de disco del pod. `-LocalInput` sin `-ResourceBounded` se rechaza antes de transferir o enviar código. La auditoría oficial `completo-v1` también rechaza el launcher genérico aunque se omita `-LocalInput`. Las funciones de benchmark históricas permanecen para pruebas de referencia; su antigua CLI de copia local está deshabilitada.

## Auditoría con presupuesto de disco y RAM

En `completo-v1`, usar `-ResourceBounded` para descargar el JSONL directamente por API y liberar su copia local antes de crear el checkpoint de cierre. El Job sigue midiendo el disco asignado en su carpeta de trabajo y la RAM del contenedor con presupuestos de 40 GB y 28 GB. Se restaura el snapshot publicado antes de mover el puntero oficial.

- `submit_benchmark.ps1 -Namespace anna-bianca -ResourceBounded` prueba diez minutos con el snapshot inicial. La carpeta `diagnosticos/benchmark-resource-<id>/` contiene el informe, la comparación con los primeros 3.000 pares y `ready_for_official`.
- `submit_dedup.ps1 -Namespace anna-bianca -RunId completo-v1 -ResourceBounded -ExpectedCheckpointSha256 <sha256> -VerificationSeconds 1800` publica un tramo oficial. Leer el SHA-256 de `latest.json` al enviar cada tramo. Mantener un solo Job oficial activo. Los siguientes tramos admiten `-VerificationSeconds 3600`.
- Cuando `latest.json` esté en fase `verified`, usar el mismo launcher con `-ResourceBounded -Export` y el SHA-256 vigente. La exportación deja las propuestas para revisión.

`result.json` incluye los tiempos por fase, picos observados, avance, proyección y resultado de la restauración. `resources.json` conserva el último muestreo publicado durante el Job, incluso si no alcanza a escribir el informe final. Cada ejecución escribe su evidencia en una carpeta de diagnóstico distinta. [ADR-0007](../../decisiones/0007-acotar-disco-y-ram-en-la-reanudacion-oficial.md)

## Campaña automática preparada

`hf/submit_campaign.ps1` administra la verificación y exportación. Por defecto ejecuta un **preflight de lectura**. `-DryRun` funciona sin conexión y no crea archivos remotos, Jobs ni programaciones. La implementación y el commit no autorizan un arranque: primero se debe conversar sobre el resultado con el usuario.

```powershell
$campaign = ".\Procesamiento\4 - Dedup interna\hf\submit_campaign.ps1"
powershell.exe -ExecutionPolicy Bypass -File $campaign -Namespace anna-bianca -Action start -DryRun
powershell.exe -ExecutionPolicy Bypass -File $campaign -Namespace anna-bianca -Action preflight
```

El preflight comprueba autenticación, privacidad del bucket, tamaños, manifiesto inmutable, puntero oficial, Jobs y programaciones. No descarga el SQLite completo ni recalcula el hash de toda la entrada. El worker restaura el SQLite y comprueba tamaño, SHA-256, `quick_check`, configuración y SHA-256 completo del JSONL antes de verificar pares.

**Inicio posterior a la autorización:** revisar crédito/facturación en HF, crear el commit con checkout limpio y copiar el SHA-256 vigente de `latest.json`. Solo entonces usar `-Action start -AuthorizeStart -BillingChecked -ExpectedCheckpointSha256 <sha256>`. El launcher imprime el identificador de campaña y programación. `-BillingChecked` declara una comprobación manual; no consulta el saldo automáticamente. El estado preparado o el `-DryRun` nunca se interpretan como autorización.

El código se sube a `runs/completo-v1/campanas/<id>/code/`, se monta como solo lectura y se identifica mediante commit y hashes de fuentes. Todos los workers usan ese mismo artefacto. La configuración registra la autorización de esa campaña; el token se transmite como secreto y no se guarda en sus JSON.

La programación nativa `*/5 * * * *`, sin concurrencia, recupera un coordinador `cpu-basic` cuando no hay otro de esa programación activo. Cada sesión consulta cada 60 segundos y rota a las 23 h 45 min, con timeout exterior de 24 horas. El coordinador envía **un worker `cpu-upgrade` por vez**, con una hora de verificación, timeout exterior de 90 minutos y presupuestos de 40 GB de disco/28 GB de RAM. La rotación adopta el worker registrado y no lo cancela.

La elección prioriza recuperación, control de recursos y continuidad sin envíos manuales. El coordinador agrega costo y la comparación de pares sigue en un solo worker activo. Un worker prolongado con checkpoints es técnicamente posible; no se midió una auditoría completa con ambas arquitecturas para demostrar diferencias de velocidad o costo. La justificación, comparación de alternativas y evidencia están en el [ADR-0009](../../decisiones/0009-separar-coordinacion-y-workers-de-auditoria.md), que incluye un texto breve reutilizable para presentar la decisión.

El intento se persiste antes del envío. Si se pierde la respuesta, se reconcilia por etiquetas de campaña/tramo; si no se identifica un único Job, se pausa sin repetir el POST. Un cierre habilita el siguiente tramo solo si coinciden monitor, informe, código, manifiesto, cursor, restauración y recursos. Un cierre por margen de recursos, transferencia fallida, modificación ajena o Job con error suspende la campaña para revisión. La primera hora debe cerrar correctamente para habilitar la continuación.

Cuando el checkpoint esté `verified`, se envía un Job separado de exportación, también con timeout de 90 minutos. Comprueba esquemas y recuentos de los CSV, hashes y tamaños locales de los cuatro artefactos y tamaños remotos. La campaña solo alcanza `completed` después del checkpoint `exported` confirmado. Si la exportación completa excede tiempo o recursos, pausa conservando el checkpoint anterior; su duración a escala completa aún está pendiente de medir. El modo `apply` queda fuera de la campaña.

Las operaciones posteriores usan el identificador impreso al iniciar:

```powershell
powershell.exe -ExecutionPolicy Bypass -File $campaign -Namespace anna-bianca -Action status -CampaignId ID
powershell.exe -ExecutionPolicy Bypass -File $campaign -Namespace anna-bianca -Action pause -CampaignId ID
```

`pause` impide nuevos envíos y deja publicar el tramo activo. Para reanudar tras revisar la causa, usar `-Action resume -CampaignId ID -AuthorizeStart -BillingChecked -ExpectedCheckpointSha256 <sha256-vigente>`. Esperar el cierre del coordinador anterior. Un envío incierto debe reconciliarse con un único Job existente antes de reanudar. No crear otra campaña para saltar una campaña pausada o fallida.

`config.json` fija parámetros y código; `control.json` recibe la pausa; `state.json` conserva cursor, Job en curso, historial y estimaciones; `events/` conserva eventos. Cada worker mantiene logs, recursos y resultado bajo `diagnosticos/<campaña>-chunk-<n>/`. `first_chunk_validated` distingue el primer tramo confirmado. Las estimaciones de consumo incorporan duraciones redondeadas al minuto y se distinguen de la factura.

### Retención y costo

Se conserva el snapshot inicial protegido y el último checkpoint confirmado. Los intermedios se rotan después de descargar y validar el nuevo. Esta es la excepción operativa al archivo manual de datos/versiones: no se archiva cada rotación horaria. Los checkpoints inicial y final se archivan y verifican localmente antes de retirar sus copias remotas.

El último ritmo oficial proyectó 19,26 días de verificación restante, incluyendo preparación/publicación de tramos horarios: aproximadamente 414 workers de una hora. El coordinador puede agregar esperas breves; la campaña sigue hasta completar, con límites por Job y pausa ante errores. No hay corte global de 19 días ni tope monetario adicional.

Tarifas consultadas el 13 de diciembre de 2026: `cpu-upgrade`, USD 0,03/h; `cpu-basic`, USD 0,01/h. La proyección da **USD 13,87 en workers + USD 4,62 en coordinador = USD 18,49**. Como alternativa, extrapolar USD 0,06 por los 37,5 minutos del último Job da USD 44,38 de workers y USD 49 incluyendo coordinador. No se conoce el detalle de ese cargo. Almacenamiento, impuestos, exportación y repeticiones se contabilizan aparte. [Precios de HF](https://huggingface.co/docs/hub/en/jobs-pricing).

[ADR-0008: acuerdos, validaciones y autorización pendiente](../../decisiones/0008-preparar-campana-automatica-sin-iniciar-workers.md).
