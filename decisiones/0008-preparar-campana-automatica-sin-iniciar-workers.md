# ADR-0008: Preparar la campaña automática sin iniciar workers

- **Estado:** Aceptado
- **Fecha del acuerdo:** 2026-12-13 (`America/Buenos_Aires`)
- **Fecha de registro:** 2026-12-13 (`America/Buenos_Aires`)
- **Reemplaza a:** Ninguno; complementa el ADR-0007
- **Reemplazado por:** No aplica

## Contexto

El último tramo oficial terminó correctamente el 10 de diciembre a las 00:21 de Argentina. Publicó 19.181 pares adicionales, hasta 4.421.181 de 20.290.194, y comprobó la restauración de su checkpoint. El informe midió 10,65 pares por segundo, 31,53 GB de disco controlado y 24,47 GB de RAM. Su proyección de 19,26 días cubre la verificación restante y los costos de preparación/publicación de tramos horarios; no incluye agrupación, exportación, revisión ni aplicación.

El usuario autorizó implementar el plan y reunir los cambios actuales y nuevos en un único commit. Indicó terminar la auditoría aunque exceda los 19 días, sin un límite monetario adicional, con límites por Job y pausa ante errores. Exigió conversar sobre el resultado antes de autorizar cualquier worker en HF.

## Decisión y motivo

Bloquear `-LocalInput` sin `-ResourceBounded` en ambos launchers y la opción equivalente en las CLI Python antiguas. La auditoría oficial `completo-v1` debe usar el recorrido acotado del ADR-0007.

Preparar un coordinador remoto `cpu-basic` que envíe un solo worker `cpu-upgrade` por vez. Cada worker verifica hasta una hora y tiene timeout exterior de 90 minutos. El coordinador consulta cada 60 segundos y rota a las 23 h 45 min, con timeout exterior de 24 horas. Una programación nativa de HF cada cinco minutos, sin concurrencia, permite recuperar el coordinador sin depender de la computadora local. Al rotar, adopta el worker registrado en curso; nunca lo duplica ni lo cancela por la rotación.

Confirmar la intención antes de enviar cada Job. Ante una respuesta incierta, reconciliar por campaña y tramo; ante un error, suspender la programación para revisión. Exigir cierre del monitor, restauración, manifiesto, cursor, procedencia y recursos coherentes antes de seguir. Al terminar los candidatos, ejecutar la exportación en un Job separado y suspender la campaña al validar sus cuatro salidas. La aplicación sigue requiriendo revisión humana.

Fijar el commit y el hash del código subido para toda la campaña. Guardar configuración, control, estado, eventos, Jobs, proyección y estimaciones de cómputo en una carpeta de campaña del bucket. La pausa impide nuevos envíos y deja cerrar el worker activo.

**Esta implementación no autoriza un inicio remoto.** Hasta revisar el resultado con el usuario, solo se permiten pruebas locales, simulaciones, previsualizaciones y consultas de lectura en HF. No crear Jobs, coordinadores ni programaciones, aunque se creen suspendidas. El launcher requiere `-AuthorizeStart`, `-BillingChecked`, un checkpoint esperado y un checkout comprometido y limpio para un inicio posterior. Estas opciones se usarán únicamente después de la conversación de autorización.

Mantener el snapshot inicial protegido y el último checkpoint confirmado. La rotación de intermedios después de restaurar y validar el nuevo es la excepción operativa ya descrita en el plan de HF; no exige archivar cada snapshot horario. Los archivos de datos, versiones completas y checkpoints inicial/final siguen la política general de archivo verificado.

## Alternativas consideradas

- Enviar cientos de tramos manualmente: conserva el flujo probado, pero depende de la disponibilidad del operador.
- Ejecutar un solo Job de 19 días: no aporta la recuperación y el control por tramos ya validados; la estimación no garantiza un plazo.
- Programar directamente un worker cada hora: una hora de verificación más preparación/publicación excede la cadencia y omite disparos. El coordinador encadena los workers después de confirmar su cierre.

## Consecuencias

El coordinador agrega cómputo. Con las tarifas consultadas de USD 0,03/h para el worker y USD 0,01/h para el coordinador, 19,26 días equivalen aproximadamente a USD 18,49 de cómputo combinado. Extrapolar USD 0,06 por los 37,5 minutos del último Job da un escenario de USD 49 incluyendo coordinador; el usuario no conoce el detalle de ese cargo. Ambos son estimaciones, separadas de almacenamiento, impuestos, exportación y repeticiones. No se configura un corte monetario.

La exportación completa aún puede exceder recursos o su timeout de 90 minutos. En ese caso la campaña pausa conservando el checkpoint verificado; no se reintenta indefinidamente ni se da la auditoría por terminada.

## Implementación y validación pendientes

Se implementaron los bloqueos, la administración y la coordinación, con pruebas de Jobs/bucket simulados y recorridos pequeños con SQLite real. Se actualizaron los documentos y se prepara el commit único.

El 13 de diciembre pasaron **103 pruebas** de la suite completa (`python -m unittest discover -s tests -v`), incluidas 21 de campaña/launchers. El recorrido SQLite confirmó tramos sucesivos, liberación de la entrada, restauración, rotación de intermedios conservando el inicial y exportación con recuentos/hashes coherentes. También se verificaron la sintaxis Python y los cambios de espacios con `git diff --check`. La evidencia de la suite está en `Base de datos/4 - Dedup interna/revision-20261213/tests-final.log`.

El preflight nuevo se ejecutó únicamente en lectura y confirmó bucket privado, entrada de 23.835.715.266 bytes, manifiesto y tamaño del checkpoint vigentes, sin Jobs ni programaciones activas para `completo-v1`. No se creó ni inició ningún Job o programación durante esta implementación.

La validación remota del código nuevo y el primer tramo oficial de una hora quedan pendientes de conversación y autorización. Comprobar entonces crédito disponible, permisos, estado real del checkpoint y ausencia de otra ejecución/programación activa. La API usada no proporciona aquí una comprobación del saldo: `-BillingChecked` registra la revisión previa del operador. El preflight no recalcula el hash de los 23,84 GB de entrada; cada worker sí lo comprueba completo.

## Ampliación de la justificación del 2026-12-14 (America/Buenos_Aires)

El usuario solicitó conservar los motivos de la separación entre coordinador y workers frente a un único worker prolongado. El [ADR-0009](0009-separar-coordinacion-y-workers-de-auditoria.md) desarrolla esa comparación, la evidencia previa, los costos aceptados y los resultados pendientes. Complementa el acuerdo original sin sustituir los límites ni los criterios de la campaña.

## Referencias

- [ADR-0007](0007-acotar-disco-y-ram-en-la-reanudacion-oficial.md).
- [Operación del paso 4](<../Procesamiento/4 - Dedup interna/README.md>).
- [Coordinador](<../Procesamiento/4 - Dedup interna/hf/campaign_controller.py>) y [administración](<../Procesamiento/4 - Dedup interna/hf/campaign_cli.py>).
- [Pruebas de campaña](../tests/test_dedup_campaign.py) y [SQLite/transferencias](../tests/test_dedup_hf.py).
- [Informe oficial consultado](<../Base de datos/4 - Dedup interna/revision-20261213/oficial-result.json>) y [manifiesto oficial consultado](<../Base de datos/4 - Dedup interna/revision-20261213/latest-oficial.json>).
- [Job oficial](https://huggingface.co/jobs/anna-bianca/6b1a11e927757469b97142cf).
- [Precios de Jobs](https://huggingface.co/docs/hub/en/jobs-pricing) y [programación sin concurrencia](https://huggingface.co/docs/hub/en/jobs-schedule).
