# Instrucciones para agentes

## Registro obligatorio de decisiones

- Registrar cada decisión acordada sobre este proyecto como un ADR en Markdown dentro de `decisiones/`, en el mismo trabajo en que se toma la decisión y antes de darlo por terminado.
- Esto incluye decisiones sobre arquitectura, herramientas, criterios de procesamiento, datos, infraestructura, operación y formas de trabajo del repositorio.
- Antes de decidir o implementar un cambio, consultar `decisiones/README.md` y los ADR relacionados para respetar los acuerdos vigentes.
- Usar `decisiones/plantilla.md` y el siguiente número disponible con el formato `NNNN-titulo-en-kebab-case.md`. Actualizar también el índice de `decisiones/README.md`.
- Documentar el contexto, la decisión concreta, su motivo, las alternativas consideradas, las consecuencias y las referencias que la sustentan. Distinguir lo comprobado de lo que todavía está pendiente.
- Marcar como **Aceptado** lo que ya esté acordado o autorizado. Si solo se está evaluando una propuesta, usar **Propuesto**; no presentarla como un acuerdo. No pedir una aprobación adicional para documentar una decisión que el usuario ya autorizó.
- Registrar la fecha del acuerdo con la zona horaria del proyecto, `America/Buenos_Aires`. Si se documenta una decisión antigua sin fecha conocida, indicarlo y distinguir la fecha de registro; no inventar fechas ni atribuciones.
- Si una decisión aceptada cambia, crear otro ADR y enlazarlo con el anterior, marcando el anterior como **Reemplazado**. Conservar el historial. Se pueden corregir errores y añadir evidencia o seguimiento sin alterar silenciosamente el acuerdo original.
- Referenciar el código, los informes y los manifiestos por sus rutas. No copiar credenciales ni contenido del corpus en los ADR.

Las instrucciones anteriores son la fuente de referencia para agentes. `agent.md` mantiene un enlace a este archivo para facilitar su consulta con el nombre solicitado por el usuario.
