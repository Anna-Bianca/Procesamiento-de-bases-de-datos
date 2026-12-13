# ADR-0001: Registrar las decisiones del proyecto en ADR

- **Estado:** Aceptado
- **Fecha del acuerdo:** 2026-12-08
- **Fecha de registro:** 2026-12-08
- **Reemplaza a:** Ninguno
- **Reemplazado por:** No aplica

## Contexto

Las decisiones y sus motivos estaban repartidos entre conversaciones, el plan de Hugging Face y la documentación de cada etapa. Se necesita un lugar estable dentro del repositorio para consultar los acuerdos y dar continuidad al proyecto.

El usuario solicitó crear una carpeta `decisiones`, guardar los ADR como archivos Markdown y dejar una instrucción para que los agentes mantengan ese registro en adelante.

## Decisión y motivo

Registrar cada decisión acordada sobre el proyecto en un archivo ADR dentro de `decisiones/`. Usar números consecutivos, nombres descriptivos, una plantilla común y un índice para poder localizar los acuerdos y sus antecedentes.

Mantener la instrucción operativa en `AGENTS.md`. Crear también `agent.md`, con el nombre solicitado por el usuario, como enlace a esas instrucciones para mantener una única fuente de reglas.

Crear o actualizar el registro en el mismo trabajo en que se toma la decisión. Separar las propuestas de los acuerdos aceptados y registrar explícitamente la implementación o validación pendiente. Una decisión posterior que cambie un acuerdo aceptado tendrá su propio ADR y enlazará el anterior.

## Alternativas consideradas

- Continuar registrando los acuerdos solo en conversaciones y documentos de cada etapa: hace más difícil encontrar los motivos y mantener continuidad entre sesiones.
- Usar un único documento acumulativo: fue considerado al organizar el registro; los archivos separados permiten identificar y enlazar cada decisión con mayor precisión.

## Consecuencias

- Las decisiones quedan versionadas junto con el código y pueden consultarse sin reconstruir conversaciones anteriores.
- Los agentes deben mantener el ADR correspondiente y su entrada en el índice al realizar el trabajo.
- La documentación técnica sigue describiendo el funcionamiento; el ADR conserva el acuerdo y sus motivos, y puede enlazar esa documentación.

## Implementación y validación pendientes

Se crean la carpeta, el índice, la plantilla, las instrucciones y los primeros ADR en este cambio. El registro de decisiones anteriores puede ampliarse cuando se revisen sus antecedentes, sin inventar acuerdos, fechas ni motivos que no estén documentados.

## Referencias

- [Instrucciones para agentes](../AGENTS.md).
- [Acceso mediante agent.md](../agent.md).
- [Índice de decisiones](README.md).
- [Plantilla de ADR](plantilla.md).
