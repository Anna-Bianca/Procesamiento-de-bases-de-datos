# Procesamiento-de-bases-de-datos

Pipeline del corpus biomédico para DAP. El [paso 4 de deduplicación](<Procesamiento/4 - Dedup interna/README.md>) incluye criterios, auditoría, revisión, aplicación y operación en Hugging Face. El [plan de infraestructura](PLAN_HUGGING_FACE_DEDUP.md) describe versionado, almacenamiento y archivo.

Al 13 de diciembre de 2026, la auditoría completa tiene 4.421.181 de 20.290.194 pares comprobados (21,79 %). La campaña automática se prepara sin iniciar Jobs ni programaciones; el arranque requiere revisión con el usuario. La auditoría genera propuestas y su aplicación requiere aprobación de grupos.

Las decisiones del proyecto y sus motivos se registran en [decisiones/](decisiones/README.md). Las instrucciones para mantener ese registro están en [AGENTS.md](AGENTS.md).
