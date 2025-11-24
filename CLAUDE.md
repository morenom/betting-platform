\# Proyecto: Sistema de Apuestas Deportivas Simplificado - Ejemplo Didáctico



\## Objetivo

Crear un proyecto Spring Boot con Kotlin que demuestre los principales retos técnicos de una plataforma de apuestas deportivas, simplificado con fines educativos. El proyecto debe estar extremadamente bien documentado y servir como referencia para aprender a resolver estos desafíos.



\## Stack Tecnológico

\- \*\*Framework\*\*: Spring Boot 3.x con Kotlin

\- \*\*Base de datos\*\*: PostgreSQL (con H2 para tests)

\- \*\*Cache\*\*: Redis

\- \*\*Message Queue\*\*: Kafka

\- \*\*API\*\*: REST con Spring WebFlux (programación reactiva)

\- \*\*Testing\*\*: JUnit 5, MockK, Testcontainers

\- \*\*Documentación\*\*: OpenAPI/Swagger

\- \*\*Build\*\*: Gradle con Kotlin DSL



\## Funcionalidades a Implementar



\### 1. Sistema de Cuotas en Tiempo Real (Odds Engine)

\*\*Problema\*\*: Actualizar cuotas dinámicamente basándose en eventos

\*\*Implementación simplificada\*\*:

\- Endpoint para crear partidos con cuotas iniciales

\- Servicio que simula cambios de cuotas cada X segundos

\- WebSocket o Server-Sent Events para notificar cambios a clientes

\- Cache con Redis para consultas rápidas

\- \*\*Documentar\*\*: Por qué usamos cache, estrategia de invalidación, patrón Cache-Aside



\### 2. Sistema de Apuestas con Transacciones ACID

\*\*Problema\*\*: Garantizar consistencia en apuestas concurrentes

\*\*Implementación simplificada\*\*:

\- Endpoint POST /api/bets para realizar apuestas

\- Control de saldo de usuario

\- Bloqueo optimista o pesimista a nivel de base de datos

\- Transacciones con `@Transactional`

\- Manejo de race conditions cuando múltiples usuarios apuestan simultáneamente

\- \*\*Documentar\*\*: Diferencia entre bloqueo optimista/pesimista, cuándo usar cada uno, ejemplo de race condition



\### 3. Sistema de Colas para Procesamiento Asíncrono con Kafka

\*\*Problema\*\*: Procesar apuestas sin bloquear la respuesta HTTP

\*\*Implementación simplificada\*\*:

\- Endpoint que acepta la apuesta y devuelve respuesta inmediata

\- Producer que envía la apuesta a un topic de Kafka

\- Consumer que procesa la apuesta (validaciones, cálculos, persistencia)

\- Estado de la apuesta: PENDING → ACCEPTED/REJECTED

\- Endpoint para consultar estado de apuesta

\- \*\*Documentar\*\*: Por qué usar Kafka, beneficios vs message queues tradicionales, patrón productor-consumidor, idempotencia, particionado de topics



\### 4. Rate Limiting y Circuit Breaker

\*\*Problema\*\*: Proteger el sistema de sobrecarga

\*\*Implementación simplificada\*\*:

\- Rate limiting con Bucket4j o similar (máximo X requests por minuto por usuario)

\- Circuit breaker con Resilience4j para llamadas a API externa (simulada)

\- Endpoint que simula un servicio externo (proveedor de odds)

\- \*\*Documentar\*\*: Estados del circuit breaker, configuración de umbrales, estrategias de fallback



\### 5. API REST con Versionado

\*\*Problema\*\*: Evolución de APIs sin romper clientes existentes

\*\*Implementación simplificada\*\*:

\- Dos versiones del endpoint de apuestas: /api/v1/bets y /api/v2/bets

\- V1: estructura simple

\- V2: estructura con más campos

\- \*\*Documentar\*\*: Estrategias de versionado (URI, header, query param), cuándo usar cada una



\### 6. Manejo de Concurrencia y Estados

\*\*Problema\*\*: Múltiples usuarios modificando el mismo recurso

\*\*Implementación simplificada\*\*:

\- Sistema de saldo de usuario con control de concurrencia

\- Implementar con optimistic locking (@Version en JPA)

\- Tests que demuestren race conditions y cómo se previenen

\- \*\*Documentar\*\*: Problema del "lost update", soluciones, ejemplo con y sin control



\### 7. Monitoreo y Observabilidad

\*\*Problema\*\*: Visibilidad del sistema en producción

\*\*Implementación simplificada\*\*:

\- Actuator endpoints

\- Métricas custom con Micrometer

\- Logs estructurados con correlationId

\- Health checks personalizados

\- \*\*Documentar\*\*: Qué métricas son importantes, golden signals (latencia, tráfico, errores, saturación)



\## Estructura del Proyecto

```

betting-platform/

├── src/

│   ├── main/

│   │   ├── kotlin/

│   │   │   └── com/example/bettingplatform/

│   │   │       ├── config/          # Configuraciones (Redis, Kafka, etc.)

│   │   │       ├── controller/      # REST endpoints con documentación Swagger

│   │   │       ├── service/         # Lógica de negocio

│   │   │       ├── repository/      # Acceso a datos

│   │   │       ├── model/           # Entities y DTOs

│   │   │       ├── kafka/           # Producers y Consumers de Kafka

│   │   │       ├── cache/           # Estrategias de cache

│   │   │       └── exception/       # Manejo de errores

│   │   └── resources/

│   │       ├── application.yml      # Configuración

│   │       └── db/migration/        # Scripts Flyway

│   └── test/

│       └── kotlin/                  # Tests unitarios e integración

├── docs/

│   ├── 01-odds-engine.md           # Documentación detallada de cada reto

│   ├── 02-transactions.md

│   ├── 03-kafka-queues.md

│   ├── 04-resilience.md

│   ├── 05-versioning.md

│   ├── 06-concurrency.md

│   ├── 07-observability.md

│   └── architecture-decisions.md   # ADRs (Architecture Decision Records)

├── docker-compose.yml              # PostgreSQL, Redis, Kafka, Zookeeper

└── README.md                       # Setup y guía de uso

```



\## Requisitos Específicos de Documentación



Cada archivo de código debe incluir:

1\. \*\*Comentarios KDoc\*\* explicando el propósito de clases y funciones importantes

2\. \*\*Comentarios inline\*\* explicando decisiones técnicas no obvias

3\. \*\*README.md detallado\*\* con:

&nbsp;  - Cómo ejecutar el proyecto

&nbsp;  - Cómo ejecutar los tests

&nbsp;  - Endpoints disponibles con ejemplos de uso (curl)

&nbsp;  - Explicación de cada componente

4\. \*\*Archivos en /docs/\*\* con explicaciones profundas de cada reto:

&nbsp;  - ¿Qué problema resuelve?

&nbsp;  - ¿Por qué es importante en betting platforms?

&nbsp;  - ¿Cómo lo resolvemos? (con diagramas si es necesario)

&nbsp;  - ¿Qué alternativas existen?

&nbsp;  - ¿Cuándo usar cada solución?

&nbsp;  - Ejemplos de código clave

&nbsp;  - Tests que demuestren el comportamiento



\## Modelo de Datos Simplificado

```kotlin

// Usuario con saldo

data class User(

&nbsp;   val id: Long,

&nbsp;   val username: String,

&nbsp;   var balance: BigDecimal,

&nbsp;   @Version var version: Long = 0  // Para optimistic locking

)



// Partido deportivo

data class Match(

&nbsp;   val id: Long,

&nbsp;   val homeTeam: String,

&nbsp;   val awayTeam: String,

&nbsp;   val startTime: LocalDateTime,

&nbsp;   val status: MatchStatus  // SCHEDULED, LIVE, FINISHED

)



// Cuota (Odd)

data class Odd(

&nbsp;   val id: Long,

&nbsp;   val matchId: Long,

&nbsp;   val market: String,  // "HOME\_WIN", "DRAW", "AWAY\_WIN"

&nbsp;   var value: BigDecimal,  // ej: 2.50

&nbsp;   val lastUpdated: Instant

)



// Apuesta

data class Bet(

&nbsp;   val id: Long,

&nbsp;   val userId: Long,

&nbsp;   val oddId: Long,

&nbsp;   val amount: BigDecimal,

&nbsp;   val potentialWin: BigDecimal,

&nbsp;   val status: BetStatus,  // PENDING, ACCEPTED, REJECTED, WON, LOST

&nbsp;   val placedAt: Instant

)

```



\## Ejemplos de Endpoints a Crear

```kotlin

// Consultar cuotas (con cache)

GET /api/v1/matches/{matchId}/odds



// Realizar apuesta (asíncrono con Kafka)

POST /api/v1/bets

Body: { "userId": 1, "oddId": 5, "amount": 10.00 }



// Consultar estado de apuesta

GET /api/v1/bets/{betId}/status



// SSE para recibir actualizaciones de cuotas

GET /api/v1/matches/{matchId}/odds/stream



// Simular cambio de cuotas (para testing)

POST /api/admin/odds/{oddId}/update

```



\## Tests a Incluir



1\. \*\*Test de concurrencia\*\*: Múltiples threads intentando apostar simultáneamente

2\. \*\*Test de race condition\*\*: Dos usuarios apostando con el último saldo disponible

3\. \*\*Test de circuit breaker\*\*: Servicio externo caído

4\. \*\*Test de rate limiting\*\*: Superar el límite de requests

5\. \*\*Test de idempotencia\*\*: Enviar la misma apuesta múltiples veces

6\. \*\*Test de transacciones\*\*: Rollback cuando falla validación

7\. \*\*Tests de integración\*\* con Testcontainers (incluyendo Kafka embebido)

8\. \*\*Test de Kafka\*\*: Producer/Consumer funcionando correctamente



\## Configuración de Kafka



El proyecto debe incluir:

\- \*\*Topics de Kafka\*\*:

&nbsp; - `bets.placed` - Apuestas enviadas para procesamiento

&nbsp; - `bets.processed` - Resultado del procesamiento de apuestas

&nbsp; - `odds.updated` - Cambios en las cuotas

\- \*\*Consumer Groups\*\* configurados correctamente

\- \*\*Particionado\*\* por userId para mantener orden

\- \*\*Serialización/Deserialización\*\* con JSON

\- \*\*Error handling\*\* y Dead Letter Queue (DLQ)



\## Criterios de Éxito



El proyecto será exitoso si:

✅ Cada reto está implementado de forma simple pero correcta

✅ La documentación explica claramente el "por qué" de cada decisión

✅ Los tests demuestran los problemas y sus soluciones

✅ Un desarrollador junior puede entender los conceptos leyendo el código y docs

✅ Se puede ejecutar localmente con `docker-compose up` y `./gradlew bootRun`

✅ Incluye ejemplos de uso con curl o Postman collection

✅ Kafka funciona correctamente con producers y consumers



\## Notas Adicionales



\- \*\*Priorizar claridad sobre performance extrema\*\*: El objetivo es educativo

\- \*\*Incluir diagramas\*\* cuando ayuden (sequence diagrams, architecture diagrams, Kafka topic flow)

\- \*\*Commits descriptivos\*\*: Cada commit debe explicar qué reto resuelve

\- \*\*Branch por reto\*\*: Considerar tener branches separadas para cada feature

\- \*\*No over-engineer\*\*: Mantener las soluciones lo más simples posible

\- \*\*Incluir casos de error\*\*: Mostrar qué pasa cuando las cosas fallan

\- \*\*Kafka UI\*\*: Considerar incluir kafka-ui en docker-compose para facilitar debugging



\## Entregables Esperados



1\. Proyecto Spring Boot funcional

2\. Docker Compose con PostgreSQL, Redis, Kafka y Zookeeper

3\. README.md completo con guía de inicio rápido

4\. Documentación técnica en /docs/ 

5\. Suite de tests completa

6\. Postman/Insomnia collection con ejemplos

7\. Opcional: Diagrama de arquitectura con flujo de Kafka



---



Por favor, crea este proyecto siguiendo estas especificaciones, enfocándose en que sea un recurso de aprendizaje excepcional. Comienza por la estructura base y luego implementa los retos uno por uno, asegurándote de documentar cada decisión técnica. Presta especial atención a la integración con Kafka y documenta claramente cómo funciona el flujo de mensajes.

