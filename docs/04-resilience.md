# 4. Resilience: Rate Limiting y Circuit Breaker

## Índice
1. [Introducción](#introducción)
2. [Rate Limiting](#rate-limiting)
3. [Circuit Breaker](#circuit-breaker)
4. [Implementación](#implementación)
5. [Testing](#testing)
6. [Monitoreo](#monitoreo)
7. [Mejores Prácticas](#mejores-prácticas)

---

## Introducción

En sistemas distribuidos y APIs públicas, es crítico proteger la infraestructura de:
- **Sobrecarga**: Demasiadas peticiones pueden colapsar el sistema
- **Fallos en cascada**: Un servicio caído puede afectar a toda la plataforma
- **Abuso de API**: Usuarios maliciosos pueden intentar DoS
- **Costos**: Llamadas excesivas a servicios externos aumentan costos

Este documento explica dos patrones de resiliencia implementados en la plataforma de apuestas:
- **Rate Limiting**: Limita el número de peticiones por unidad de tiempo
- **Circuit Breaker**: Previene llamadas a servicios que están fallando

---

## Rate Limiting

### ¿Qué problema resuelve?

Sin rate limiting, un solo usuario podría:
- Hacer miles de peticiones por segundo
- Consumir todos los recursos del servidor
- Causar denegación de servicio para otros usuarios
- Generar costos excesivos

### ¿Cómo funciona?

Rate Limiting controla cuántas peticiones puede hacer un usuario en un periodo de tiempo:

```
Usuario A: [Request 1] [Request 2] [Request 3] ... [Request 10] ✅
           [Request 11] ❌ HTTP 429 - Rate Limit Exceeded

Tiempo: ●━━━━━━━━━━━━━━━━━━━━━━━━━━● 60 segundos
        ↑                           ↑
        Límite: 10 requests         Se resetea
```

### Configuración

En `application.yml`:

```yaml
resilience4j:
  ratelimiter:
    instances:
      bettingApi:
        limit-for-period: 10          # Máximo 10 requests
        limit-refresh-period: 60s     # Por 60 segundos
        timeout-duration: 0           # Fail inmediato si excede
```

**Parámetros**:
- `limit-for-period`: Número máximo de llamadas permitidas
- `limit-refresh-period`: Ventana de tiempo para el límite
- `timeout-duration`: Cuánto esperar si límite alcanzado (0 = fallar inmediatamente)

### Implementación en Controladores

```kotlin
@RestController
@RequestMapping("/api/v1/bets")
class BetControllerV1(
    private val bettingService: BettingService
) {
    @PostMapping
    @RateLimiter(name = "bettingApi", fallbackMethod = "placeBetFallback")
    fun placeBet(@Valid @RequestBody request: PlaceBetRequest): ResponseEntity<PlaceBetResponse> {
        val bet = bettingService.placeBetAsync(request)
        // ... respuesta normal
    }

    // Método fallback cuando se excede el límite
    private fun placeBetFallback(
        request: PlaceBetRequest,
        exception: Throwable
    ): ResponseEntity<PlaceBetResponse> {
        return ResponseEntity
            .status(429) // HTTP 429 Too Many Requests
            .body(PlaceBetResponse(
                betId = 0,
                status = BetStatus.REJECTED,
                message = "Rate limit exceeded. Please try again in a moment."
            ))
    }
}
```

### Flujo de Ejecución

```
┌─────────────────────────────────────────────────────────────┐
│                     Request Arrives                         │
└─────────────────────┬───────────────────────────────────────┘
                      │
                      ▼
            ┌─────────────────────┐
            │  Rate Limiter Check │
            └─────────┬───────────┘
                      │
         ┌────────────┴────────────┐
         │                         │
         ▼                         ▼
   Within Limit              Limit Exceeded
         │                         │
         ▼                         ▼
┌─────────────────┐      ┌──────────────────┐
│ Execute Method  │      │  Call Fallback   │
│ Return HTTP 201 │      │ Return HTTP 429  │
└─────────────────┘      └──────────────────┘
```

### ¿Por qué es importante en betting platforms?

1. **Previene Arbitraje Abusivo**: Bots intentando aprovechar cambios rápidos en cuotas
2. **Protege recursos**: Kafka, PostgreSQL, Redis tienen límites de conexiones
3. **Fair Usage**: Asegura que todos los usuarios tengan acceso equitativo
4. **Cumplimiento**: Algunas jurisdicciones requieren límites de apuestas por tiempo

### Estrategias de Rate Limiting

#### 1. **Token Bucket** (Usado aquí con Resilience4j)
- Bucket tiene N tokens
- Cada request consume 1 token
- Tokens se rellenan a tasa constante
- Si no hay tokens, request rechazado

**Ventajas**:
- Permite ráfagas cortas
- Suaviza el tráfico

**Desventajas**:
- Configuración más compleja

#### 2. **Fixed Window**
```
Ventana 1: [00:00 - 01:00) → Max 100 requests
Ventana 2: [01:00 - 02:00) → Max 100 requests
```

**Problema**: Burst al límite de ventanas
```
00:59 → 100 requests ✅
01:00 → 100 requests ✅  (200 requests en 1 segundo!)
```

#### 3. **Sliding Window**
- Ventana se mueve con cada request
- Más justo pero más costoso computacionalmente

#### 4. **Leaky Bucket**
- Requests entran a cola
- Se procesan a tasa constante
- Cola llena = requests rechazados

### Alternativas y Cuándo Usarlas

| Herramienta | Uso | Ventajas | Desventajas |
|-------------|-----|----------|-------------|
| **Resilience4j** (usado aquí) | Rate limiting a nivel aplicación | Simple, integrado con Spring, sin dependencias externas | No compartido entre instancias |
| **Bucket4j** | Rate limiting con Redis | Distribuido, granular por usuario/IP | Requiere Redis |
| **API Gateway** (Kong, Nginx) | Rate limiting centralizado | Protege antes de llegar a app, configuración centralizada | Punto único de fallo, complejidad |
| **Redis Rate Limiter** | Distribuido entre múltiples instancias | Compartido, escalable | Dependencia de Redis, latencia |

### Testing Rate Limiting

```kotlin
@Test
fun `exceeding rate limit returns 429`() {
    val request = PlaceBetRequest(userId = 1L, oddId = 1L, amount = 10.00)

    // Hacer 10 requests (dentro del límite)
    repeat(10) { index ->
        val response = mockMvc.post("/api/v1/bets") {
            content = objectMapper.writeValueAsString(
                request.copy(idempotencyKey = "test-$index")
            )
        }
        response.andExpect { status { isCreated() } }
    }

    // Request 11 debe fallar
    val response = mockMvc.post("/api/v1/bets") {
        content = objectMapper.writeValueAsString(
            request.copy(idempotencyKey = "test-11")
        )
    }
    response.andExpect {
        status { isEqualTo(429) }
        jsonPath("$.message") { value(containsString("Rate limit exceeded")) }
    }
}
```

---

## Circuit Breaker

### ¿Qué problema resuelve?

Imagina que tu plataforma de apuestas depende de un proveedor externo de cuotas (Betfair, Odds API, etc.):

**Sin Circuit Breaker**:
```
App → [Llamada a API externa] → Timeout (30s) → Retry → Timeout (30s) → ...
```

**Problemas**:
- Cada timeout bloquea un thread durante 30 segundos
- 100 usuarios → 100 threads bloqueados → servidor colapsa
- **Fallo en cascada**: Un servicio caído tumba toda tu plataforma

**Con Circuit Breaker**:
```
App → [Circuit OPEN] → Fallback inmediato (1ms) → Respuesta rápida al usuario
```

### Estados del Circuit Breaker

El Circuit Breaker tiene 3 estados:

```
                     Failures < threshold
         ┌──────────────────────────────────┐
         │                                  │
         ▼                                  │
    ┌────────┐  Failures ≥ threshold   ┌───┴────┐
    │ CLOSED │ ───────────────────────> │  OPEN  │
    └────────┘                          └───┬────┘
         ▲                                  │
         │                                  │ Wait duration elapsed
         │                                  ▼
         │                            ┌──────────────┐
         │    Test calls succeed      │  HALF_OPEN   │
         └────────────────────────────┤              │
                                      └──────────────┘
                                            │
                                            │ Test calls fail
                                            └──────> OPEN
```

#### 1. **CLOSED** (Normal)
- Peticiones pasan al servicio externo
- Se cuentan éxitos y fallos
- Estado inicial y saludable

#### 2. **OPEN** (Circuito Abierto)
- **NO** se llama al servicio externo
- Se ejecuta fallback inmediatamente
- Ahorra recursos y tiempo
- Dura un tiempo configurable (wait duration)

#### 3. **HALF_OPEN** (Medio Abierto)
- Después de wait duration, intenta recuperación
- Permite N llamadas de prueba
- Si pruebas OK → vuelve a CLOSED
- Si pruebas fallan → vuelve a OPEN

### Configuración

```yaml
resilience4j:
  circuitbreaker:
    instances:
      oddsProvider:
        failure-rate-threshold: 50                # 50% de fallos abre circuito
        wait-duration-in-open-state: 10s         # 10s en estado OPEN
        permitted-number-of-calls-in-half-open-state: 3  # 3 llamadas de prueba
        sliding-window-type: COUNT_BASED         # Ventana basada en conteo
        sliding-window-size: 10                  # Últimas 10 llamadas
        minimum-number-of-calls: 5               # Mínimo 5 llamadas para calcular tasa
```

**Parámetros clave**:
- `failure-rate-threshold`: % de fallos para abrir circuito
- `wait-duration-in-open-state`: Tiempo antes de intentar recuperación
- `permitted-number-of-calls-in-half-open-state`: Llamadas de prueba en HALF_OPEN
- `sliding-window-size`: Tamaño de ventana para calcular tasa de fallos

### Implementación

#### Servicio Externo Simulado

```kotlin
@Service
class ExternalOddsProviderService {

    @CircuitBreaker(name = "oddsProvider", fallbackMethod = "fetchOddsFallback")
    fun fetchOddsFromProvider(matchId: Long): BigDecimal {
        // Simulación: primeras 5 llamadas OK, luego 70% fallos
        if (callCount <= 5) {
            return BigDecimal("2.${Random.nextInt(10, 99)}")
        } else {
            if (Random.nextDouble() < 0.7) {
                throw ServiceDegradedException("External provider unavailable")
            }
            return BigDecimal("2.${Random.nextInt(10, 99)}")
        }
    }

    // Método fallback cuando circuito está OPEN o llamada falla
    private fun fetchOddsFallback(matchId: Long, throwable: Throwable): BigDecimal {
        logger.warn("Circuit breaker activated. Using fallback. Reason: ${throwable.message}")
        // Retornar valor por defecto, cache, o servicio secundario
        return BigDecimal("2.00")  // Cuota conservadora por defecto
    }
}
```

### Ejemplo de Flujo Real

```
Llamada 1-5: ✅ ✅ ✅ ✅ ✅  (Servicio saludable, Circuit CLOSED)

Llamada 6: ❌  (Servicio empieza a fallar)
Llamada 7: ✅
Llamada 8: ❌
Llamada 9: ❌
Llamada 10: ❌  → 50% de fallos en últimas 10 llamadas
                 → Circuit se abre (OPEN)

Llamada 11-20: ⚡ Fallback inmediato (no llama a servicio externo)
               (Ahorra ~30s por timeout por llamada)

[10 segundos después]
Estado: HALF_OPEN

Llamada 21: ✅ (Prueba 1)
Llamada 22: ✅ (Prueba 2)
Llamada 23: ✅ (Prueba 3)
          → 3 pruebas exitosas
          → Circuit vuelve a CLOSED

Llamada 24+: ✅ ✅ ✅  (Operación normal)
```

### Estrategias de Fallback

#### 1. **Cache** (Mejor opción)
```kotlin
private fun fetchOddsFallback(matchId: Long, throwable: Throwable): BigDecimal {
    // Retornar último valor conocido desde Redis
    return redisTemplate.opsForValue().get("odds:$matchId") ?: BigDecimal("2.00")
}
```

#### 2. **Valor por Defecto**
```kotlin
private fun fetchOddsFallback(matchId: Long, throwable: Throwable): BigDecimal {
    // Cuota conservadora
    return BigDecimal("2.00")
}
```

#### 3. **Servicio Secundario**
```kotlin
private fun fetchOddsFallback(matchId: Long, throwable: Throwable): BigDecimal {
    // Intentar con proveedor alternativo
    return secondaryOddsProvider.getOdds(matchId)
}
```

#### 4. **Degradación Elegante**
```kotlin
private fun fetchOddsFallback(matchId: Long, throwable: Throwable): BigDecimal? {
    // Retornar null, permitir que UI muestre mensaje apropiado
    return null
}
```

### ¿Por qué es crítico en betting platforms?

1. **Dependencias Externas**: APIs de cuotas, verificación de KYC, procesadores de pago
2. **Alta Disponibilidad**: Downtime = pérdida de ingresos masiva
3. **Experiencia de Usuario**: Timeouts largos frustran usuarios
4. **Protección de Recursos**: Evita agotar pool de conexiones/threads
5. **Cumplimiento**: Regulaciones requieren disponibilidad mínima

### Testing Circuit Breaker

```kotlin
@Test
fun `circuit breaker opens after failure threshold`() {
    val matchId = 1L

    // Agotar llamadas exitosas (1-5 OK)
    repeat(5) {
        service.fetchOddsFromProvider(matchId)
    }

    // Hacer suficientes llamadas para abrir circuito
    repeat(20) {
        try {
            service.fetchOddsFromProvider(matchId)
        } catch (e: ServiceDegradedException) {
            // Fallos esperados
        }
    }

    // Verificar que circuito está OPEN
    val circuitBreaker = circuitBreakerRegistry.circuitBreaker("oddsProvider")
    assertEquals(CircuitBreaker.State.OPEN, circuitBreaker.state)

    // Mientras esté OPEN, fallback retorna 2.00
    val odds = service.fetchOddsFromProvider(matchId)
    assertEquals(BigDecimal("2.00"), odds)
}
```

---

## Implementación

### Dependencias (build.gradle.kts)

```kotlin
dependencies {
    // Resilience4j para Circuit Breaker y Rate Limiting
    implementation("io.github.resilience4j:resilience4j-spring-boot3:2.1.0")
    implementation("io.github.resilience4j:resilience4j-reactor:2.1.0")
    implementation("io.github.resilience4j:resilience4j-circuitbreaker:2.1.0")
    implementation("io.github.resilience4j:resilience4j-ratelimiter:2.1.0")

    // Opcional: Bucket4j para rate limiting más avanzado
    implementation("com.bucket4j:bucket4j-core:8.7.0")
}
```

### Configuración Completa (application.yml)

```yaml
resilience4j:
  # ========================================
  # RATE LIMITER
  # ========================================
  ratelimiter:
    instances:
      bettingApi:
        limit-for-period: 10          # Max requests
        limit-refresh-period: 60s     # Periodo
        timeout-duration: 0           # Fail inmediato

  # ========================================
  # CIRCUIT BREAKER
  # ========================================
  circuitbreaker:
    instances:
      oddsProvider:
        failure-rate-threshold: 50                        # 50% fallos
        wait-duration-in-open-state: 10s                 # 10s en OPEN
        permitted-number-of-calls-in-half-open-state: 3  # 3 pruebas
        sliding-window-type: COUNT_BASED
        sliding-window-size: 10                          # Últimas 10 llamadas
        minimum-number-of-calls: 5                       # Mínimo para calcular
        slow-call-rate-threshold: 100                    # % llamadas lentas
        slow-call-duration-threshold: 60s                # > 60s es "lenta"
```

### Endpoints para Demo

#### Rate Limiting
```bash
# Hacer 10 requests rápido (OK)
for i in {1..10}; do
  curl -X POST http://localhost:8080/api/v1/bets \
    -H "Content-Type: application/json" \
    -d '{"userId":1,"oddId":1,"amount":10,"idempotencyKey":"test-'$i'"}'
done

# Request 11 → HTTP 429
curl -X POST http://localhost:8080/api/v1/bets \
  -H "Content-Type: application/json" \
  -d '{"userId":1,"oddId":1,"amount":10,"idempotencyKey":"test-11"}'
```

#### Circuit Breaker
```bash
# Llamada 1-5: Éxito
curl http://localhost:8080/api/admin/odds/external/1

# Llamadas 6+: Empiezan fallos (70% tasa de fallo)
# Después de suficientes fallos, circuito se abre

# Mientras circuito OPEN: Fallback retorna 2.00
curl http://localhost:8080/api/admin/odds/external/1

# Reset simulación
curl -X POST http://localhost:8080/api/admin/odds/external/reset
```

---

## Monitoreo

### Actuator Endpoints

```bash
# Estado de todos los circuit breakers
GET http://localhost:8080/actuator/circuitbreakers

# Estado de circuit breaker específico
GET http://localhost:8080/actuator/circuitbreakerevents/oddsProvider

# Métricas de rate limiters
GET http://localhost:8080/actuator/ratelimiters

# Eventos de rate limiter
GET http://localhost:8080/actuator/ratelimiterevents/bettingApi
```

### Métricas Prometheus

```promql
# Circuit Breaker - Tasa de fallos
resilience4j_circuitbreaker_failure_rate{name="oddsProvider"}

# Circuit Breaker - Estado (0=CLOSED, 1=OPEN, 2=HALF_OPEN)
resilience4j_circuitbreaker_state{name="oddsProvider"}

# Circuit Breaker - Total de llamadas
resilience4j_circuitbreaker_calls_total{name="oddsProvider",kind="successful"}
resilience4j_circuitbreaker_calls_total{name="oddsProvider",kind="failed"}

# Rate Limiter - Llamadas permitidas
resilience4j_ratelimiter_available_permissions{name="bettingApi"}

# Rate Limiter - Llamadas esperando
resilience4j_ratelimiter_waiting_threads{name="bettingApi"}
```

### Dashboard de Grafana (ejemplo de queries)

```sql
-- Panel 1: Circuit Breaker States
SELECT
  time,
  state
FROM resilience4j_circuitbreaker_state
WHERE name = 'oddsProvider'

-- Panel 2: Rate Limiter Available Permits
SELECT
  time,
  available_permissions
FROM resilience4j_ratelimiter_available_permissions
WHERE name = 'bettingApi'

-- Panel 3: Circuit Breaker Success vs Failure Rate
SELECT
  time,
  sum(successful) as success,
  sum(failed) as failures
FROM resilience4j_circuitbreaker_calls_total
WHERE name = 'oddsProvider'
GROUP BY time
```

---

## Mejores Prácticas

### Rate Limiting

✅ **DO**:
- Retornar HTTP 429 con header `Retry-After`
- Incluir headers informativos: `X-RateLimit-Limit`, `X-RateLimit-Remaining`
- Limitar por usuario/IP, no globalmente
- Tener diferentes límites para endpoints críticos
- Documentar límites claramente en API docs

❌ **DON'T**:
- No usar límites iguales para todos los usuarios (usuarios premium pueden tener más)
- No bloquear permanentemente (always allow recovery)
- No aplicar rate limiting a health checks
- No usar solo rate limiting en app (usar también en gateway/CDN)

### Circuit Breaker

✅ **DO**:
- Tener fallback con cache o valor por defecto
- Configurar timeouts razonables
- Monitorear estado de circuitos en producción
- Probar recuperación automática
- Logs claros cuando circuito se abre

❌ **DON'T**:
- No usar circuit breaker para servicios internos rápidos
- No poner wait duration muy largo (usuarios esperan)
- No ignorar métricas de circuito (indica problemas)
- No tener fallback que también pueda fallar
- No usar mismo circuit breaker para servicios diferentes

### General

1. **Fail Fast**: Mejor fallar rápido que hacer esperar al usuario
2. **Graceful Degradation**: Sistema debe funcionar (degradado) aunque dependencias fallen
3. **Idempotencia**: Especialmente importante con retries
4. **Timeout Hierarchy**: Gateway timeout > App timeout > External service timeout
5. **Testing en Producción**: Chaos Engineering para validar resiliencia

---

## Comparación: ¿Cuándo usar qué?

| Patrón | Cuándo Usar | No Usar Cuando |
|--------|-------------|----------------|
| **Rate Limiting** | API pública, prevenir abuso, proteger recursos propios | Servicios internos de confianza, cron jobs |
| **Circuit Breaker** | Dependencias externas, servicios inestables | Llamadas a BD local, servicios críticos sin fallback |
| **Timeout** | Todas las llamadas de red | Operaciones locales, cálculos |
| **Retry** | Fallos transitorios, errores de red | Errores de validación, 4xx errors |
| **Bulkhead** | Aislar pools de threads | Aplicaciones pequeñas con pocos threads |

---

## Recursos Adicionales

- [Resilience4j Documentation](https://resilience4j.readme.io/)
- [Release It! - Michael Nygard](https://pragprog.com/titles/mnee2/release-it-second-edition/)
- [Circuit Breaker Pattern - Martin Fowler](https://martinfowler.com/bliki/CircuitBreaker.html)
- [Rate Limiting Strategies - Stripe Engineering](https://stripe.com/blog/rate-limiters)
- [Chaos Engineering - Netflix](https://netflixtechblog.com/tagged/chaos-engineering)

---

## Conclusión

Rate Limiting y Circuit Breaker son **esenciales** en plataformas de apuestas:

- **Rate Limiting** protege tu infraestructura de sobrecarga y abuso
- **Circuit Breaker** evita fallos en cascada y mejora disponibilidad
- Implementados correctamente, mejoran **experiencia de usuario** y **confiabilidad**
- Siempre incluir **fallbacks** y **monitoreo** para producción

**Próximos pasos**:
1. Implementar métricas custom (ver `docs/07-observability.md`)
2. Añadir health checks para circuitos críticos
3. Configurar alertas en Prometheus/Grafana
4. Implementar chaos engineering para validar resiliencia
