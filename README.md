# Distributed Stock & IoT Telemetry Platform

**English** | [Türkçe](README.tr.md) | [Technical Paper (LaTeX)](paper/thesis_paper.tex)

[![Java 17](https://img.shields.io/badge/Java-17-007396?logo=openjdk&logoColor=white)](https://openjdk.org/projects/jdk/17/)
[![Spring Boot 3.5.9](https://img.shields.io/badge/Spring_Boot-3.5.9-6DB33F?logo=springboot&logoColor=white)](https://spring.io/projects/spring-boot)
[![Apache Kafka 4.1 KRaft](https://img.shields.io/badge/Apache_Kafka-4.1.1_(KRaft)-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Redis 7](https://img.shields.io/badge/Redis-7_(Master%2FReplica)-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![MySQL 8.0](https://img.shields.io/badge/MySQL-8.0_(ACID_%2B_Outbox)-4479A1?logo=mysql&logoColor=white)](https://www.mysql.com/)
[![Toxiproxy](https://img.shields.io/badge/Chaos-Shopify_Toxiproxy-E53935)](https://github.com/Shopify/toxiproxy)
[![Prometheus & Grafana](https://img.shields.io/badge/Observability-Prometheus_%2B_Grafana-F46800?logo=grafana&logoColor=white)](https://grafana.com/)
[![Docker Compose](https://img.shields.io/badge/Docker_Compose-10_Containers-2496ED?logo=docker&logoColor=white)](docker-compose.yml)

## About

When designing my thesis, my initial goal was to practically demonstrate the validity of the CAP theorem, understand how it behaves under different conditions, and analyze the specific reactions of microservices in those scenarios. The idea originated from exploring what happens in large companies operating across 50 to 100 repositories when event or cache services fail, and identifying which design patterns can solve these issues—a topic I also chose due to my interest in distributed systems and large-scale architectures. As a natural byproduct of the experiments I conducted while learning, I incorporated Kafka, Redis, Docker, and their underlying mechanisms into the project. Consequently, the work evolved into exploring what changes when faults are actively injected into multi-layered systems—such as with Toxiproxy—and examining how seemingly chaotic architectures can be simplified by collecting metrics with Prometheus and visualizing them with Grafana. Although it started solely with the CAP theorem, I later expanded the architecture by integrating components like an IoT telemetry system and additional microservices to observe, analyze, and document how the system was affected. Ultimately, this project helped me better understand distributed systems and the roles of these microservices, resulting in a work that simplifies and explains both why the CAP theorem holds true and what system metrics actually represent.

---

## Architecture

![System Architecture Diagram](docs/assets/architecture-diagram.png)

```mermaid
flowchart TB
    subgraph Edge["Client & IoT Layer"]
        Client["REST Client / Load Test"]
        UI["React 18 + Nginx (:3000)"]
        IoT["Python IoT Simulator (1 Hz)"]
    end

    subgraph App["Application Layer — Spring Boot 3.5.9 (:8080)"]
        RL["RateLimitInterceptor (Bucket4j 50 req/s)"]
        StockSvc["StockService (@Transactional)"]
        Outbox["OutboxScheduler (5s poll)"]
        CacheSvc["RedisCacheService (Lettuce 2s)"]
        SensorListen["SensorDataListener (SSE + >30°C Alert)"]
    end

    subgraph Chaos["Fault Injection — Toxiproxy (:8666)"]
        ToxiMySQL["MySQL Proxy (:3307)"]
        ToxiRedis["Redis Proxy (:26379)"]
        ToxiKafka["Kafka Proxy (:29093)"]
    end

    subgraph Infra["Data & Messaging Layer"]
        MySQL[("MySQL 8.0 (:3306) [CP]")]
        Redis[("Redis 7 Master/Replica (:6379/:6380) [AP]")]
        Kafka[["Apache Kafka 4.1 KRaft (:9092) [CP -> AP]"]]
    end

    subgraph Obs["Observability"]
        Prom["Prometheus (:9090)"]
        Graf["Grafana (:3001)"]
    end

    Client --> UI
    Client --> RL
    UI -->|/api/| RL
    RL --> StockSvc
    StockSvc -->|ACID TX| ToxiMySQL
    StockSvc --> CacheSvc
    CacheSvc --> ToxiRedis
    StockSvc -.->|Same TX| Outbox
    Outbox -->|acks=all| ToxiKafka

    ToxiMySQL ==> MySQL
    ToxiRedis ==> Redis
    ToxiKafka ==> Kafka

    IoT --> Kafka
    Kafka --> SensorListen
    SensorListen --> ToxiRedis

    App -->|/actuator/prometheus| Prom
    Prom --> Graf
```

---

## Chaos & Recovery Telemetry

![Grafana Chaos and Recovery Telemetry](docs/assets/grafana-chaos-recovery.png)

---

## Metrics & Benchmarks

### CAP & Chaos Results

| Scenario | Injected Fault (Toxiproxy) | Avg. Throughput | p99 Latency | Data Loss | CAP Behaviour |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **Baseline** | None (`0ms`) | **2,500 msg/s** | **12 ms** | **0%** | Cache HIT (`<12ms`) + Kafka KRaft |
| **Network Delay** | `300ms` latency (`±50ms` jitter) | **850 msg/s** | **340 ms** | **0%** | Degraded latency, `HTTP 200/201` |
| **Redis Partition** | Connection cut (`timeout=0`) | **400 msg/s** | **620 ms** | **0%** | **AP:** MySQL fallback (`HTTP 200`) |
| **Kafka Partition** | Connection cut (`timeout=0`) | **200 ops/s** | **85 ms** | **0%** | **AP + Eventual:** Queued in MySQL Outbox |
| **MySQL Partition** | Connection cut (`timeout=0`) | **0 ops/s** | **Fail-Fast** | **0%** | **CP:** `HTTP 500`, atomic rollback |

### Kafka Latency Scaling (`10,000` messages)

| Scenario | Throughput | Duration | Success Rate |
| :--- | :---: | :---: | :---: |
| Normal (no toxic) | 200 ops/s | 2–3 s | 100% |
| Kafka `500ms` latency | 125 ops/s | ~8 s | 100% |
| Kafka `2000ms` latency | 25 ops/s | ~40 s | 100% |
| Kafka complete partition | 0 ops/s | N/A | 0% (queued in Outbox) |

### Endpoint Latency & Footprint

| Metric | Value |
| :--- | :--- |
| `GET /api/stocks/{id}` (Cache HIT / MISS / Redis Down) | `<12 ms` / `~50 ms` / `~620 ms` (`2s` initial timeout) |
| `POST /api/stocks` (Normal / Redis Down) | `~80 ms` / `~85 ms` |
| Outbox Recovery Drain (`1,450` events) | `~10.4 s` (`0%` loss) |
| JVM Heap (`200 ops/s`) | `~40 MB` (`2%` of `2,048 MB` max) |
| Connection Pools | HikariCP `10` · Lettuce `8` · Kafka in-flight `5` |
| Rate Limit (Bucket4j) | `50 req/s` global (`HTTP 429` on excess) |

### Custom Prometheus Metrics (`/actuator/prometheus`, `15s` scrape)

| Metric | Type | Scope |
| :--- | :--- | :--- |
| `cache.hit.miss.total` | Counter | Cache hits/misses (`result`) |
| `cache.operation.duration` | Timer | Redis op latency (`get`/`set`/`delete`) |
| `redis.reconnect.total` | Counter | Lettuce reconnection count |
| `kafka.producer.send.total` | Counter | Producer sends (`success`/`failure`) |
| `stock.create.duration` | Timer | Stock create latency |
| `stock.update.duration` | Timer | Stock update latency |
| `outbox.events.total` | Counter | Outbox status (`sent`/`failed`/`retried`) |
| `outbox.pending.gauge` | Gauge | Pending outbox queue depth |

---

## Quick Start

### 1. Start All Containers

```bash
git clone https://github.com/nothinglikeFreshWeather/Thesis.git
cd Thesis
docker compose up -d --build
```

### 2. Run Chaos Suite

```bash
# Linux / macOS / Git Bash / WSL
chmod +x ./chaos/simulate_chaos.sh
./chaos/simulate_chaos.sh
```

```powershell
# Windows PowerShell
powershell -ExecutionPolicy Bypass -File .\chaos\run_chaos.ps1
```

### 3. Service Endpoints

| Service | URL | Port(s) |
| :--- | :--- | :--- |
| React UI & IoT SSE | http://localhost:3000 | `3000` |
| Grafana Dashboards | http://localhost:3001 | `3001` |
| Prometheus | http://localhost:9090 | `9090` |
| Spring Boot API / Metrics | http://localhost:8080/actuator/prometheus | `8080` |
| Toxiproxy API / Proxies | http://localhost:8666/proxies | `8666`, `3307`, `26379`, `29093` |

### 4. Manual Load Test & Fault Injection

```bash
# 10,000-message Kafka throughput test
curl -X POST "http://localhost:8080/api/load-test/kafka?count=10000"

# Inject 500ms latency on Redis proxy
curl -X POST http://localhost:8666/proxies/redis-master/toxics \
  -H "Content-Type: application/json" \
  -d '{"name":"manual_latency","type":"latency","attributes":{"latency":500,"jitter":50}}'

# Remove toxic
curl -X DELETE http://localhost:8666/proxies/redis-master/toxics/manual_latency
```

---

## Project Structure

```text
Thesis/
├── docker-compose.yml          # 10-container stack
├── Dockerfile                  # Spring Boot multi-stage build
├── toxiproxy-config.json       # MySQL (:3307), Redis (:26379), Kafka (:29093)
├── prometheus.yml              # 15s Prometheus scrape config
├── grafana/                    # Auto-provisioned Stock & IoT dashboards
├── chaos/                      # simulate_chaos.sh & run_chaos.ps1
├── docs/assets/                # Architecture & Grafana PNG visuals
├── paper/thesis_paper.tex      # LaTeX technical paper
├── frontend/                   # React 18 + Vite + Nginx (SSE)
├── iot-simulator/              # Python 1 Hz Kafka producer
└── src/main/java/com/example/Thesis/
    ├── stock/                  # CRUD, LoadTest, Transactional Outbox
    ├── sensor/                 # Kafka consumer, Redis JSON, SSE alerts
    └── shared/                 # RedisCacheService, Bucket4j, Micrometer
```
