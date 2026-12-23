# Dağıtık Stok ve IoT Telemetri Platformu

[English](README.md) | **Türkçe** | [Teknik Makale (LaTeX)](paper/thesis_paper.tex)

[![Java 17](https://img.shields.io/badge/Java-17-007396?logo=openjdk&logoColor=white)](https://openjdk.org/projects/jdk/17/)
[![Spring Boot 3.5.9](https://img.shields.io/badge/Spring_Boot-3.5.9-6DB33F?logo=springboot&logoColor=white)](https://spring.io/projects/spring-boot)
[![Apache Kafka 4.1 KRaft](https://img.shields.io/badge/Apache_Kafka-4.1.1_(KRaft)-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Redis 7](https://img.shields.io/badge/Redis-7_(Master%2FReplica)-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![MySQL 8.0](https://img.shields.io/badge/MySQL-8.0_(ACID_%2B_Outbox)-4479A1?logo=mysql&logoColor=white)](https://www.mysql.com/)
[![Toxiproxy](https://img.shields.io/badge/Chaos-Shopify_Toxiproxy-E53935)](https://github.com/Shopify/toxiproxy)
[![Prometheus & Grafana](https://img.shields.io/badge/Observability-Prometheus_%2B_Grafana-F46800?logo=grafana&logoColor=white)](https://grafana.com/)
[![Docker Compose](https://img.shields.io/badge/Docker_Compose-10_Containers-2496ED?logo=docker&logoColor=white)](docker-compose.yml)

## Hakkında

Tezi kurgularken ilk hedefim, CAP teoreminin doğruluğunu pratikte göstermek, farklı durumlarda nasıl çalıştığını anlamak ve kullanılan mikroservislerin bu senaryolara verdiği spesifik tepkileri analiz etmekti. Projenin çıkış noktası, 50–100 repodan oluşan büyük ölçekli firmalarda event veya cache servislerinin hata vermesi halinde nasıl sonuçlar doğduğunu ve bu sorunların hangi tasarım desenleriyle çözülebileceğini incelemekti; dağıtık sistemlerin ve büyük mimarilerin işleyişine duyduğum ilgi de bu konuyu seçmemde belirleyici oldu. Öğrenme sürecinde yaptığım deneylerin doğal bir çıktısı olarak projeye Kafka, Redis, Docker ve bunların çalışma mekanizmalarını da dahil ettim. Böylece proje; çok katmanlı sistemlerde Toxiproxy ile kasıtlı hatalar üretildiğinde nelerin değiştiğini inceleyen, Prometheus ile metrik toplayıp Grafana ile görselleştirerek kaos gibi görünen büyük mimarilerin nasıl basitleştirilebileceğini irdeleyen bir yapıya dönüştü. Sadece CAP teoremiyle başlamasına rağmen ilerleyen süreçte sisteme IoT telemetri sistemi ve farklı mikroservisler ekleyerek yapının nasıl etkilendiğini gözlemledim, analiz ettim ve elde ettiğim sonuçları raporladım. Sonuç olarak bu çalışma hem dağıtık sistemleri ve kullanılan mikroservislerin işlevlerini daha iyi kavramama yardımcı oldu hem de CAP teoreminin neden doğru olduğunu ve sistem metriklerinin ne ifade ettiğini sadeleştirerek anlatan bir proje ortaya çıkmasını sağladı.

---

## Mimari

![System Architecture Diagram](docs/assets/architecture-diagram.png)

```mermaid
flowchart TB
    subgraph Edge["İstemci & IoT Katmanı"]
        Client["REST İstemci / Yük Testi"]
        UI["React 18 + Nginx (:3000)"]
        IoT["Python IoT Simülatörü (1 Hz)"]
    end

    subgraph App["Uygulama Katmanı — Spring Boot 3.5.9 (:8080)"]
        RL["RateLimitInterceptor (Bucket4j 50 req/s)"]
        StockSvc["StockService (@Transactional)"]
        Outbox["OutboxScheduler (5s poll)"]
        CacheSvc["RedisCacheService (Lettuce 2s)"]
        SensorListen["SensorDataListener (SSE + >30°C Alarm)"]
    end

    subgraph Chaos["Hata Enjeksiyonu — Toxiproxy (:8666)"]
        ToxiMySQL["MySQL Proxy (:3307)"]
        ToxiRedis["Redis Proxy (:26379)"]
        ToxiKafka["Kafka Proxy (:29093)"]
    end

    subgraph Infra["Veri & Mesajlaşma Katmanı"]
        MySQL[("MySQL 8.0 (:3306) [CP]")]
        Redis[("Redis 7 Master/Replica (:6379/:6380) [AP]")]
        Kafka[["Apache Kafka 4.1 KRaft (:9092) [CP -> AP]"]]
    end

    subgraph Obs["Gözlemlenebilirlik"]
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
    StockSvc -.->|Aynı TX| Outbox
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

## Kaos & Kurtarma Telemetrisi

![Grafana Chaos and Recovery Telemetry](docs/assets/grafana-chaos-recovery.png)

---

## Metrikler & Benchmark Sonuçları

### CAP & Kaos Sonuçları

| Senaryo | Enjekte Edilen Hata (Toxiproxy) | Ort. Throughput | p99 Latency | Veri Kaybı | CAP Davranışı |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **Normal (Baseline)** | Yok (`0ms`) | **2,500 msg/s** | **12 ms** | **%0** | Cache HIT (`<12ms`) + Kafka KRaft |
| **Ağ Gecikmesi** | `300ms` gecikme (`±50ms` jitter) | **850 msg/s** | **340 ms** | **%0** | Gecikme artışı, `HTTP 200/201` |
| **Redis Kesintisi** | Bağlantı kopması (`timeout=0`) | **400 msg/s** | **620 ms** | **%0** | **AP:** MySQL fallback (`HTTP 200`) |
| **Kafka Kesintisi** | Bağlantı kopması (`timeout=0`) | **200 ops/s** | **85 ms** | **%0** | **AP + Eventual:** MySQL Outbox kuyruğu |
| **MySQL Kesintisi** | Bağlantı kopması (`timeout=0`) | **0 ops/s** | **Fail-Fast** | **%0** | **CP:** `HTTP 500`, atomik rollback |

### Kafka Gecikme Ölçeklemesi (`10,000` mesaj)

| Senaryo | Throughput | Süre | Başarı Oranı |
| :--- | :---: | :---: | :---: |
| Normal (toxic yok) | 200 ops/s | 2–3 s | %100 |
| Kafka `500ms` gecikme | 125 ops/s | ~8 s | %100 |
| Kafka `2000ms` gecikme | 25 ops/s | ~40 s | %100 |
| Kafka tam kesinti | 0 ops/s | — | %0 (Outbox'ta kuyruklandı) |

### Uç Nokta Gecikmeleri & Kaynak Kullanımı

| Metrik | Değer |
| :--- | :--- |
| `GET /api/stocks/{id}` (Cache HIT / MISS / Redis Down) | `<12 ms` / `~50 ms` / `~620 ms` (`2s` ilk zaman aşımı) |
| `POST /api/stocks` (Normal / Redis Down) | `~80 ms` / `~85 ms` |
| Outbox Kuyruk Eritme (`1,450` olay) | `~10.4 s` (`%0` kayıp) |
| JVM Heap (`200 ops/s`) | `~40 MB` (`2,048 MB` limitin `%2`'si) |
| Bağlantı Havuzları | HikariCP `10` · Lettuce `8` · Kafka in-flight `5` |
| Rate Limit (Bucket4j) | `50 req/s` global (aşımda `HTTP 429`) |

### Özel Prometheus Metrikleri (`/actuator/prometheus`, `15s` scrape)

| Metrik | Tip | Kapsam |
| :--- | :--- | :--- |
| `cache.hit.miss.total` | Counter | Cache hit/miss sayısı (`result`) |
| `cache.operation.duration` | Timer | Redis işlem gecikmesi (`get`/`set`/`delete`) |
| `redis.reconnect.total` | Counter | Lettuce yeniden bağlanma sayısı |
| `kafka.producer.send.total` | Counter | Producer gönderimleri (`success`/`failure`) |
| `stock.create.duration` | Timer | Stok oluşturma gecikmesi |
| `stock.update.duration` | Timer | Stok güncelleme gecikmesi |
| `outbox.events.total` | Counter | Outbox durumu (`sent`/`failed`/`retried`) |
| `outbox.pending.gauge` | Gauge | Bekleyen outbox kuyruk boyutu |

---

## Hızlı Başlangıç

### 1. Konteynerları Başlat

```bash
git clone https://github.com/nothinglikeFreshWeather/Thesis.git
cd Thesis
docker compose up -d --build
```

### 2. Kaos Testlerini Çalıştır

```bash
# Linux / macOS / Git Bash / WSL
chmod +x ./chaos/simulate_chaos.sh
./chaos/simulate_chaos.sh
```

```powershell
# Windows PowerShell
powershell -ExecutionPolicy Bypass -File .\chaos\run_chaos.ps1
```

### 3. Servis Adresleri

| Servis | Adres | Port(lar) |
| :--- | :--- | :--- |
| React Arayüz & IoT SSE | http://localhost:3000 | `3000` |
| Grafana Panelleri | http://localhost:3001 | `3001` |
| Prometheus | http://localhost:9090 | `9090` |
| Spring Boot API / Metrikler | http://localhost:8080/actuator/prometheus | `8080` |
| Toxiproxy API / Proxyler | http://localhost:8666/proxies | `8666`, `3307`, `26379`, `29093` |

### 4. Manuel Yük Testi & Hata Enjeksiyonu

```bash
# 10,000 mesajlık Kafka throughput testi
curl -X POST "http://localhost:8080/api/load-test/kafka?count=10000"

# Redis proxy'sine 500ms gecikme enjekte et
curl -X POST http://localhost:8666/proxies/redis-master/toxics \
  -H "Content-Type: application/json" \
  -d '{"name":"manual_latency","type":"latency","attributes":{"latency":500,"jitter":50}}'

# Toxic'i kaldır
curl -X DELETE http://localhost:8666/proxies/redis-master/toxics/manual_latency
```

---

## Proje Yapısı

```text
Thesis/
├── docker-compose.yml          # 10 konteynerlik altyapı
├── Dockerfile                  # Spring Boot multi-stage build
├── toxiproxy-config.json       # MySQL (:3307), Redis (:26379), Kafka (:29093)
├── prometheus.yml              # 15s Prometheus scrape yapılandırması
├── grafana/                    # Otomatik yüklenen Stock & IoT panelleri
├── chaos/                      # simulate_chaos.sh & run_chaos.ps1
├── docs/assets/                # Mimari & Grafana PNG görselleri
├── paper/thesis_paper.tex      # LaTeX teknik makale
├── frontend/                   # React 18 + Vite + Nginx (SSE)
├── iot-simulator/              # Python 1 Hz Kafka üreticisi
└── src/main/java/com/example/Thesis/
    ├── stock/                  # CRUD, LoadTest, Transactional Outbox
    ├── sensor/                 # Kafka consumer, Redis JSON, SSE alarmları
    └── shared/                 # RedisCacheService, Bucket4j, Micrometer
```
