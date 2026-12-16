# QueueForge — Distributed Task Processing Platform

## 1. Projenin amacı

QueueForge, diğer yazılımların uzun süren veya arka planda çalışması gereken görevleri bir REST API üzerinden gönderebildiği, görevleri güvenilir biçimde sıraya alan, birden fazla worker ile işleyen ve sonuçlarını izlemeyi sağlayan açık kaynak bir backend projesidir.

Bir istemci görev gönderdiğinde sonuç tamamlanana kadar HTTP bağlantısını açık tutmaz. QueueForge görevi kalıcı olarak kaydeder, `202 Accepted` ve görev kimliği döndürür. İstemci daha sonra görevin durumunu ve sonucunu sorgular. Yönetim paneli görevleri, hataları, tekrar denemeleri, kuyruk yoğunluğunu ve worker durumlarını gösterir.

**GitHub repository:** `queueforge`

**English description:** A self-hosted distributed task processing platform built with Java, Spring Boot, PostgreSQL and RabbitMQ, featuring asynchronous execution, durable job scheduling, retries, idempotency and horizontally scalable workers.

**Hedef kullanıcı:** Kendi uygulamasındaki arka plan işlemlerini yönetmek isteyen yazılım geliştiricisi. Eğitim ve portföy amaçlı, kendi sunucusunda çalıştırılabilen bir prototip; üretim ortamına hazır olduğu veya mevcut ticari ürünlerle eşdeğer olduğu iddia edilmemelidir.

**Örnek kullanım alanları:** CSV işleme, rapor üretimi, bildirim işleri, görsel işleme, zaman alan hesaplamalar. İlk sürümde gerçek e-posta, harici URL çağrıları, kullanıcıdan gelen kod veya shell komutu çalıştırma yoktur.

## 2. Başarı ölçütleri ve kapsam

MVP tamamlandığında bir geliştirici Docker Compose ile projeyi kurabilmeli, API'ye görev gönderebilmeli, görev durumunu görebilmeli, en az iki worker ile iş dağıtabilmeli, başarısız görevlerin kontrollü yeniden denenmesini ve terminal hata durumunu gözlemleyebilmelidir. RabbitMQ geçici olarak kapalıyken kabul edilen görevler kaybolmamalı; worker çökmesinde veya aynı mesaj tekrar teslim edildiğinde görev durumu ve kalıcı sonuç korunmalıdır.

Portföy sürümünde ayrıca web paneli, kullanıcı bazlı erişim, otomatik testler, metrikler, yeniden üretilebilir yük testi ve İngilizce dokümantasyon bulunmalıdır.

İlk sürümde kapsam dışı: Kubernetes, Kafka, Elasticsearch, özel workflow dili, keyfi kullanıcı kodu çalıştırma, ücretlendirme, çok bölgeli dağıtım, gerçek e-posta sağlayıcıları, tam yüksek erişilebilirlik ve exactly-once execution garantisi. Bunlar sırf teknoloji listesi uzasın diye eklenmeyecek.

## 3. Teknoloji kararları

| Bileşen | Teknoloji | Neden |
|---|---|---|
| Backend | Java 21 LTS, Spring Boot | REST, dependency injection, transaction, messaging |
| Build | Maven multi-module, Maven Wrapper | Tek repo, tekrarlanabilir build |
| Kalıcı veri | PostgreSQL | Görevler, denemeler, outbox, kullanıcılar |
| Migration | Flyway | Şema değişikliklerinin versiyonlanması |
| Mesaj kuyruğu | RabbitMQ, Spring AMQP | Asenkron teslimat, worker ölçekleme |
| API | Spring MVC, Bean Validation, OpenAPI | Doğrulama ve dokümantasyon |
| Frontend | Vue 3, TypeScript, Vite, Vue Router | Yönetim paneli |
| Güvenlik | Spring Security, BCrypt, JWT | Kimlik doğrulama ve kaynak sahipliği |
| Test | JUnit 5, Mockito gerektiğinde, Testcontainers | Gerçek DB ve broker ile entegrasyon |
| Monitoring | Spring Boot Actuator, Micrometer, Prometheus, Grafana | Metrikler, health checks |
| Kurulum | Docker, Docker Compose | Kolay yerel çalıştırma |
| CI | GitHub Actions | Build ve otomatik test |
| Yük testi | k6 | Ölçülebilir performans |
| Opsiyonel | Redis | Ölçümle ihtiyaç kanıtlanırsa dashboard cache veya rate limiting |

Spring Boot için 4.2.x kararlı hattı başlangıç tercihi; resmi destek ve Spring AMQP, Flyway, Testcontainers, OpenAPI kütüphaneleriyle uyumu QF-001 sırasında doğrula. Uyum sorunu varsa güncel desteklenen bir Spring Boot hattını seç ve ADR'de gerekçelendir. Snapshot, milestone veya rastgele `latest` sürümleri kullanma. Java 21 ile tutarlı sürümleri Maven BOM üzerinden yönet; Docker image tag'lerini sabitle. Redis MVP için zorunlu değildir. Frontend de çekirdek backend tamamlandıktan sonra eklenir.

## 4. Mimari

```text
External application / Vue dashboard
                |
             REST API
                |
         queueforge-api
           |         |
           |    PostgreSQL (jobs + outbox)
           |         ^
     Outbox relay    | (durum ve sonuç)
           |         |
        RabbitMQ     |
       /    |    \   |
 Worker 1 Worker 2 Worker N
```

İki bağımsız çalıştırılabilir Spring Boot uygulaması: API ve worker. API HTTP taleplerini, job kayıtlarını ve outbox yayınlamayı yönetir. Worker broker mesajlarını tüketir, görevleri işler ve sonuçları kaydeder. İlk sürümde API ve worker aynı PostgreSQL şemasını kontrollü biçimde paylaşır; bu, basitlik için bilinçli bir tasarım kararıdır. Tam bağımsız veritabanlarına sahip mikroservis mimarisi iddia edilmez. RabbitMQ iş mesajlarını taşır, PostgreSQL job durumunun asıl kaynağıdır. Dashboard doğrudan broker veya DB ile konuşmaz.

### Önerilen repo yapısı

```text
queueforge/
├── AGENTS.md
├── PROJECT_SPEC.md
├── README.md
├── LICENSE
├── pom.xml
├── mvnw / mvnw.cmd / .mvn/
├── .gitignore
├── .env.example
├── compose.yaml
├── queueforge-common/
│   └── src/main/java/com/queueforge/common/   # mesaj sözleşmeleri, enum'lar
├── queueforge-api/
│   └── src/main/
│       ├── java/com/queueforge/api/
│       │   ├── job/        # controller, service, repository, DTO
│       │   ├── outbox/
│       │   ├── security/   # ilgili aşamada
│       │   └── config/
│       └── resources/db/migration/
├── queueforge-worker/
│   └── src/main/java/com/queueforge/worker/
│       ├── consumer/
│       ├── execution/
│       ├── handler/
│       └── config/
├── dashboard/               # ileride
├── infra/                   # prometheus, grafana
├── scripts/                 # demo ve k6
├── docs/                    # ADR, mimari, API, test sonuçları
└── .github/workflows/ci.yml
```

Başlangıçta sadece gereken klasörleri oluştur. `common` modülüne Spring uygulaması veya gereksiz ortak iş mantığı koyma. API ve worker'ın DB işlemlerini açık sözleşmelerle düzenle; şema migration'larını tek bir sahip çalıştırsın (API veya ayrı migration komutu). Worker başlamadan önce şemanın hazır olduğunu doğrula. Worker ve API aynı entity koduna ihtiyaç duyarsa küçük bir ortak persistence modülünü ancak gerekçesi varsa ekle.

## 5. Görev modeli ve yaşam döngüsü

Durumlar: `QUEUED`, `RUNNING`, `RETRY_SCHEDULED`, `SUCCEEDED`, `FAILED`, `CANCELLED` (iptal özelliği eklenince).

```text
QUEUED -> RUNNING -> SUCCEEDED
             |
             +--> RETRY_SCHEDULED -> QUEUED -> RUNNING
             |
             +--> FAILED
QUEUED / RETRY_SCHEDULED -> CANCELLED (ileride)
```

`QUEUED`, görevin DB'de kalıcı olarak kabul edildiğini belirtir; broker'a ulaştığını garanti etmez. Outbox yayın durumunu job durumundan ayrı izle. `FAILED` kalıcı hata veya izin verilen toplam deneme sayısının dolmasıdır. `SUCCEEDED` ve `CANCELLED` terminal durumlardır. `RUNNING` bir worker'ın görevi süreli olarak sahiplendiğini belirtir. İlk sürümde çalışan görevi zorla durdurma yoktur. Manuel retry, başarısız işin geçmişini değiştirmek yerine `parent_job_id` ile bağlı yeni iş yaratır.

### MVP job türleri

- `DEMO_DELAY`: 0–10 saniye gecikme; paralel işleme demosu. Handler timeout'u ile uyumlu.
- `TEXT_STATS`: metin uzunluğu, kelime ve satır sayısı gibi deterministik sonuçlar. UTF-8 metin, en fazla 64 KiB.
- `CSV_SUMMARY`: en fazla 256 KiB CSV metninden satır sayısı, seçilen sayısal sütun için toplam ve ortalama. Sağlam CSV parser kullan; hata durumunda kontrollü validation. Harici dosya yolu veya URL alma.
- `DEMO_FAIL`: yalnız dev/test profilinde açılan kontrollü hata simülasyonu. Geçici veya kalıcı hatayı test edebilmek için açık şekilde sınırlandırılmış parametreler.

Handler mimarisi: `JobHandler` arayüzü, her görev türü için ayrı handler ve tipten handler'a yönlendiren registry. `switch` ile büyüyen tek bir dev sınıf oluşturma. Job type allowlist kullan. Kullanıcının JSON içinden Java sınıf adı seçmesi veya kod çalıştırması yasaktır.

## 6. Veritabanı tasarımı

**jobs:** `id UUID PK`, `type`, `status`, `payload JSONB`, `result JSONB`, `attempt_count`, `max_attempts`, `next_run_at`, `worker_id`, `lease_until`, `execution_token UUID`, `idempotency_key`, `request_hash`, `owner_id` (auth aşaması), `parent_job_id`, `error_code`, `error_message`, `created_at`, `updated_at`, `started_at`, `finished_at`.

**job_attempts:** `id`, `job_id FK`, `attempt_number`, `execution_token`, `worker_id`, `status`, `started_at`, `finished_at`, `error_code`, `error_message`. `(job_id, attempt_number)` unique.

**outbox_events:** `id UUID PK`, `job_id FK`, `event_type`, `payload JSONB`, `status`, `available_at`, `publish_attempts`, `lease_until`, `claim_token`, `last_error`, `created_at`, `published_at`. Job oluşturma ve ilgili outbox kaydı aynı DB transaction'ında yazılır.

**users** (auth aşamasında): `id`, `email UNIQUE`, `password_hash`, `role`, `created_at`. **workers** (monitoring aşamasında): `id`, `last_heartbeat_at`, `started_at`, opsiyonel metadata; aktiflik son heartbeat'e göre hesaplanır.

UTC ve `TIMESTAMPTZ` kullan. Durum, `next_run_at`, `lease_until`, `created_at`, owner ve outbox yayın zamanı için sorgulara uygun indeksler ekle. Idempotency unique kısıtı auth öncesinde demo kapsamına, auth sonrasında `(owner_id, idempotency_key)` kapsamına göre kurulsun. Geçiş migration'ını ayrıca test et. `ddl-auto=validate`, production'da `create-drop` veya `update` kullanma. Payload boyutu, sayfalama ve hata mesajı uzunluğu sınırlı olsun. Secret, parola ve tam hassas payload loglanmasın.

## 7. REST API sözleşmesi

Base path: `/api/v1`. İlk aşamada kullanıcı yönetimi yok; güvenlik eklenene kadar sadece yerel demo. Auth eklendiğinde tüm job endpoint'leri kullanıcıya göre filtrelenir.

| Method | Path | Açıklama |
|---|---|---|
| POST | `/jobs` | Yeni görev; 202 + Location + id |
| GET | `/jobs/{id}` | Durum, sonuç, deneme bilgisi |
| GET | `/jobs` | Filtreli, sıralı, sayfalı liste |
| GET | `/jobs/{id}/attempts` | Deneme geçmişi |
| POST | `/jobs/{id}/retry` | FAILED işten yeni iş; 202 |
| POST | `/jobs/{id}/cancel` | Sadece bekleyen/zamanlanmış iş; ileride |
| GET | `/stats` | Kullanıcıya ait job sayıları ve süre istatistiği |
| GET | `/workers` | Admin: worker heartbeat bilgisi |
| POST | `/auth/register` | Kayıt; USER rolü |
| POST | `/auth/login` | JWT elde etme |
| GET | `/actuator/health` | Sınırlandırılmış health bilgisi |

Örnek istek:

```http
POST /api/v1/jobs
Content-Type: application/json
Idempotency-Key: demo-001

{"type":"TEXT_STATS","payload":{"text":"Hello QueueForge"},"maxAttempts":3}
```

Örnek 202 cevabı (tarih alanları daha sonra eklenebilir):

```json
{"id":"675c1b31-b242-4bc2-8c29-94a235c055cc","type":"TEXT_STATS","status":"QUEUED","attemptCount":0,"maxAttempts":3}
```

Aynı idempotency key ve aynı normalleştirilmiş istek ile tekrar gönderimde aynı job döndürülür; farklı payload veya farklı iş parametreleriyle aynı key kullanılırsa `409 Conflict`. DB unique kısıtı concurrent request'leri de kapsamalı; önce sorgula sonra ekle tek başına yeterli değildir. Request hash'in nasıl oluşturulduğunu belirle ve test et. `400` validation, `401` kimlik doğrulama, `403` rol yetkisi, `404` bulunmayan veya başka kullanıcıya ait iş, `409` geçersiz state transition, `429` rate limit (eklenirse). Spring ProblemDetail veya eşdeğer tutarlı bir hata formatı kullan. DTO döndür; doğrudan JPA entity serialize etme. Liste max page size 100.

## 8. Mesaj kuyruğu ve güvenilirlik kuralları

RabbitMQ `queueforge.jobs.exchange`, `queueforge.jobs.execute` queue, `jobs.execute` routing key; terminal hata için `queueforge.jobs.dead.exchange` ve `queueforge.jobs.dead` queue. İsimleri config üzerinden yönet. Mesaj sözleşmesi küçük ve versiyonlu: `eventId`, `jobId`, `schemaVersion`. Payload DB'den okunur. Mesajda secret taşıma. Durable queue/exchange, persistent message, manual acknowledgements, publisher confirms ve unroutable returns kullan. Tek node Docker demosu yüksek erişilebilirlik garantisi vermez.

### Transactional outbox

1. API aynı transaction'da job ve outbox kaydını yaratır.
2. Relay periyodik olarak zamanı gelen, yayınlanmamış event'leri küçük batch halinde claim eder. Çoklu relay varsa `FOR UPDATE SKIP LOCKED` veya eşdeğer atomik claim + lease/token kullan. DB lock'unu ağ beklerken tutma.
3. RabbitMQ'ya publish eder. Confirm başarılı ve mesaj routable ise outbox kaydını `PUBLISHED` yapar; nack, return, timeout veya bağlantı hatasında tekrar denemeye bırakır. Sınırlı backoff, log ve alert ile izlenebilir olmalı.
4. Relay publish ile DB update arasında çökerse duplicate message oluşabilir. Worker bu duruma karşı güvenli olmalıdır. Süresi dolan relay claim'i yeniden alınabilmelidir.

### Worker işleme akışı

1. Mesajdaki job ID'yi doğrula. DB'de atomik conditional update ile yalnız uygun `QUEUED` job'ı claim et; attempt sayısını artır, benzersiz `execution_token`, worker ve `lease_until` yaz, job_attempt kaydını aynı transaction'da oluştur.
2. Claim kazanamayan duplicate mesajı çalıştırma. Job terminal, gelecekte retry edilecek veya başka worker tarafından sahiplenilmiş ise güvenli biçimde ack et; geçici DB hatası varsa ack etmeden kontrollü broker recovery uygula. Geçersiz/bozuk mesajları sonsuz requeue etme; quarantine/DLQ ile ayır.
3. Handler'ı transaction dışında bounded concurrency ile çalıştır. Uygun timeout ve kesilebilir handler tasarımı kullan. Lease görev süre sınırından uzun veya kontrollü heartbeat ile yenilenir.
4. Sonucu yalnız geçerli `execution_token` sahibi ve uygun state için atomik update ile kaydet. Job ve attempt sonuçları aynı transaction'da güncellenir. Durable commit tamamlandıktan sonra ack gönder.
5. Worker çökerse lease recovery süresi dolan RUNNING işleri eski token'ı geçersiz kılarak yeniden planlar; deneme hakkı yoksa FAILED yapar. Recovery ve retry scheduler birden çok instance altında güvenli olmalı. Eski worker geç sonuçla güncel state'i ezememeli.

Bu model **at-least-once delivery** hedefler. Aynı handler bazı crash senaryolarında yeniden çalışabilir; kalıcı DB sonucu token ve atomik update ile korunur. Dış dünyada e-posta gönderme/ödeme gibi etkiler için ayrıca sağlayıcı idempotency mekanizması gerekir. Exactly-once execution iddiası yoktur.

### Retry, backoff ve dead-letter

Varsayılan `maxAttempts=3` toplam denemedir; 1 ilk deneme + en fazla 2 retry. Geçici hata örnek backoff: 5 sn, 15 sn; ayarlanabilir ve üst sınırlandırılmış. Kalıcı validation/unsupported job hatası tekrar edilmez. Retry zamanı DB'de `next_run_at` ile tutulur; scheduler due job'ı ve yeni outbox event'ini tek transaction'da oluşturur. Tek bir retry otoritesi olsun: DB scheduler. Aynı iş hatası için ayrıca Spring/RabbitMQ otomatik handler retry açıp denemeleri çarpma. DB erişim hataları ayrı altyapı hatası olarak yönetilir; sıkı requeue döngüsüne izin verme.

Terminal iş hatasında DB'de FAILED ve ayrı `JOB_FAILED` outbox event'i birlikte kaydedilir, terminal hata kuyruğuna yönlendirilir. Bozuk broker mesajları için ayrı quarantine veya broker DLX politikası kullanılabilir; DB job retry ile karıştırma. DLQ ekranı DB başarısız işlerini listeler; broker kuyruğunu yönetim panelinde tüketerek veri yok etmez. Manuel retry yeni job oluşturur ve önceki geçmiş korunur.

## 9. Güvenlik ve operasyon

- Auth gelene kadar Compose portlarını 127.0.0.1'e bind et; public deployment yapma. PostgreSQL dışarı açılmak zorunda değil. RabbitMQ yönetim paneli ve Actuator metrikleri yerel veya yetkili erişimle sınırlandırılsın.
- JWT ile kısa ömürlü erişim tokenı, BCrypt parola hash'i, env üzerinden güçlü secret. Kullanıcı kendisini ADMIN yapamaz. Admin ataması kontrollü demo bootstrap veya yönetim işlemi ile yapılır. Refresh token ve API key sonraki geliştirmeler olabilir.
- Her job/stats/attempt sorgusunda sahiplik kontrolü; yalnız admin global worker/metrik görünümü. Auth olmadan iş gönderilememeli. CORS açık wildcard değil, belirli frontend origin. Bearer token saklama stratejisini ve XSS riskini açıkça belgele; production deployment varsa HTTPS ve ayrıca hardening gerekir.
- Request size, payload tipleri, queue concurrency/prefetch, zaman aşımı, pagination, retry ve hata mesajı sınırları. İsteğe bağlı Redis rate limiting ancak güvenli şekilde anahtar bazında uygulanır.
- Secret, gerçek kişisel veri, şirket kodu/modeli veya şirket ağ adresleri repo'ya konmaz. `.env`, `target/`, `node_modules/`, IDE dosyaları ve local data gitignore'a alınır. `.env.example` yalnız örnek değerler içerir.
- Loglarda `jobId`, `eventId`, `workerId`, `attempt`, `traceId` kullan; kullanıcı payload ve token'larını yazma. Metrics tag olarak her job ID'yi kullanma (yüksek cardinality).

## 10. Yönetim paneli

Frontend, çekirdek akış çalıştıktan sonra Vue 3 + TypeScript ile geliştirilir. Önce 2–5 saniyede bir polling; WebSocket/SSE ancak ihtiyaç ortaya çıkarsa.

Dashboard: toplam, bekleyen, çalışan, tamamlanan, başarısız ve retry bekleyen işler; başarı oranı yalnız sonuçlanan SUCCEEDED/FAILED işler üzerinden, tanımı açıkça belirtilerek; ortalama ve p95 işleme süresi; zaman grafikleri.

Jobs: durum ve tür filtresi, tarih aralığı, sayfalama, job ID, deneme sayısı. Job Detail: payload (sahiplik kontrollü), sonuç, durum geçmişi, attempt listesi, hata, zaman bilgisi. Create Job: tipe göre form ve örnek payload. Failed Jobs: başarısız işler ve manuel retry. Workers: admin ekranı, heartbeat, son görülme, aktif/pasif durumu. Login/Register: kullanıcı erişimi. Loading/empty/error durumları, mobil uyumlu sade geliştirici paneli. Grafiklerde gerçek API verisi kullan, sahte performans değeri gösterme.

## 11. Geliştirme yol haritası (ticket bazlı)

Her ticket için: plan → küçük değişiklik → test → diff inceleme → kısa açıklama → commit (kullanıcı onayıyla). Sonraki ticketa otomatik geçme. İlk dört ticket altyapıyı ve ilk demo akışını, sonraki ticketlar güvenilirlik ve portföy özelliklerini tamamlar.

| Ticket / branch | Yapılacak iş | Kabul kriteri |
|---|---|---|
| QF-001 `feature/QF-001-bootstrap` | Git, Maven parent, API/common/worker, Compose DB+RabbitMQ, Actuator, temel CI | JDK/Maven uyumu doğrulandı; wrapper build; servisler ve health kontrolü; env örneği; kurulum README |
| QF-002 `feature/QF-002-job-storage` | Flyway jobs, attempts, outbox tabloları; job entity/DAO ve state modeli | Migration boş DB'de çalışır; repository testleri; restart sonrası kayıt korunur |
| QF-003 `feature/QF-003-job-api` | POST/GET/list/attempts, validation ve hata formatı | POST 202; Location; GET; page/filter; aynı tx içinde outbox; hatalı istek 400 |
| QF-004 `feature/QF-004-outbox-messaging` | Broker topology, outbox relay, confirms/returns, claim/recovery | Broker kapalıyken kabul edilen iş kaybolmaz; broker açılınca event yayınlanır; unroutable test |
| QF-005 `feature/QF-005-worker-execution` | Consumer, handler registry, DEMO_DELAY ve TEXT_STATS, atomik claim, token, manual ack | Görev QUEUED→RUNNING→SUCCEEDED; sonuç API'de; duplicate mesaj ikinci başarılı sonucu oluşturmaz |
| QF-006 `feature/QF-006-retry-dlq` | Attempts, hata sınıflandırması, DB retry scheduler, backoff, terminal hata outbox, quarantine, manuel retry | Geçici hata sonra başarı; kalıcı hata tekrar edilmez; deneme sınırı, DLQ, yeni job ile manuel retry |
| QF-007 `feature/QF-007-worker-recovery` | Lease expiry/recovery, timeout, bounded concurrency/prefetch, worker scale | Worker kill/restart testi; iş lease sonrası toparlanır; stale token update edemez; iki worker işleri paylaşır |
| QF-008 `feature/QF-008-idempotency` | HTTP Idempotency-Key, unique constraint, hash, concurrency testleri | Aynı key+body aynı job; farklı body 409; concurrent submit tek job; broker duplicate ve crash testleri |
| QF-009 `feature/QF-009-csv-handler` | CSV_SUMMARY, validation, örnek veri; opsiyonel bekleyen iş iptali | Deterministik CSV sonucu; bozuk/limit üstü girdi kontrollü hata; iptal eklendiyse race testleri |
| QF-010 `feature/QF-010-security` | Spring Security JWT, user/admin, owner isolation, env secret, CORS | Anonim 401; kullanıcı başkasının işini okuyamaz/yeniden çalıştıramaz; role escalation testi |
| QF-011 `feature/QF-011-dashboard` | Vue paneli, auth, create/list/detail/failed, polling | Gerçek API ile tam job akışı; loading/error; role kontrolü; frontend build |
| QF-012 `feature/QF-012-observability` | Actuator, metrics, worker heartbeat, Prometheus ve Grafana, stats endpoint | İki worker görünür; worker kapanınca pasif olur; job count, latency, backlog ve outbox hata metriği |
| QF-013 `feature/QF-013-integration-tests` | Uçtan uca failure matrix, Testcontainers, test raporu | DB, broker, worker restart senaryoları; concurrent idempotency; auth ve terminal state doğrulaması |
| QF-014 `feature/QF-014-load-testing` | k6, 100/1000 kısa job, 1 ve 2 worker karşılaştırması; ölçüm varsa Redis | Gerçek throughput/p95/başarı oranı ölçümü; ortam ve koşullar belgeli; kabul edilen ve tamamlanan ayrımı |
| QF-015 `feature/QF-015-release` | Tüm servis Dockerfile/Compose, CI, demo script, secret taraması | Temiz clone'dan dokümante komutlarla ayağa kalkar; CI yeşil; host portları güvenli; smoke test |
| QF-016 `feature/QF-016-documentation` | İngilizce README, Mermaid, ADR, OpenAPI, ekran görüntüsü, lisans, v1.0.0 | Kurulum tekrarlanabilir; örnek request; gerçek benchmark; sınırlamalar ve mimari kararlar açık |

Not: QF-004/005 sırasında güvenilir publish ve temel atomik claim eklenir; QF-007 ile crash recovery tamamlanır. QF-007 tamamlanmadan 'fault tolerant' iddiası yapılmaz. Testler QF-001'den itibaren yazılır, QF-013 son kapsamlı doğrulamadır. Redis opsiyoneldir ve gerekiyorsa QF-014 sonrasında ayrı ticket açılır.

**Tahmini çalışma planı:** Günde 2 saat ile çekirdek demo için yaklaşık 1–2 hafta; güvenilir MVP için 3–4 hafta; panel, kapsamlı test, güvenlik ve dokümantasyon dahil güçlü portföy sürümü için toplam 5–8 hafta. Bunlar hedef tahminidir; öğrenme, hata ayıklama ve ortam kurulumuna göre değişir. Codex kodu hızlı üretebilir ancak gerçek test ve kod incelemesinin yerini tutmaz.

## 12. Test ve demo senaryoları

Unit: handler sonucu, retry sınıflandırma, backoff, validation, state transition, request hash. Integration: PostgreSQL/Flyway, API, gerçek RabbitMQ, outbox, consumer, ack, duplicate, security. Uçtan uca: API+worker+DB+broker akışı. Testcontainers için Docker gerekir; çalıştırılamayan testleri başarılı olarak raporlama.

| Senaryo | Beklenen sonuç |
|---|---|
| Normal TEXT_STATS | 202, sonra SUCCEEDED ve doğru sonuç |
| Broker kapalıyken POST | Job ve outbox kalıcı; açıldığında işlenir |
| Publisher confirm sonrası relay çökmesi | Olası duplicate, kalıcı sonuç korunur |
| Aynı message iki kez | Birden fazla başarılı state update oluşmaz |
| Worker işlem sırasında kill | Lease expiry sonrası retry veya terminal FAILED; job sonsuz RUNNING kalmaz |
| Eski worker geç sonuç yazar | Fencing token nedeniyle reddedilir |
| Handler geçici hata | Ayarlı backoff ve attempt sayısı |
| Handler kalıcı hata | Tek deneme, FAILED, terminal event |
| Sınır dolana kadar hata | En fazla maxAttempts, terminal hata kuyruğu |
| Aynı idempotency key eşzamanlı | Tek job, tutarlı response |
| Başka kullanıcının job ID'si | İçerik sızmaz; 404 |
| 2 worker, 100/1000 iş | İş dağılımı ve tamamlanma doğrulanır |

k6: submit API p50/p95/p99, kabul edilen job/s, başarılı biten job/s ve toplam wall-clock süreyi ayrı raporla. Tamamlanma için polling veya ayrı script; timeout içinde tamamlanmayanları ayrıca say. Tek ve iki worker'ı aynı job tipi, concurrency ve donanım koşullarında kıyasla. Sayıları önceden uydurma. Test laptopu/CPU/RAM, sürümler, veri boyutu, concurrency ve sample sayısını yaz. 10.000 job opsiyonel stres testi; ilk demo için şart değil.

## 13. GitHub ve Codex çalışma kuralları

Repo `main` her zaman çalışabilir durumda tutulur. Küçük feature branch'ler, okunabilir İngilizce commit mesajları: `feat: bootstrap Maven modules`, `feat: add durable job outbox`, `test: verify recovery after worker crash`. Pull request açıklamasında ne değişti, neden, testler ve bilinen sınırlamalar. Commit/push, destructive migration, reset, dosya silme, gerçek credentials ve external deployment için açık kullanıcı onayı al. Kullanıcı değişikliklerini revert etme.

`AGENTS.md` kökte oluşturulsun; kısa, kalıcı çalışma kurallarını içersin ve bu `PROJECT_SPEC.md` dosyasına referans versin. Codex her görevde ilgili ticket'ın kapsamını okusun. Kod ve repo dokümantasyonu İngilizce; kullanıcıya açıklamalar Türkçe. Gereksiz abstraction, framework veya library ekleme. Testleri atlayarak, assertion gevşeterek ya da mock ile gerçek entegrasyon hatalarını gizleyerek başarı gösterme. Yapılmamış özelliği README'ye tamamlanmış gibi yazma.

Her ticket sonunda Codex raporu:
- Değişen dosyalar ve nedenleri.
- Çalıştırılan komutlar ve gerçek çıkış durumu.
- Test edilen senaryolar, çalıştırılamayan testler ve blocker'lar.
- Önemli mimari kararlar ve kalan riskler.
- Kullanıcının manuel doğrulaması için 2–5 komut.
- Backend kavramlarının kısa Türkçe açıklaması (mülakat hazırlığı için).
- İngilizce commit mesajı önerisi; kendiliğinden push yok.

Her ticket sonrasında `git status`, `git diff` ve ilgili test çıktısı kullanıcı tarafından kontrol edilir. Bir sonraki aşamaya yalnız önceki kabul kriterleri sağlanınca geçilir. Yerel dev ortamı Windows/PowerShell ile uyumlu anlatılır; wrapper komutu Windows'ta `./mvnw.cmd verify`, Unix'te `./mvnw verify`.

## 14. GitHub README içeriği

İngilizce: overview, problem statement, implemented features, architecture (Mermaid), tech stack, prerequisites, quick start, API examples, job lifecycle, failure handling, test commands, benchmark methodology/results, screenshots, known limitations, roadmap, license. CI badge yalnız workflow gerçekten varsa. Kullanıcı isterse MIT lisansı; lisans tercihini kendisi doğrulamalı. `docs/adr/` içinde shared DB, transactional outbox, at-least-once, retry scheduler ve auth kararları. `docs/benchmarks/` içine gerçek ölçümler. `v1.0.0` release yalnız tamamlanınca.

## 15. Codex'e verilecek ilk görev

Bu dosyayı boş `queueforge` repo köküne `PROJECT_SPEC.md` adıyla koy. Codex'e şu görev verilir:

> PROJECT_SPEC.md dosyasını tamamını oku. Bu projeyi ticket bazlı geliştireceğiz. Yalnız QF-001 Bootstrap görevini uygula. Önce mevcut klasör ve Git durumunu incele; Java, Maven ve Docker sürümlerini kontrol et. Güncel desteklenen Spring Boot sürümü ile Java 21, Maven ve gerekli starter uyumunu doğrula, seçim gerekçesini yaz. Kısa uygulama planı çıkar, sonra Maven multi-module iskeletini (common, api, worker), Maven Wrapper, PostgreSQL ve RabbitMQ için yerel Compose, minimum Actuator health yapılandırması, .gitignore, .env.example, kısa AGENTS.md ve başlangıç README'sini oluştur. Uygunsa temel GitHub Actions build/test workflow'u ekle. Secret kullanma; portları localhost ile sınırla. Business logic, job tabloları, JWT, Redis ve frontend yazma. Docker veya JDK yoksa kendiliğinden sistem ayarı değiştirme, kurulumu raporla. Wrapper build/test ve Compose/health kontrolü yapılabiliyorsa çalıştır; yapılamayanı açıkça belirt. Değişiklikleri, doğrulama komutlarını, kararları ve blocker'ları Türkçe açıkla. Commit veya push yapma. QF-002'ye geçme.

Sonraki ticket için örnek görev:

> AGENTS.md ve PROJECT_SPEC.md dosyalarını oku. QF-001'in kabul kriterlerinin sağlandığını doğrula. Yalnız QF-002'yi uygula. İlgisiz dosyaları değiştirme. İlgili testleri çalıştır, gerçek sonuçları ve manuel doğrulama komutlarını bildir. Commit/push yapma ve QF-003'e geçme.

## 16. Resmi teknik referanslar

- Spring Boot system requirements: https://docs.spring.io/spring-boot/system-requirements.html
- RabbitMQ reliability: https://www.rabbitmq.com/docs/reliability
- RabbitMQ publisher confirms / consumer acknowledgements: https://www.rabbitmq.com/docs/confirms
- RabbitMQ dead-letter exchanges: https://www.rabbitmq.com/docs/dlx
- PostgreSQL SELECT locking: https://www.postgresql.org/docs/current/sql-select.html
- Codex AGENTS.md: https://learn.chatgpt.com/docs/agent-configuration/agents-md

Bu doküman bir geliştirme şartnamesidir, çalışan uygulama veya test edilmiş implementasyon değildir. Teknik tasarım ve sürüm seçimleri geliştirme sırasında test ve uyumlulukla doğrulanacaktır.
