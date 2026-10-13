# Oturum notları

## Durum — 2026-10-13

**Aşama 1, 2, 3 ve 4 tamamlandı.** Sırada Aşama 5 (benchmark, CI, Godoc ve portfolyo parlatma) var.

### Aşama 4 — tamamlananlar ve kararlar

- `admin.go`: Stats, ListJobs (queue/state filtreleri, descending ID cursor,
  varsayılan 50/max 100), JobErrors, Retry ve Discard. Dashboard ve CLI aynı API.
- Retry yalnız standalone retryable/discarded/cancelled işleri available yapar;
  attempt/error geçmişini sıfırlamak yerine korur. Limit dolmuşsa bir ek deneme
  verir. Running/completed ve workflow/compensation işleri yeniden açılamaz;
  saga tüketilmiş sonucu tekrar açmak tutarlılığı bozardı.
- Discard pending/running işi terminal yapar, lease'i kaldırır. Eski heartbeat
  ve finish reddedilir; workflow reconciliation hata/telafi yolunu sürdürür.
  Terminal discard geçiş hatasıdır; mevcut Cancel idempotent semantiğini korur.
  Row lock'lar admin/worker yarışlarını serialize eder. Yeni migration gerekmedi.
- `metrics.go`: Prometheus client_golang v1.25.0, global yerine özel registry.
  Config.Metrics isteğe bağlı. Histogram handler/input yükleme/lease supervision
  süresini ölçer; outcome sayacı yalnız commit edilmiş worker sonuçlarını sayar.
  Retry sayacı attempt>1 claim'lerinde artar (manual/rescue dahil).
- Queue gauge scrape sırasında Postgres GROUP BY ile schema genelinde sayılır;
  boş durumlar 0, DB hatasında scrape 500, sorgu timeout 5 sn. Instance gauge'ları
  toplanmamalı (max veya tek endpoint). Sayaçlar process restart'ta sıfırlanır;
  DB commit/metric artışı atomik değildir. PromQL örnekleri README'de.
- `dashboard.go`, `dashboard/`: html/template + yerel gömülü htmx 2.0.8/CSS;
  CDN gerekmez. Kuyruklar, filtreli/paginated işler, 5 sn yenileme, args/output,
  timestamps/lease/workflow ve error history; uygun durumlarda retry/cancel/discard.
  Formlar JS olmadan da çalışır. Template escaping, CSRF token, Go
  CrossOriginProtection, CSP ve no-store. HTMX-LICENSE kaynakla birlikte eklendi.
- `server.go`: ServeDashboard, / ve /metrics; HTTP timeout/graceful shutdown.
  Dashboard özel kök mux/host bekler. Auth uygulama/reverse proxy sorumluluğunda;
  CLI default listen 127.0.0.1:8080. İnternete açmadan auth/TLS gerekir.
- `cmd/conveyor`: migrate, stats, job, retry, cancel, discard, serve.
  DATABASE_URL/search_path, JSON çıktı, geçersiz komut/ID ve DB/geçiş hatasında
  nonzero exit. Bayraklar komuttan önce. Serve migration/worker başlatmaz;
  yalnız queue gauge sunar. Worker metrikleri kendi process'inden scrape edilmeli.
- `examples/monitor`: worker + dashboard + metrikler; 3 email simülasyonu,
  başarı/retry/discard. -check gerçek HTTP endpoint'lerini doğrular ve çıkar.
- River retry, Oban telemetry, Que, Sidekiq metrics tasarımları incelendi;
  kod kopyalanmadı. README ilham farkları, admin semantiği ve sınırlarla genişletildi.

### Aşama 4 — doğrulama kanıtı (2026-10-13)

Agent WSL Ubuntu + Docker üzerinde `scripts/verify.sh` çalıştırdı:

- Go 1.27.2 linux/amd64; `go vet ./...` başarılı.
- `go test -race -count=1 -v ./...`: **41 PASS**, 33 gerçek Postgres testi,
  8 unit test; skip yok. `ok conveyor 12.277s`, CLI `1.376s`.
- Yeni testler: retry limit/history koruma, geçersiz/missing geçişler,
  running discard sonrası eski finish/heartbeat reddi, workflow retry reddi ve
  reconciliation, cursor sayfalama, filter validation, HTML escaping,
  gömülü CSS/htmx, CSRF/cross-origin reddi, 303/409 HTTP aksiyonları,
  worker outcome/retry/histogram ve boş queue gauge, DB hatasında scrape 500.
- CLI testleri ayrı schema'da migrate idempotency, job/stats JSON,
  cancel/retry/discard/retry ve geçersiz argümanları doğruladı.
- Basic: job=58 completed/1, job=59 completed/2, job=60 discarded/3.
- Order: workflow=7 completed / paid=true reserved=true shipped=true;
  workflow=8 compensated / paid=false reserved=false shipped=false.
- Monitor -check: dashboard, job detail, yerel htmx ve /metrics HTTP 200;
  **PASS 2 completed, 1 discarded, 1 retry** (jobs 69..71).
- CLI migrate/stats başarılı; verify script tüm bu kontrolleri içeriyor.

Çalıştırma (DATABASE_URL ayarlı):

```powershell
go run ./examples/monitor
go run ./cmd/conveyor -addr 127.0.0.1:8080 serve
wsl -d Ubuntu -- bash /mnt/d/Personal/conveyor/scripts/verify.sh
```

İlk iki komut aynı portu kullandığından ayrı ayrı çalıştırılır. Monitor worker
da başlatır; CLI serve mevcut kuyruğu incelemek içindir.

### Sonraki oturum — Aşama 5

1. Throughput ve p50/p99 benchmark; worker sayıları, ölçüm yöntemi/hardware.
2. GitHub Actions Postgres service ile vet/race (skip olmadan).
3. Godoc örnekleri; README mimari/state/ölçüm sonuçlarının son düzeni.
4. Sınırlar: kalıcı zaman serisi, ayrı successful-attempt ledger'ı ve workflow
   manual restart yok. Queue gauge büyük geçmişlerde tam tablo tarar; scrape
   aralığı ölçeğe göre seçilmeli. CSRF auth değildir; varsayılan localhost.
5. Windows race ortamı için WSL/Docker kullanımı sürüyor. Sandbox süreç hatasında
   izinli sandbox dışı komutlar kullanıldı; global git safe.directory değiştirilmedi.

### Aşama 3 — tamamlananlar ve kararlar

- `periodic.go`: UpsertPeriodic / RemovePeriodic, kalıcı schedule cursor'ı,
  robfig/cron v3.0.1 parsing (5 alan, descriptor, varsayılan UTC, CRON_TZ).
- Scheduler ayrı bağlantıda session advisory lock ile lider seçer. Lock scope'u
  gerçek periodic tablo OID'sidir; farklı search_path ön ekleri aynı tabloya
  yönelirse de tek lider vardır. Scheduling transaction'ı lock'u tutan bağlantıda
  çalışır; disconnect sonrası eski lider yazamaz. Diğer instance devralır.
- In-memory takvim yerine kalıcı next_run_at; occurrence işi + cursor tek
  transaction. Kalıcı unique slot key replay'i engeller. Kesintide catch-up:
  tick başına 32 schedule, schedule başına 100 occurrence; tick aralığı 1 sn.
- Her Run instance'ı LISTEN ve scheduler için pool dışında toplam 2 bağlantı
  kullanır. Session advisory lock nedeniyle transaction-pooling proxy uygun değil.
- `workflow.go`: StartWorkflow / StartWorkflowTx / GetWorkflow, Sequence ve
  DependsOn ile DAG. Topolojik doğrulama; 1..1000 adım sınırı.
- RegisterStep[T,O] typed output üretir; Job.Output completion ile aynı tx'de
  yazılır. DependencyOutput[T] doğrudan bağımlılıkların committed çıktısını okur.
  Normal Register çıktısı null; compensation kendi başarılı adımının çıktısını
  da alır. JSON encoding hatası retry sebebidir.
- Workflow ilerlemesi row lock + SKIP LOCKED ile birden çok instance'ta güvenli.
  Sonuç commit'i sonrası yeni adım yaratılmadan crash olursa reconciliation devam
  eder. Yeni job ve step bağlantısı aynı transaction'dır; orphan job oluşmaz.
- Kalıcı hata/Cancel ileri yolu durdurur; queued forward işleri iptal edilir,
  running dallar sonuçlanana kadar telafi başlamaz. Geç başarılı dal telafi edilir.
- Saga, completed adımları ters topolojik sırada tek tek telafi eder. Parallel
  telafi yerine dependency sırası seçildi. Telafi normal lease/retry semantiğinde
  çalışır; limitte compensation_failed görünür kalır, otomatik baştan başlamaz.
- Maintenance en son kontrol zamanına göre döner; 32'den fazla stalled workflow
  yeni workflow'u aç bırakmaz. Workflow cancellation için job index'i eklendi.
- Migration'lar: 003 orchestration, 004 maintenance fairness, 005 workflow-job
  index. Geliştirmede uygulanmış migration değiştirilmedi; takip eden migration
  eklendi. İlk iki migration da değişmedi.
- `examples/order/main.go`: actual DB business state üzerinden payment → stock
  → shipping; shipping başarısızsa stock release → refund. İşler ve sipariş
  StartWorkflowTx ile birlikte commit edilir. Örnek her iki sonucu assert eder.
- `scripts/verify.sh` artık order örneğini de çalıştırır; README API, liderlik,
  catch-up, workflow diyagramı ve saga sınırlamalarıyla güncellendi.

### Aşama 3 — doğrulama kanıtı (2026-10-13)

WSL Ubuntu + Docker'da agent çalıştırdı:

- `go vet ./...`: başarılı.
- `go test -race -count=1 -v ./...`: **36 PASS**, 29 gerçek Postgres entegrasyon
  testi + 7 unit test, skip yok; son koşu `ok conveyor 9.980s`.
- Lideri pg_terminate_backend ile düşürme ve canlı scheduler takeover, aynı
  tabloya farklı search_path ile tek lider, catch-up/replay ve cursor rollback.
- Workflow transaction rollback, sequence/output, iki client ile parallel DAG
  join, ters saga/retry, compensation failure, geç tamamlanan parallel dal,
  crash sonrası reconciliation, fairness ve adım metadata yazımı hatasında
  orphan job oluşmamasını doğrulayan testler.
- Basic örnek: job=44 completed/1, job=45 completed/2, job=46 discarded/3.
- Order örnek: workflow=5 completed / paid=true reserved=true shipped=true;
  workflow=6 compensated / paid=false reserved=false shipped=false.
- Queue sonucuna output eklenmesi sonrası 100.000 job çökme testi tekrarlandı:
  **PASS jobs=100000 effects=100000 lost=0 retried_jobs=240
  repeated_effect_jobs=28 lease_expiries=240 duration=46.307s**.
  4 process x 16 handler, 20 kill/restart, seed=42. Başarılı schema temizlendi.
  Sonraki leader OID/index değişiklikleri final vet/race ile doğrulandı.

Tekrar doğrulama:

```powershell
wsl -d Ubuntu -- bash /mnt/d/Personal/conveyor/scripts/verify.sh
wsl -d Ubuntu -- bash /mnt/d/Personal/conveyor/scripts/crashtest.sh -jobs 100000 -workers 4 -concurrency 16 -kills 20 -seed 42
```

### Aşama 3 sınırları / önemli dosyalar

- Saga completed olmayan adımın kısmi yan etkilerini otomatik geri alamaz;
  failing handler kendi kısmi etkisini temizlemeli. Compensation belirtilmeyen
  adım geri alınmaz. Forward ve compensation idempotent olmalı; exactly-once yok.
- Context'i dinlemeyen, lease'i kaybolmuş handler geç dış yan etki üretebilir.
  Kuyruk fencing'i dış servisi korumaz. Bu README'de açıklandı.
- Compensated, tanımlanmış telafilerin bitmesi demektir. CompensationFailed
  inceleme gerektirir; bu aşamada workflow'yu elle yeniden başlatma API'si yok.
- Schedule catch-up birikmiş iş yükü yaratabilir; occurrences birbirini beklemez.
- `periodic.go`, `periodic_test.go`, `workflow.go`, `workflow_test.go`,
  `examples/order/main.go`, `migrations/003_orchestration.sql`,
  `migrations/004_workflow_fairness.sql`, `migrations/005_workflow_jobs_index.sql`.
- Yükseltmede worker'ları durdurup Migrate çalıştırın; bütün instance'lar aynı
  handler/output sözleşmesini kullanmalı.

### Aşama 3 sonundaki plan (Aşama 4 maddeleri artık tamamlandı)

1. Prometheus: queue depth, handler duration, success/failure, retries.
2. Go html/template + htmx dashboard: listeler, detaylar, retry/cancel/discard.
3. CLI: migrate, stats, retry vb.; admin aksiyonlarında lease/workflow güvenliği.
4. Aşama 5: hardware/metotla benchmark, CI Postgres + vet/race, Godoc örnekleri.

## Aşama 2 geçmiş kaydı

### Aşama 2 — tamamlananlar ve kararlar

- `migrations/002_durability.sql`: lease, unique constraint, scheduled/lease
  index'leri ve transaction sonrası bildirim trigger'ı. 001 değiştirilmedi.
- Claim lease alır; heartbeat yalnız halen geçerli lease'i yeniler. Sonuç yazımı
  attempt + state + lease geçerliliğiyle korunur (`ErrLeaseLost`).
- Rescuer, dolmuş lease'i retryable (hemen yeniden alınabilir) veya limitte
  discarded yapar; hata geçmişini aynı statement içinde kaydeder. Birden fazla
  instance SKIP LOCKED ile bakım yapabilir. Handler hataları mevcut backoff +
  jitter politikasını kullanır.
- Normal drain boyunca heartbeat sürer; timeout sonrası durur. Context'i
  dinlemeyen eski handler yeni denemenin sonucunu değiştiremez, fakat dış yan
  etki üretebilir. Idempotency gereksinimi sürer.
- Dedicated LISTEN bağlantısı pool slotu tüketmez; reconnect sonrasında kuyruğu
  uyandırır. Polling bağlantı kopukken de çalışır. Bildirim payload'ı boş;
  aynı DB'deki farklı schema'lar birbirini gereksiz uyandırabilir, veri karışmaz.
- EnqueueOptions.RunAt: gelecekteyse scheduled, bakım döngüsü available yapar.
- EnqueueOptions.UniqueKey: kind + queue kapsamında kalıcı deduplication.
  Aktif durumlara özgü partial index yerine tamamlanmış işin tekrar eklenmesini
  de engelleyen unique constraint seçildi. Satır silinene kadar anahtar tutulur;
  çatışma mevcut işi ve ilk seçeneklerini döndürür. EnqueueTx ile de çalışır.
- Client.Cancel: terminal durumları korur, pending/running işi cancelled yapar;
  çalışan handler sonraki heartbeat'te context iptalini görür.
- `examples/crashtest/main.go`, `scripts/crashtest.sh`: gerçek OS worker
  process'lerini Kill ile öldürüp tekrar başlatan izole-schema testi. COPY ile
  yükleme, idempotent yan etki tablosu, attempt ledger'ı ve içerik doğrulaması.
- `.gitattributes` shell scriptlerinin checkout sırasında LF kalmasını sağlar.

### Aşama 2 — doğrulama kanıtı

Agent 2026-10-13 tarihinde WSL Ubuntu + Docker üzerinden çalıştırdı:

- `scripts/verify.sh`: `go vet ./...` ve
  `go test -race -count=1 -v ./...` başarılı. 19 gerçek Postgres entegrasyon
  testi + 4 unit test PASS, skip yok; `ok conveyor 4.279s`.
- Örnek: job=13 completed/1, job=14 completed/2, job=15 discarded/3.
- Testler lease rescue/limit, eşzamanlı rescuer, eski attempt heartbeat/sonuç
  reddi, heartbeat yenileme, uzak client iptali, lease kaybında context iptali,
  context dinlemeyen eski handler, unique enqueue yarışı/rollback, scheduled
  işler, commit/rollback bildirimi, listener bağlantısını pg_terminate_backend
  ile kesme, polling fallback ve yeniden bağlanmayı doğruluyor.

Çökme testi komutu:

```powershell
wsl -d Ubuntu -- bash /mnt/d/Personal/conveyor/scripts/crashtest.sh -jobs 100000 -workers 4 -concurrency 16 -kills 20 -seed 42
```

Sonuç: **PASS jobs=100000 effects=100000 lost=0 retried_jobs=252
repeated_effect_jobs=35 lease_expiries=252 duration=43.378s**.

4 process x 16 handler; 20 rastgele kill/restart; lease=2 sn, heartbeat=400 ms,
rescue=100 ms, max_attempts=1000. Yan etki commit'i sonrası queue sonucu öncesi
5 ms kasıtlı crash penceresi. 252 iş yeniden denendi; 35 işin yan etkisi tekrar
denense de job ID unique anahtarı ikinci kaydı engelledi. Bütün işlerin completed
olması, bütün yan etkilerin varlığı ve argümanlarla eşleşmesi kontrol edildi.
Başarılı koşunun schema'sı temizlendi. Bu bir throughput benchmark'ı veya dış
servis exactly-once kanıtı değildir; seed process zamanlamasını sabitlemez.

İlk harness denemesinde COPY listesinde queue eksikti; düzeltildi. Bu başarısız
hazırlık koşusunun boş `conveyor_crash_1791907477426503163` schema'sı inceleme
politikası gereği yerel DB'de korundu. Container Git ownership hatası için
crash scriptinde yalnız `go build -buildvcs=false` kullanıldı.

### Aşama 2 sonundaki plan (Aşama 3 maddeleri artık tamamlandı)

1. Aşama 3: cron ifadeleri + advisory lock ile tek lider scheduling.
2. Önce sıralı workflow, çıktı aktarımı ve saga telafisi; sonra DAG.
3. Ödeme → stok → kargo ve hata telafisi örneği/testleri.
4. Sonrasında metrik/dashboard/CLI, benchmark, CI ve Godoc örnekleri.

Yeni önemli dosyalar: `durability.go`, `durability_test.go`,
`migrations/002_durability.sql`, `examples/crashtest/main.go`,
`scripts/crashtest.sh`. README API ve durum diyagramları güncellendi.

Yükseltme: eski worker'ları durdurup Migrate çalıştırın; 002 eski running işlere
dolmuş lease atar. Eski/yeni worker sürümleri birlikte çalıştırılmamalı.

## Aşama 1 geçmiş kaydı

### Tamamlananlar

- pgx/v5 pool, embed migration ve eşzamanlı migration için transaction advisory lock.
- Enqueue / EnqueueTx; caller'ın transaction'ı ile atomik iş ekleme.
- Generic Register / TypedJob ile tip güvenli handler kaydı.
- Atomik SKIP LOCKED claim; kuyruk başına client bazında concurrency ve öncelik.
- Exponential backoff + equal jitter, deneme limiti, discard ve kalıcı hata geçmişi.
- Panic yakalama, graceful shutdown ve timeout; sonuç ve hata kaydının atomikliği.
- Docker Compose, örnek program, unit ve izole schema kullanan Postgres entegrasyon testleri.
- README'de API, garantiler/sınırlamalar, diyagramlar ve ilham kaynakları.

### Doğrulama kanıtı

Kullanıcının 2026-10-13 tarihinde WSL Ubuntu'da `scripts/verify.sh` çalıştırıp
paylaştığı terminal çıktısı esas alınmıştır; bu oturumda agent testleri yeniden
çalıştırmadı. Script `set -euo pipefail` ve `&&` zinciriyle aşağıdakileri çalıştırır:

1. `docker compose up -d --wait`: Postgres container healthy.
2. Go Docker container: `go version go1.27.2 linux/amd64`.
3. `go vet ./...`: başarılı (ardından testler başladı).
4. `go test -race -count=1 -v ./...`: başarılı; 10 Postgres entegrasyon testi ve
   4 unit test PASS, skip yok; `ok conveyor 2.515s`.
5. `go run ./examples/basic`: job=4 completed/1 deneme,
   job=5 completed/2 deneme, job=6 discarded/3 deneme.

Tekrar çalıştırma (Windows PowerShell):

```powershell
wsl -d Ubuntu -- bash /mnt/d/Personal/conveyor/scripts/verify.sh
```

### Önemli dosyalar

- `client.go`: enqueue, claim, sonuç kaydı, worker havuzu ve shutdown.
- `job.go`: public job tipleri ve generic worker kaydı.
- `migrate.go`, `migrations/001_core.sql`: migration ve şema.
- `integration_test.go`, `job_test.go`: entegrasyon ve unit testleri.
- `examples/basic/main.go`: başarı / retry / discard örneği.
- `scripts/verify.sh`, `docker-compose.yaml`: gerçek Postgres ile doğrulama ortamı.

### Aşama 1 sırasındaki sınırlar ve ortam

- Lease/heartbeat/rescuer yok: crash sonrası running işler otomatik kurtarılmaz.
  Tam crash dayanıklılığı ve at-least-once teslim Aşama 2 ile tamamlanacak.
- Concurrency sınırı client başınadır; instance'lar arasında global değildir.
- Unique jobs, scheduled enqueue ve kullanıcı iptali API'si henüz yok.
- Windows GCC 6.3/32-bit nedeniyle race doğrulaması WSL + Go Docker container ile
  yapılıyor. Postgres geliştirme portu 55432; DATABASE_URL scriptte veriliyor.
- Sandbox komut başlatma `helper_unknown_error: setup refresh had errors` ile
  başarısız oldu; salt okunur incelemeler izinli sandbox dışı komutla yapıldı.
- Sandbox dışında git ownership uyarısı için yalnız komut bazında
  `git -c safe.directory=D:/Personal/conveyor ...` kullanıldı; global ayar değişmedi.

### Aşama 1 sonundaki plan (Aşama 2 maddeleri artık tamamlandı)

1. Aşama 2: lease, heartbeat, rescuer ve eski denemenin sonuç yazmasını engelleme.
2. LISTEN/NOTIFY + polling, unique jobs, run_at ile zamanlama, çalışan işin iptali.
3. Tekrarlanabilir process kill/restart çökme testi; kayıp iş ve idempotent yan
   etki doğrulaması, birden fazla denenen iş sayısını raporlama.
4. Ardından cron/workflow, metrik/dashboard/CLI, benchmark ve CI aşamaları.
