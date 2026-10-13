# conveyor — Postgres tabanlı dayanıklı iş kuyruğu ve workflow motoru (Go)

> Bu dosya projenin tek kaynak belgesidir. Her oturumda önce bunu, sonra (varsa) `NOTES.md`'yi oku ve kaldığın yerden devam et.

## Amaç
Go uygulamalarının arka plan işlerini (e-posta gönderme, rapor hazırlama, dış servis çağrıları vb.) **Postgres üzerinde** güvenilir şekilde çalıştıran bir kütüphane. Ek olarak bir CLI ve bir dashboard.

Bu bir **portfolyo projesi.** Kullanıcı remote Go backend/platform işi arıyor. Proje mülakatlarda konuşulacak konuları somut olarak göstermeli: concurrency, hata toleransı, Postgres kilitleme, "bir iş iki kez çalışırsa ne olur?". Bu yüzden şu üçü öncelikli: doğruluk, testler ve ölçülebilir kanıt (benchmark, çökme testi).

Proje ileride kullanıcının diğer projelerinde kullanılacak: `jobradar` (periyodik ilan toplama) ve `GoJobist` (bildirimler ve e-postalar; Postgres + sqlc kullanıyor). Public API bu kullanımları düşünerek tasarlanmalı.

## Çalışma şekli
- Kodu agent yazar. Kullanıcı kod yazmaz, ama kararlara hakim olmak istiyor.
- Her aşamanın sonunda kullanıcıya **Türkçe ve kısa** bir özet ver: ne yapıldı, hangi tasarım kararları alındı ve neden (alternatifleriyle birlikte), nasıl çalıştırılır ve test edilir.
- Mimariyi değiştiren ya da maliyet getiren bir karar gerekirse önce sor.
- Token tasarrufu önemli. Her aşamanın sonunda `NOTES.md`'yi güncelle (ne bitti, ne kaldı, önemli dosyalar, bilinen sorunlar). Böylece sonraki oturum projeyi baştan keşfetmek zorunda kalmaz.
- Proje henüz git repo değilse `git init` yap. Commit'ler küçük ve anlamlı olsun. Push yalnızca kullanıcı isterse.
- "Bitti" demeden önce şunlar geçmeli: `go vet ./...`, `go test -race ./...` (Postgres gerektiren testler dahil).

## Ortam notları
- Kullanıcı Windows kullanıyor. Postgres için `docker-compose.yaml` sağla. Testler `DATABASE_URL` ortam değişkenini kullansın; değişken yoksa entegrasyon testleri net bir mesajla atlansın.
- Sandbox içinde Docker'a ya da ağa erişemezsen kullanıcıdan şunları iste: `docker compose up -d` çalıştırması ya da bağımlılıkları (`go mod download`) indirmesi. Sorunu sessizce atlatmaya çalışma.

## Teknik kararlar
| Konu | Karar |
|---|---|
| Dil | Go (güncel kararlı sürüm). Job argümanları için generics ile tip güvenli API. |
| Veritabanı | Postgres. Sürücü olarak `pgx/v5` (`pgxpool`). Migration'lar `embed` ile gömülü, kütüphane bir `Migrate()` fonksiyonu sunar. |
| İş alma | `SELECT ... FOR UPDATE SKIP LOCKED` |
| Uyandırma | `LISTEN/NOTIFY` ile düşük gecikme, kaçırılan bildirimler için yedek olarak polling |
| Log | `log/slog` |
| Metrik | Prometheus (`/metrics`) |
| Dashboard | Go `html/template` + htmx, gömülü statik dosyalar. React yok. |

Kod yazmadan önce benzer projelerin tasarımına göz at: River (Go), Oban (Elixir), Que (Ruby), Sidekiq. **Kod kopyalama.** README'de ilham kaynaklarını belirt ve farkları açıkla.

## Temel semantik (dikkatle uygula ve test et)
- **Teslim garantisi:** "At-least-once." Sistem işi en az bir kez çalıştırır. "Exactly-once"ı nerede garanti edemediğimizi README'de dürüstçe açıkla.
- **İş durumları:** `scheduled`, `available`, `running`, `retryable`, `completed`, `cancelled`, `discarded`. Geçişleri bir state diyagramıyla dokümante et.
- **Lease ve heartbeat:** Çalışan iş, süresi dolan bir lease tutar ve worker heartbeat ile yeniler. Lease'i dolan işler bir "rescuer" tarafından tekrar `retryable` yapılır (çöken worker senaryosu).
- **Retry:** Exponential backoff ve jitter. İş başına `max_attempts`. Limit aşılırsa `discarded`. Her denemenin hatası saklanır.
- **Transactional enqueue:** Kullanıcının kendi `pgx.Tx`'i içinde iş kuyruğa atılabilmeli. "Sipariş kaydı ve e-posta işi ya birlikte commit olur ya hiçbiri" garantisi verir. Postgres kullanmanın en büyük avantajı bu, öne çıkar.
- **Unique jobs:** Aynı anahtarla tekrar kuyruğa atılan iş çoğaltılmaz (idempotency).
- **Kuyruklar ve öncelik:** Birden fazla isimli kuyruk, kuyruk başına concurrency limiti ve öncelik.
- **Graceful shutdown:** Context iptal edilince yeni iş alınmaz, çalışanlar bitirilir (bir zaman aşımına kadar). Bitmeyenler güvenle bırakılır.
- **İptal:** Çalışan bir işi iptal etme (worker context'i üzerinden).

## Aşamalar
Her aşamanın sonunda kütüphane **kullanılabilir** olmalı.

1. **Çekirdek kuyruk**
   - Şema ve migration'lar, `Client` (enqueue, transactional enqueue), tip güvenli worker kaydı.
   - Worker havuzu: `SKIP LOCKED` ile iş alma, kuyruk başına concurrency, graceful shutdown.
   - Retry/backoff, `max_attempts`, discard.
   - Bir `examples/` programı.
   - Unit testler ve gerçek Postgres'e karşı entegrasyon testleri.
   - **Bitti:** Örnek program işleri kuyruğa atıyor, worker'lar işliyor, başarısız işler tekrar deneniyor. Testler `-race` ile geçiyor.

2. **Dayanıklılık**
   - Lease, heartbeat ve rescuer. `LISTEN/NOTIFY`. Unique jobs. Zamanlanmış işler (`run_at`). İptal.
   - **Çökme testi:** Çok sayıda iş (ör. 100.000) kuyruğa atılır. Worker process'leri rastgele öldürülüp yeniden başlatılır. Sonunda **hiçbir işin kaybolmadığı** doğrulanır. Ayrıca idempotent bir yan etki tablosuyla "etkin olarak bir kez" sonucu doğrulanır ve kaç işin birden fazla denendiği raporlanır.
   - **Bitti:** Çökme testi tekrarlanabilir bir komutla çalışıyor ve sonuçları `NOTES.md`'de kayıtlı.

3. **Cron ve workflow**
   - Periyodik işler (cron ifadesi). Birden fazla instance çalışsa bile tek bir lider zamanlasın: Postgres advisory lock ile lider seçimi.
   - Workflow: Adımlar ve bağımlılıklar (DAG). Bir adımın çıktısı sonraki adıma girdi olabilir. Hata durumunda telafi adımları (saga). Önce basit sıralı akışla başla, sonra DAG'a genişlet.
   - **Bitti:** Örnek bir sipariş workflow'u (ödeme → stok → kargo, hata durumunda telafi) uçtan uca çalışıyor ve test edilmiş.

4. **Gözlemlenebilirlik ve dashboard**
   - Prometheus metrikleri: kuyruk derinliği, işlem süresi, başarı ve hata oranları, retry sayıları.
   - Dashboard: kuyruklar, durumlara göre işler, iş detayı (argümanlar, hatalar, denemeler), retry, iptal ve discard aksiyonları.
   - CLI: `conveyor migrate`, `conveyor stats`, `conveyor retry <id>` vb.
   - **Bitti:** Dashboard ve metrikler örnek programla birlikte çalışıyor.

5. **Kanıt ve parlatma (portfolyo)**
   - Benchmark: Throughput (iş/sn) ve gecikme (p50/p99), farklı worker sayılarıyla. Ölçüm yöntemi ve donanım bilgisiyle birlikte.
   - README: ne yapar, hızlı başlangıç, mimari diyagramı, state diyagramı, garantiler ve sınırlamalar, benchmark ve çökme testi sonuçları, tasarım kararları, ilham kaynakları.
   - CI (GitHub Actions + Postgres service container: vet, race testleri).
   - Godoc örnekleri.

## Kapsam dışı
- Postgres dışında depolama (Redis, MySQL vb.)
- Postgres'in sağladığının ötesinde dağıtık konsensüs
- Çok dilli istemciler (sadece Go)
