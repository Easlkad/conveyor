# Oturum notları

## Durum — 2026-10-13

**Aşama 1 (çekirdek kuyruk) tamamlandı.** Aşama 2 henüz başlamadı.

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

### Sınırlar ve ortam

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

### Sıradaki işler

1. Aşama 2: lease, heartbeat, rescuer ve eski denemenin sonuç yazmasını engelleme.
2. LISTEN/NOTIFY + polling, unique jobs, run_at ile zamanlama, çalışan işin iptali.
3. Tekrarlanabilir process kill/restart çökme testi; kayıp iş ve idempotent yan
   etki doğrulaması, birden fazla denenen iş sayısını raporlama.
4. Ardından cron/workflow, metrik/dashboard/CLI, benchmark ve CI aşamaları.
