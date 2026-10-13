# conveyor

Postgres üzerinde Go background job kuyruğu. Portfolyo projesinin **1. aşaması**:
tip güvenli worker kaydı, transactional enqueue, bağımsız kuyruklar, öncelik,
concurrency, retry/discard ve graceful shutdown çalışır.

## Hızlı başlangıç (Windows + WSL Ubuntu)

Go 1.27.2 toolchain otomatik indirilir (`GOTOOLCHAIN=auto`). Windows'ta race testi
için PATH üzerinde GCC ve `CGO_ENABLED=1` gerekir. Docker WSL Ubuntu içinde:

```powershell
wsl -d Ubuntu -- bash -lc 'cd /mnt/d/Personal/conveyor && docker compose up -d --wait'
$env:DATABASE_URL = 'postgres://conveyor:conveyor@127.0.0.1:55432/conveyor?sslmode=disable'
go run ./examples/basic
```

Bu makinedeki GCC 6.3 yalnız 32-bit derlediğinden Windows race derlemesi başarısız
olur. GCC kurulumunu değiştirmeden, 64-bit GCC içeren Go Docker image'ı ile
**vet + gerçek Postgres race testleri + örnek** tek komutta çalıştırılabilir:

```powershell
wsl -d Ubuntu -- bash /mnt/d/Personal/conveyor/scripts/verify.sh
```

Bu komut Postgres'i başlatır, Go 1.27.2 container'ını geçici olarak çalıştırır,
test sonuçlarını terminale yazar. Go dependency/build cache'leri conveyor'a ait
Docker volume'larında tutulur. Yalnız WSL Linux Docker için host network kullanır.

Örnek üç işi aynı transaction ile ekler: biri ilk denemede tamamlanır, biri
başarısız olup ikinci denemede tamamlanır, biri üç denemeden sonra `discarded`
olur. E-posta gönderimi simülasyondur. Örnek kendi eklediği işleri bekler.
Compose yalnız bu proje için Postgres 18 ve kalıcı bir volume oluşturur.
55432 portu Windows/WSL listener'ları ve durmuş container eşlemeleri kontrol
edilerek seçildi. Port dolarsa WSL'de `CONVEYOR_POSTGRES_PORT` değerini değiştirin
ve DATABASE_URL portunu eşleştirin. Parola yalnız yerel geliştirme içindir.

## Public API

```go
type EmailArgs struct { To string `json:"to"` }
func (EmailArgs) Kind() string { return "email" }

var workers conveyor.Workers
err := conveyor.Register(&workers, func(ctx context.Context, j *conveyor.TypedJob[EmailArgs]) error {
    return sendEmail(ctx, j.Args.To) // idempotent olması gerekir
})
// Her err kontrol edilmelidir; tam çalışan örnek examples/basic içindedir.
client, err := conveyor.NewClient(pool, &workers, conveyor.Config{
    Queues: map[string]int{"emails":4},
})
err = conveyor.Migrate(ctx, pool)
job, err := client.Enqueue(ctx, EmailArgs{To:"alice@example.com"}, conveyor.EnqueueOptions{
    Queue:"emails", MaxAttempts:5, Priority:0,
})
err = client.Run(ctx) // ctx iptal edilince yeni iş alımı durur ve çalışanlar beklenir
```

`Kind()` sabit ve boş olmayan bir isim döndürmeli; argümanlar JSON olarak saklanır.
Worker'ları `NewClient` öncesinde kaydedin; client registry ve queue ayarlarının
kopyasını alır. Generic metotlar Go'da desteklenmediği için kayıt bir package
fonksiyonudur. Enqueue, Args arayüzü kabul eder; handler argümanları generic ve
tip güvenlidir. Enqueue için worker kaydı gerekmez: producer ayrı process olabilir.
Worker yalnız kayıtlı kind'ları işler; bilinmeyen kind'lar kuyrukta bekler.
Kayıtlı kind'ın bozuk JSON payload'ı hata/retry olarak işlenir.

### Transactional enqueue

```go
tx, err := pool.Begin(ctx)
if err != nil { return err }
defer tx.Rollback(context.Background())
_, err = tx.Exec(ctx, "INSERT INTO orders(id) VALUES ($1)", orderID)
if err != nil { return err }
_, err = client.EnqueueTx(ctx, tx, EmailArgs{To:email}, conveyor.EnqueueOptions{Queue:"emails"})
if err != nil { return err }
return tx.Commit(ctx)
```

Sipariş ve iş birlikte commit edilir veya ikisi de rollback olur. `EnqueueTx`
transaction'ı kapatmaz; caller yönetir. sqlc'nin aynı `pgx.Tx` ile çalıştırdığı
sorgularla birlikte kullanılabilir. Transaction conveyor tablolarını görebilmeli.
Pool'u caller açar/kapatır; `Migrate` aynı schema'da migration tablosu ve
transaction advisory lock ile eşzamanlı çağrıları güvenli hale getirir.

## İşleme ve garantiler

```mermaid
flowchart LR
    App -->|Enqueue / EnqueueTx| PG[(Postgres)]
    PG -->|SKIP LOCKED; atomik claim| Workers[Queue worker goroutine'leri]
    Workers --> Handler[Typed handler]
    Handler -->|sonuç + hata kaydı transaction'ı| PG
```

İş alma tek statement içinde `SELECT FOR UPDATE SKIP LOCKED` ve `UPDATE ...
RETURNING` kullanır. Handler boyunca DB transaction/kilit açık tutulmaz. Düşük
`Priority` önce, eşitlikte `run_at`, sonra ID sırası kullanılır. Paralel worker'lar
arasında tamamlanma sırası garanti edilmez. Her queue'nun concurrency limiti
**client başınadır**; iki instance'ın limitleri toplanır. Varsayılan queue
`default`, concurrency 1, polling 250 ms, max_attempts 25'tir.

Retry exponential backoff ve equal jitter kullanır: ilk hata 0.5–1 saniye,
sonraki hata 1–2 saniye, en fazla 1 saat. Süreler Config ile ayarlanabilir.
Başarısız her deneme `conveyor_job_errors` tablosunda zaman ve hata mesajıyla
saklanır; worker panikleri de hata sayılır. Attempt, claim sırasında artar;
limitte iş discarded olur. Sonuç kaydı başarısız olursa Run hata döndürür ve
yeni iş almayı durdurur; ilgili iş running kalabilir.

Teslim modeli **at-least-once** olarak tasarlanmıştır; exactly-once yan etki
garantisi yoktur. Dış servise istek başarılı olup tamamlanma kaydı yazılamadan
process çökerse yeniden çalıştırma yan etkiyi tekrarlayabilir. Handler'larda
idempotency anahtarı veya aynı Postgres transaction'ında korunan bir yan etki
kaydı kullanın. Transactional enqueue, dış servis yan etkisine exactly-once
garantisi vermez.

**Aşama 1 sınırı:** lease/heartbeat/rescuer henüz yok. Process kill/crash veya
sonuç kaydı hatasından sonra running kalan işler otomatik kurtarılmaz; bu sürüm
crash durumunda tam at-least-once teslim garantisini henüz sağlamaz. İkinci
aşama bunu tamamlayacak ve ölçülebilir çökme testi ekleyecek. Unique jobs,
zamanlanmış enqueue, LISTEN/NOTIFY ve kullanıcı kaynaklı iptal de ikinci aşamada.

Kapanışta fetch context iptal edilir; handler context normal drain sırasında
iptal edilmez. ShutdownTimeout (varsayılan 30 sn) sonunda handler context'leri
iptal edilir ve Run `context.DeadlineExceeded` döndürür. İptale uyan handler'ın
hatası retry/discard olarak kaydedilir. Context'i dinlemeyen handler Go'da zorla
durdurulamaz; iş handler dönene kadar running tutulur. Bitmeyen handler varken
pool'u kapatmak sonuç yazımını engeller. Timeout durumunda process'i zorla
sonlandırmak ikinci aşamaya kadar manuel kurtarma gerektirebilir.

## Durumlar

```mermaid
stateDiagram-v2
    [*] --> available: enqueue
    available --> running: claim / attempt++
    retryable --> running: run_at geldi / attempt++
    running --> completed: başarı
    running --> retryable: hata / attempt < max_attempts
    running --> discarded: hata / limit
```

Şema `scheduled` ve `cancelled` durumlarını da tanır; bu aşamada bunlara geçiş
sunan API yoktur. Aşama 2'de scheduled → available, running → retryable (lease
dolması), available/scheduled/retryable/running → cancelled eklenecek.

## Testler

```powershell
$env:DATABASE_URL = 'postgres://conveyor:conveyor@127.0.0.1:55432/conveyor?sslmode=disable'
$env:CGO_ENABLED = '1'
go vet ./...
go test -race -count=1 -v ./...
```

DATABASE_URL yoksa Postgres testleri açıklayıcı mesajla **skip** olur; bu bir
tam doğrulama sayılmaz. URL verilmiş ama DB erişilemiyorsa test başarısız olur.
Testler her biri için izole schema açıp kaldırır; mevcut uygulama tablolarını
silmez. Test kullanıcısında schema oluşturma yetkisi gerekir.

Test kapsamı: migration eşzamanlılığı/idempotency, gerçek sipariş + job
commit/rollback ve commit öncesi görünmezlik, iki client ile 60 job'ın birer kez
alınması, queue limitleri, kilitli işi atlama, öncelik, retry zamanı ve hata
geçmişi, discard, panic, bozuk payload, normal drain ve shutdown timeout.

## İlham ve farklar

Tasarım öncesi incelendi; kaynaklardan kod kopyalanmadı:

- [River transactional enqueue](https://riverqueue.com/docs/transactional-enqueueing)
  ve [retry](https://riverqueue.com/docs/job-retries): Go + Postgres ve uygulama
  transaction'ına katılan enqueue yaklaşımı. Conveyor henüz küçük çekirdek;
  River'ın üretim olgunluğu ve kapsamlı özellikleriyle eşdeğer değildir.
- [Oban job modeli](https://oban.hexdocs.pm/Oban.Job.html): kalıcı durumlar,
  denemeler ve transaction içinde iş ekleme. Conveyor yalnız Go istemcisi sunar.
- [Que](https://github.com/que-rb/que): Postgres kuyruğu, advisory lock tasarımı.
  Conveyor iş alma için SKIP LOCKED kullanır; advisory lock yalnız migration'ları
  seri hale getirir.
- [Sidekiq best practices](https://github.com/sidekiq/sidekiq/wiki/Best-Practices):
  küçük JSON argümanları ve idempotent handler gereksinimi. Conveyor Redis yerine
  uygulamanın Postgres transaction'ını kullanır.

Benchmark, crash testi, workflow/cron, dashboard, metrikler ve CLI sonraki
aşamalardadır. Henüz ölçülmemiş throughput veya production güvenilirliği iddiası yoktur.
