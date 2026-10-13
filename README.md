# conveyor

Postgres üzerinde Go background job kuyruğu. Portfolyo projesinin **2. aşaması**:
tip güvenli worker kaydı, transactional enqueue, bağımsız kuyruklar, öncelik,
concurrency, retry/discard, graceful shutdown, lease/heartbeat/rescuer,
zamanlama, unique jobs, iptal ve LISTEN/NOTIFY.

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

Claim sırasında iş varsayılan 30 saniyelik lease alır; heartbeat her 10 saniyede
yeniler. Rescuer her saniye süresi dolan running işleri retryable yapar; deneme
limiti dolmuşsa discarded yapar. Lease kaybı hata geçmişine yazılır. Süreler
`LeaseDuration`, `HeartbeatInterval`, `RescueInterval` ile ayarlanır; heartbeat
lease süresinden kısa olmalıdır. At-least-once modelinde crash sonrası yeniden
çalıştırma mümkündür; deneme limiti, kalıcı hatalar ve kullanıcı iptali nedeniyle
her işin başarıyla tamamlanması garanti edilmez.

Heartbeat ve sonuç yazımı hem attempt numarasını hem lease geçerliliğini kontrol
eder. Süresi dolmuş lease yenilenemez; eski worker yeni denemenin durumunu
değiştiremez. Heartbeat DB hatasında handler context'i iptal edilir ve iş lease
dolunca kurtarılır. Context'i dinlemeyen handler lease kaybından sonra yan etki
üretebilir; bu kontroller yalnız kuyruk verisini korur. Idempotent handler şarttır.

Her çalışan client LISTEN için pool dışında bir bağlantı açar. Bildirimler
transaction commit'inden sonra gelir; rollback uyandırmaz. Listener koparsa
yeniden bağlanır ve kuyruğu kontrol ettirir. Kaçırılan bildirimler polling ile
telafi edilir. Kanal yalnız uyandırma içindir; argümanlar bildirimlere konmaz.

Kapanışta fetch context iptal edilir; handler context normal drain sırasında
iptal edilmez. ShutdownTimeout (varsayılan 30 sn) sonunda handler context'leri
iptal edilir ve Run `context.DeadlineExceeded` döndürür. İptale uyan handler'ın
hatası retry/discard olarak kaydedilir. Context'i dinlemeyen handler Go'da zorla
durdurulamaz; timeout sonrası heartbeat durur ve lease dolunca başka bir
instance işi kurtarabilir. Normal drain boyunca heartbeat devam eder. Bitmeyen
handler varken pool'u kapatmak sonuç yazımını engeller. Aynı client eski handler
dönene kadar yeniden başlatılamaz.

### Zamanlama, unique jobs ve iptal

```go
job, err := client.Enqueue(ctx, EmailArgs{To:"alice@example.com"}, conveyor.EnqueueOptions{
    Queue:"emails",
    RunAt:time.Now().Add(time.Hour),
    UniqueKey:"order:42:confirmation",
})
job, err = client.Cancel(ctx, job.ID)
```

Gelecekteki RunAt scheduled durumuyla kaydedilir; bakım döngüsü zamanı gelince
available yapar. RunAt sıfır veya geçmişteyse iş hemen available olur. Zamanlama
DB saatine göre değerlendirilir; çalışmaya başlama tam zamanında garanti edilmez.

UniqueKey, **kind + queue + anahtar** kapsamında Postgres unique constraint ile
korunur. Eşzamanlı enqueue mevcut işi döndürür; ilk işin argümanları, zamanı ve
seçenekleri korunur. Anahtar terminal durumlarda da tutulur; job satırı silinirse
yeniden kullanılabilir. Boş anahtar deduplication yapmaz. Aktif işler için partial
index yerine kalıcı anahtar seçildi: sipariş e-postasını tamamlandıktan sonra
yeniden enqueue etmek de aynı işi döndürmelidir. Periyodik işler anahtarına dönem
bilgisini eklemelidir. Unique enqueue dış servis yan etkisine exactly-once sağlamaz.

Cancel pending veya running işi cancelled yapar; completed/discarded/cancelled
işler durumunu korur. Çalışan handler iptali sonraki heartbeat
kontrolünde görür (varsayılan 10 sn); DB sorunu da context'i iptal eder. Cancel
sonrası handler sonucu cancelled durumunu değiştiremez. İptal edilmiş bir işin
daha önce ürettiği yan etki geri alınmaz. Olmayan ID için pgx.ErrNoRows döner.

Aşama 1'den yükseltirken `Migrate` çağrısını tekrarlayın. Yeni migration mevcut
running işlere dolmuş lease verir. Migration öncesinde eski worker sürümünü
durdurun; eski worker lease kurallarını bilmediğinden karma sürüm çalıştırmayın.

## Durumlar

```mermaid
stateDiagram-v2
    [*] --> available: enqueue
    [*] --> scheduled: gelecekteki run_at
    scheduled --> available: zamanı geldi
    available --> running: claim / attempt++
    retryable --> running: run_at geldi / attempt++
    running --> completed: başarı
    running --> retryable: hata / attempt < max_attempts
    running --> discarded: hata / limit
    running --> retryable: lease doldu / deneme hakkı var
    running --> discarded: lease doldu / limit
    scheduled --> cancelled: Cancel
    available --> cancelled: Cancel
    retryable --> cancelled: Cancel
    running --> cancelled: Cancel / handler context iptali
```

Terminal durumlar completed, cancelled ve discarded'dır.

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
geçmişi, discard, panic, bozuk payload, normal drain ve shutdown timeout;
unique enqueue yarışı/rollback, lease kurtarma/limit/eski deneme koruması,
heartbeat, instance'lar arası iptal, zamanlama ve commit sonrası bildirimle uyanma.

### Çökme testi

```powershell
wsl -d Ubuntu -- bash /mnt/d/Personal/conveyor/scripts/crashtest.sh -jobs 100000 -workers 4 -concurrency 16 -kills 20 -seed 42
```

Test ayrı bir schema oluşturur ve COPY ile işleri toplu yükler. Her worker ayrı
OS process'idir; coordinator rastgele process'i Kill ile öldürüp yeniden başlatır.
Handler yan etki tablosuna job ID anahtarıyla `ON CONFLICT DO NOTHING` yazar;
yan etki commit'i ile queue sonucu arasında 5 ms'lik kasıtlı çökme penceresi vardır.
Deneme ledger'ı, yan etkisi yeniden denenmiş işleri de sayar. Sonuçta bütün işler
completed, bütün yan etkiler mevcut ve doğru, kayıp iş sıfır olmalıdır. Test ayrıca
lease kurtarma ve tekrar yan etki denemesinin gerçekleşmiş olmasını şart koşar.

Varsayılan lease 2 sn, heartbeat 400 ms, rescue 100 ms ve deneme limiti 1000'dir;
bunlar testin hızlanması için seçildi. Seed öldürme seçimlerini tekrarlar;
process zamanlaması nedeniyle yeniden denenme sayıları koşular arasında değişir.
Bu test throughput benchmark'ı veya dış servisler için exactly-once kanıtı değildir.
Başarılı koşunun schema'sı temizlenir; başarısız koşunun schema adı inceleme için
yazdırılır ve korunur. Yerel Docker/WSL için derlemede VCS damgası kapatılır.
Kaydedilmiş sonuçlar `NOTES.md` içindedir.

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

Benchmark, workflow/cron, dashboard, metrikler ve CLI sonraki
aşamalardadır. Henüz ölçülmemiş throughput veya production güvenilirliği iddiası yoktur.
